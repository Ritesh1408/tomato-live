"""Integration tests for restaurant pickup coordinates and dispatch origin correctness."""

import asyncio
from datetime import datetime, timezone
from decimal import Decimal
import json
import subprocess
import sys
import time
from uuid import UUID, uuid4

from httpx import AsyncClient
import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import delete, func, select, text, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.security import hash_password_async
from app.core.webhook_signature import compute_webhook_signature
from app.models.dispatch import DispatchJob, DispatchJobStatus, OfferStatus, RiderOffer
from app.models.order import Order, OrderStatus, PaymentStatus
from app.models.restaurant_profile import RestaurantProfile
from app.models.user import UserRole
from app.repositories.dispatch_queue import DispatchQueue
from app.repositories.dispatch_repository import DispatchRepository, OfferRepository
from app.repositories.order_repository import OrderRepository
from app.repositories.restaurant_repository import RestaurantRepository
from app.repositories.rider_location_repository import RiderLocationRepository
from app.repositories.rider_repository import RiderRepository
from app.services.dispatch_service import DispatchService
from app.workers.dispatch_worker import DispatchWorker


def _sign_webhook(raw_body: bytes, secret: str) -> dict[str, str]:
    ts = int(time.time())
    sig = compute_webhook_signature(timestamp=ts, raw_body=raw_body, secret=secret)
    return {"Content-Type": "application/json", "X-Signature": f"t={ts},v1={sig}"}


async def _create_paid_ready_order(
    client: AsyncClient,
    *,
    customer_headers: dict[str, str],
    restaurant_headers: dict[str, str],
    restaurant_id: UUID,
    webhook_secret: str,
    event_prefix: str,
    delivery_lat: str,
    delivery_lng: str,
    total: str = "350.00",
) -> UUID:
    create_res = await client.post(
        "/api/orders",
        json={
            "restaurant_id": str(restaurant_id),
            "total": total,
            "currency": "INR",
            "delivery_address": "Customer Delivery Destination",
            "delivery_latitude": delivery_lat,
            "delivery_longitude": delivery_lng,
        },
        headers={**customer_headers, "Idempotency-Key": f"orig-{uuid4().hex}"},
    )
    assert create_res.status_code == 201
    order_id = UUID(create_res.json()["id"])

    pay_body = json.dumps(
        {
            "id": f"{event_prefix}-{uuid4().hex[:10]}",
            "type": "payment.succeeded",
            "data": {"order_id": str(order_id), "amount": float(total)},
        },
        separators=(",", ":"),
    ).encode("utf-8")
    pay_res = await client.post(
        "/api/payments/webhook",
        content=pay_body,
        headers=_sign_webhook(pay_body, webhook_secret),
    )
    assert pay_res.status_code == 200

    for target in ("ACCEPTED", "READY"):
        step = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": target},
            headers=restaurant_headers,
        )
        assert step.status_code == 200
    return order_id


def _build_dispatch_service(
    session: AsyncSession,
    redis_client: Redis,
    settings: Settings,
) -> DispatchService:
    return DispatchService(
        session=session,
        orders=OrderRepository(session),
        riders=RiderRepository(session),
        restaurants=RestaurantRepository(session),
        locations=RiderLocationRepository(
            redis_client, key_prefix=settings.redis_key_prefix
        ),
        dispatch_jobs=DispatchRepository(session),
        offers=OfferRepository(session),
        queue=DispatchQueue(redis_client, key_prefix=settings.redis_key_prefix),
        settings=settings,
    )


async def test_restaurant_location_auth_rbac_registration_and_validation(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    test_email_prefix: str,
) -> None:
    """Verify owner/ADMIN updates, cross-restaurant/role denial, registration defaults, and checks."""
    customer = await create_test_user(role=UserRole.CUSTOMER, label="rl-c")
    rider = await create_test_user(role=UserRole.RIDER, label="rl-d")
    admin = await create_test_user(role=UserRole.ADMIN, label="rl-a")
    other_rest = await create_test_user(role=UserRole.RESTAURANT, label="rl-r2")

    # Registration provisions an empty RestaurantProfile with NULL coordinates (no fabrication).
    reg_res = await db_client.post(
        "/api/auth/register",
        json={
            "email": f"{test_email_prefix}-reg-rest@example.com",
            "full_name": "Spice Kitchen",
            "password": "StrongPassword!123",
            "role": "RESTAURANT",
        },
    )
    assert reg_res.status_code == 201
    rest_id = UUID(reg_res.json()["id"])

    async with db_session_factory() as session:
        profile = await RestaurantRepository(session).get_active_profile_by_user_id(rest_id)
        assert profile is not None
        assert profile.pickup_latitude is None
        assert profile.pickup_longitude is None
        assert profile.pickup_address is None

    owner_headers = auth_headers(rest_id, UserRole.RESTAURANT)

    # Unauthenticated -> 401; CUSTOMER, RIDER, and another RESTAURANT -> 403.
    assert (
        await db_client.put(
            f"/api/restaurants/{rest_id}/location",
            json={"lat": 17.385, "lng": 78.486},
        )
    ).status_code == 401
    for actor in (customer, rider, other_rest):
        denied = await db_client.put(
            f"/api/restaurants/{rest_id}/location",
            json={"lat": 17.385, "lng": 78.486},
            headers=auth_headers(actor.id, actor.role),
        )
        assert denied.status_code == 403

    # Owner creates pickup coordinates and address.
    create_res = await db_client.put(
        f"/api/restaurants/{rest_id}/location",
        json={
            "lat": 17.385123,
            "lng": 78.486456,
            "address": "Plot 42, Jubilee Hills",
        },
        headers=owner_headers,
    )
    assert create_res.status_code == 200
    body = create_res.json()
    assert body["restaurant_id"] == str(rest_id)
    assert Decimal(body["lat"]) == Decimal("17.385123")
    assert Decimal(body["lng"]) == Decimal("78.486456")
    assert body["address"] == "Plot 42, Jubilee Hills"

    # Owner updates lat/lng omitting address -> preserves existing address.
    upd_res = await db_client.put(
        f"/api/restaurants/{rest_id}/location",
        json={"lat": 17.386, "lng": 78.487},
        headers=owner_headers,
    )
    assert upd_res.status_code == 200
    assert Decimal(upd_res.json()["lat"]) == Decimal("17.386000")
    assert Decimal(upd_res.json()["lng"]) == Decimal("78.487000")
    assert upd_res.json()["address"] == "Plot 42, Jubilee Hills"

    # ADMIN can update restaurant pickup coordinates; non-restaurant/nonexistent target -> 404.
    admin_res = await db_client.put(
        f"/api/restaurants/{rest_id}/location",
        json={"lat": 17.4, "lng": 78.5, "address": "Verified Kitchen Entrance"},
        headers=auth_headers(admin.id, admin.role),
    )
    assert admin_res.status_code == 200
    assert admin_res.json()["address"] == "Verified Kitchen Entrance"

    for invalid_target in (customer.id, rider.id, uuid4()):
        nf = await db_client.put(
            f"/api/restaurants/{invalid_target}/location",
            json={"lat": 17.4, "lng": 78.5},
            headers=auth_headers(admin.id, admin.role),
        )
        assert nf.status_code == 404

    # Boundary coordinates succeed.
    for lat, lng in ((-90, -180), (90, 180)):
        ok = await db_client.put(
            f"/api/restaurants/{rest_id}/location",
            json={"lat": lat, "lng": lng},
            headers=owner_headers,
        )
        assert ok.status_code == 200

    # Invalid coordinates / booleans / precision / blank address -> 422.
    invalid_payloads = [
        {"lat": 90.000001, "lng": 78.486},
        {"lat": -90.000001, "lng": 78.486},
        {"lat": 17.385, "lng": 180.000001},
        {"lat": 17.385, "lng": -180.000001},
        {"lat": "NaN", "lng": 78.486},
        {"lat": "Infinity", "lng": 78.486},
        {"lat": True, "lng": 78.486},
        {"lat": 17.385, "lng": False},
        {"lat": 17.1234567, "lng": 78.486},
        {"lat": 17.385, "lng": 78.486, "address": "   "},
    ]
    for bad in invalid_payloads:
        res = await db_client.put(
            f"/api/restaurants/{rest_id}/location",
            json=bad,
            headers=owner_headers,
        )
        assert res.status_code == 422, f"Expected 422 for {bad}, got {res.status_code}"

    # Database CHECK constraints reject half-specified and out-of-range coordinates directly.
    async with db_session_factory() as session:
        with pytest.raises(IntegrityError) as pair_exc:
            await session.execute(
                text(
                    "UPDATE restaurant_profiles "
                    "SET pickup_latitude = 17.385000, pickup_longitude = NULL "
                    "WHERE user_id = :uid"
                ),
                {"uid": other_rest.id},
            )
            await session.flush()
        assert "ck_restaurant_profiles_pickup_coordinates_pair" in str(pair_exc.value)
        await session.rollback()

    async with db_session_factory() as session:
        with pytest.raises(IntegrityError) as range_exc:
            await session.execute(
                text(
                    "UPDATE restaurant_profiles SET pickup_latitude = 95.0 "
                    "WHERE user_id = :uid"
                ),
                {"uid": rest_id},
            )
            await session.flush()
        assert "ck_restaurant_profiles_pickup_latitude_range" in str(range_exc.value)
        await session.rollback()


async def test_dispatch_uses_restaurant_pickup_coordinates_not_delivery_coordinates(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Select rider near restaurant pickup location even when another rider sits at delivery."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="do-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="do-r")
    rider_at_restaurant = await create_test_user(role=UserRole.RIDER, label="do-pick")
    rider_at_delivery = await create_test_user(role=UserRole.RIDER, label="do-drop")

    # Configure restaurant pickup location via API (~14.5 km away from customer delivery).
    loc_res = await db_client.put(
        f"/api/restaurants/{restaurant.id}/location",
        json={"lat": 17.385, "lng": 78.486, "address": "Banjara Hills Kitchen"},
        headers=auth_headers(restaurant.id, restaurant.role),
    )
    assert loc_res.status_code == 200

    repo = RiderLocationRepository(db_redis_client, key_prefix=db_settings.redis_key_prefix)
    now = datetime.now(tz=timezone.utc)
    # rider_at_restaurant is ~0.08 km from pickup; rider_at_delivery is right on customer drop.
    await repo.update_location(
        rider_id=rider_at_restaurant.id,
        lat=17.3855,
        lng=78.4865,
        recorded_at=now,
        is_available=True,
        capacity=2,
    )
    await repo.update_location(
        rider_id=rider_at_delivery.id,
        lat=17.5000,
        lng=78.5500,
        recorded_at=now,
        is_available=True,
        capacity=2,
    )

    order_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
        delivery_lat="17.500000",
        delivery_lng="78.550000",
    )

    async with db_session_factory() as session:
        outcome = await _build_dispatch_service(
            session, db_redis_client, db_settings
        ).process_dispatch_job(order_id=order_id)
    assert outcome.result == "offer_created"
    assert outcome.rider_id == rider_at_restaurant.id

    # Verify delivery destination coordinates on the order remain untouched.
    async with db_session_factory() as session:
        order = await OrderRepository(session).get_by_id(order_id)
        assert order is not None
        assert order.delivery_latitude == Decimal("17.500000")
        assert order.delivery_longitude == Decimal("78.550000")


async def test_missing_restaurant_coordinates_never_fallback_to_delivery_coordinates(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Missing pickup coords (NULL row or absent profile) halt dispatch without GEO search."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="mr-c")
    rest_null_coords = await create_test_user(
        role=UserRole.RESTAURANT,
        label="mr-null",
        create_restaurant_profile=True,
    )
    rest_no_profile = await create_test_user(
        role=UserRole.RESTAURANT,
        label="mr-none",
        create_restaurant_profile=False,
    )
    rider_at_delivery = await create_test_user(role=UserRole.RIDER, label="mr-r")

    repo = RiderLocationRepository(db_redis_client, key_prefix=db_settings.redis_key_prefix)
    await repo.update_location(
        rider_id=rider_at_delivery.id,
        lat=17.5000,
        lng=78.5500,
        recorded_at=datetime.now(tz=timezone.utc),
        is_available=True,
        capacity=2,
    )

    geo_called = False

    async def _forbid_geo(self, **_kwargs):
        nonlocal geo_called
        geo_called = True
        raise AssertionError("Redis GEO must not be queried when restaurant coords are missing.")
        yield  # pragma: no cover

    monkeypatch.setattr(
        RiderLocationRepository,
        "iter_nearby_fresh_rider_batches",
        _forbid_geo,
    )

    for rest in (rest_null_coords, rest_no_profile):
        order_id = await _create_paid_ready_order(
            db_client,
            customer_headers=auth_headers(customer.id, customer.role),
            restaurant_headers=auth_headers(rest.id, rest.role),
            restaurant_id=rest.id,
            webhook_secret=webhook_secret,
            event_prefix=test_event_prefix,
            delivery_lat="17.500000",
            delivery_lng="78.550000",
        )
        async with db_session_factory() as session:
            outcome = await _build_dispatch_service(
                session, db_redis_client, db_settings
            ).process_dispatch_job(order_id=order_id)
        assert outcome.result == "missing_restaurant_location"
        assert not geo_called

        async with db_session_factory() as session:
            job = await DispatchRepository(session).get_by_order_id(order_id)
            assert job is not None
            assert job.status == DispatchJobStatus.MISSING_RESTAURANT_LOCATION
            assert job.last_error == "RESTAURANT_LOCATION_MISSING"
            offers_cnt = (
                await session.execute(
                    select(RiderOffer).where(RiderOffer.order_id == order_id)
                )
            ).scalars().all()
            assert offers_cnt == []
            due = await DispatchRepository(session).list_unpublished_ready_jobs(
                now=datetime.now(tz=timezone.utc)
            )
            assert all(j.order_id != order_id for j in due)


async def test_migration_backfills_existing_restaurant_users_with_null_coordinates(
    db_session_factory: async_sessionmaker[AsyncSession],
    test_email_prefix: str,
) -> None:
    """Verify migration downgrade/upgrade creates NULL-coordinate profiles for legacy restaurants."""
    legacy_id = uuid4()
    legacy_email = f"{test_email_prefix}-legacy-rest@example.com"
    password_hash = await hash_password_async("LegacyPass!123")

    try:
        subprocess.run(
            [sys.executable, "-m", "alembic", "downgrade", "0fd7a06b4313"],
            check=True,
            capture_output=True,
            text=True,
        )
        async with db_session_factory() as session:
            await session.execute(
                text(
                    "INSERT INTO users (id, email, full_name, password_hash, role, is_active) "
                    "VALUES (:id, :email, :name, :pw, 'RESTAURANT', true)"
                ),
                {
                    "id": legacy_id,
                    "email": legacy_email,
                    "name": "Legacy Restaurant",
                    "pw": password_hash,
                },
            )
            await session.commit()

        subprocess.run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            check=True,
            capture_output=True,
            text=True,
        )
        async with db_session_factory() as session:
            row = (
                await session.execute(
                    select(RestaurantProfile).where(RestaurantProfile.user_id == legacy_id)
                )
            ).scalar_one_or_none()
            assert row is not None
            assert row.pickup_latitude is None
            assert row.pickup_longitude is None
            assert row.pickup_address is None
    finally:
        subprocess.run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            check=True,
            capture_output=True,
            text=True,
        )
        async with db_session_factory() as session:
            await session.execute(
                delete(RestaurantProfile).where(RestaurantProfile.user_id == legacy_id)
            )
            await session.execute(
                text("DELETE FROM users WHERE id = :id"),
                {"id": legacy_id},
            )
            await session.commit()


async def test_missing_location_orders_requeued_atomically_when_coordinates_configured(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Configuring pickup coords requeues only eligible MISSING_RESTAURANT_LOCATION READY orders."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="rq-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="rq-r")
    other_restaurant = await create_test_user(role=UserRole.RESTAURANT, label="rq-other")
    rider = await create_test_user(role=UserRole.RIDER, label="rq-d")

    repo = RiderLocationRepository(db_redis_client, key_prefix=db_settings.redis_key_prefix)
    await repo.update_location(
        rider_id=rider.id,
        lat=17.3855,
        lng=78.4865,
        recorded_at=datetime.now(tz=timezone.utc),
        is_available=True,
        capacity=2,
    )

    # 1. Eligible order: paid READY order stalls in MISSING_RESTAURANT_LOCATION.
    eligible_order_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
        delivery_lat="17.500000",
        delivery_lng="78.550000",
    )
    worker = DispatchWorker(
        session_factory=db_session_factory,
        redis_client=db_redis_client,
        settings=db_settings,
    )
    await worker.run_once(block_ms=100)
    async with db_session_factory() as session:
        job_before = await DispatchRepository(session).get_by_order_id(eligible_order_id)
        assert job_before is not None
        assert job_before.status == DispatchJobStatus.MISSING_RESTAURANT_LOCATION
        assert job_before.last_error == "RESTAURANT_LOCATION_MISSING"

    # 2. Seed ineligible/unrelated orders & jobs for the same and another restaurant.
    now = datetime.now(tz=timezone.utc)
    unpaid_order_id = uuid4()
    cancelled_order_id = uuid4()
    assigned_order_id = uuid4()
    no_rider_order_id = uuid4()
    awaiting_order_id = uuid4()
    other_rest_order_id = uuid4()
    async with db_session_factory() as session:
        specs = [
            (unpaid_order_id, restaurant.id, OrderStatus.READY, PaymentStatus.UNPAID, None, DispatchJobStatus.MISSING_RESTAURANT_LOCATION, "RESTAURANT_LOCATION_MISSING"),
            (cancelled_order_id, restaurant.id, OrderStatus.CANCELLED, PaymentStatus.PAID, None, DispatchJobStatus.MISSING_RESTAURANT_LOCATION, "RESTAURANT_LOCATION_MISSING"),
            (assigned_order_id, restaurant.id, OrderStatus.READY, PaymentStatus.PAID, rider.id, DispatchJobStatus.MISSING_RESTAURANT_LOCATION, "RESTAURANT_LOCATION_MISSING"),
            (no_rider_order_id, restaurant.id, OrderStatus.READY, PaymentStatus.PAID, None, DispatchJobStatus.NO_RIDER_AVAILABLE, "NO_ELIGIBLE_RIDERS"),
            (awaiting_order_id, restaurant.id, OrderStatus.READY, PaymentStatus.PAID, None, DispatchJobStatus.AWAITING_OFFER, None),
            (other_rest_order_id, other_restaurant.id, OrderStatus.READY, PaymentStatus.PAID, None, DispatchJobStatus.MISSING_RESTAURANT_LOCATION, "RESTAURANT_LOCATION_MISSING"),
        ]
        for oid, rid, ostatus, pstatus, assigned_id, jstatus, jerr in specs:
            session.add(
                Order(
                    id=oid,
                    customer_id=customer.id,
                    restaurant_id=rid,
                    assigned_rider_id=assigned_id,
                    assigned_at=now if assigned_id else None,
                    status=ostatus,
                    payment_status=pstatus,
                    total=Decimal("150.00"),
                    currency="INR",
                    delivery_address="Test Dest",
                    delivery_latitude=Decimal("17.500000"),
                    delivery_longitude=Decimal("78.550000"),
                    idempotency_key=f"rq-{oid.hex}",
                    request_fingerprint="c" * 64,
                )
            )
            session.add(
                DispatchJob(
                    id=uuid4(),
                    order_id=oid,
                    status=jstatus,
                    attempt_count=2 if jstatus == DispatchJobStatus.NO_RIDER_AVAILABLE else 0,
                    max_attempts=5,
                    published_at=None,
                    last_error=jerr,
                )
            )
        await session.commit()

    # 3. Restaurant configures pickup coordinates -> recovers ONLY eligible_order_id.
    upd = await db_client.put(
        f"/api/restaurants/{restaurant.id}/location",
        json={"lat": 17.385, "lng": 78.486, "address": "Pickup Gate 1"},
        headers=auth_headers(restaurant.id, restaurant.role),
    )
    assert upd.status_code == 200

    async with db_session_factory() as session:
        recovered = await DispatchRepository(session).get_by_order_id(eligible_order_id)
        assert recovered is not None
        assert recovered.status == DispatchJobStatus.PENDING
        assert recovered.attempt_count == 0
        assert recovered.last_error is None
        assert recovered.published_at is not None

        for oid, expected_status in (
            (unpaid_order_id, DispatchJobStatus.MISSING_RESTAURANT_LOCATION),
            (cancelled_order_id, DispatchJobStatus.MISSING_RESTAURANT_LOCATION),
            (assigned_order_id, DispatchJobStatus.MISSING_RESTAURANT_LOCATION),
            (no_rider_order_id, DispatchJobStatus.NO_RIDER_AVAILABLE),
            (awaiting_order_id, DispatchJobStatus.AWAITING_OFFER),
            (other_rest_order_id, DispatchJobStatus.MISSING_RESTAURANT_LOCATION),
        ):
            row = await DispatchRepository(session).get_by_order_id(oid)
            assert row is not None and row.status == expected_status

    # 4. Worker processes recovered job and creates offer for nearby rider.
    await worker.run_once(block_ms=100)
    offers_res = await db_client.get(
        f"/api/riders/{rider.id}/offers",
        headers=auth_headers(rider.id, rider.role),
    )
    assert offers_res.status_code == 200
    offers = offers_res.json()["offers"]
    assert len(offers) == 1
    assert set(offers[0].keys()) == {"offer_id", "order_id"}
    assert offers[0]["order_id"] == str(eligible_order_id)

    # 5. Repeated location updates do not create duplicate dispatch jobs or offers.
    queue = DispatchQueue(db_redis_client, key_prefix=db_settings.redis_key_prefix)
    stream_len_before = await db_redis_client.xlen(queue.stream_key)
    repeat = await db_client.put(
        f"/api/restaurants/{restaurant.id}/location",
        json={"lat": 17.3851, "lng": 78.4861},
        headers=auth_headers(restaurant.id, restaurant.role),
    )
    assert repeat.status_code == 200
    assert await db_redis_client.xlen(queue.stream_key) == stream_len_before

    async with db_session_factory() as session:
        job_count = (
            await session.execute(
                select(func.count(DispatchJob.id)).where(
                    DispatchJob.order_id == eligible_order_id
                )
            )
        ).scalar_one()
        offer_count = (
            await session.execute(
                select(func.count(RiderOffer.id)).where(
                    RiderOffer.order_id == eligible_order_id
                )
            )
        ).scalar_one()
        assert job_count == 1
        assert offer_count == 1


async def test_concurrent_location_updates_outbox_fallback_and_atomic_rollback(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify concurrent updates emit no duplicate work, Redis outage falls back, and DB rolls back."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="rc-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="rc-r")
    rider = await create_test_user(role=UserRole.RIDER, label="rc-d")

    repo = RiderLocationRepository(db_redis_client, key_prefix=db_settings.redis_key_prefix)
    await repo.update_location(
        rider_id=rider.id,
        lat=17.3855,
        lng=78.4865,
        recorded_at=datetime.now(tz=timezone.utc),
        is_available=True,
        capacity=2,
    )

    # A. Redis outage during fast-publish still persists PENDING (published_at=None) & recovers via relay.
    order1_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
        delivery_lat="17.500000",
        delivery_lng="78.550000",
    )
    async with db_session_factory() as session:
        await _build_dispatch_service(
            session, db_redis_client, db_settings
        ).process_dispatch_job(order_id=order1_id)

    original_publish = DispatchQueue.publish

    async def _fail_publish(self, *, dispatch_job_id: UUID, order_id: UUID) -> str:
        raise RedisConnectionError("simulated redis outage")

    monkeypatch.setattr(DispatchQueue, "publish", _fail_publish)
    res1 = await db_client.put(
        f"/api/restaurants/{restaurant.id}/location",
        json={"lat": 17.385, "lng": 78.486},
        headers=auth_headers(restaurant.id, restaurant.role),
    )
    assert res1.status_code == 200
    monkeypatch.setattr(DispatchQueue, "publish", original_publish)

    async with db_session_factory() as session:
        j1 = await DispatchRepository(session).get_by_order_id(order1_id)
        assert j1 is not None and j1.status == DispatchJobStatus.PENDING
        assert j1.published_at is None
        assert j1.attempt_count == 0
        assert j1.last_error is None

    worker = DispatchWorker(
        session_factory=db_session_factory,
        redis_client=db_redis_client,
        settings=db_settings,
    )
    stats = await worker.run_once(block_ms=100)
    assert stats["relayed"] >= 1
    assert stats["processed"] >= 1

    # B. Concurrent PUT location updates serialize on restaurant_profiles row lock (1 publish only).
    async with db_session_factory() as session:
        await session.execute(
            update(RestaurantProfile)
            .where(RestaurantProfile.user_id == restaurant.id)
            .values(pickup_latitude=None, pickup_longitude=None)
        )
        await session.commit()

    order2_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
        delivery_lat="17.500000",
        delivery_lng="78.550000",
    )
    async with db_session_factory() as session:
        out2 = await _build_dispatch_service(
            session, db_redis_client, db_settings
        ).process_dispatch_job(order_id=order2_id)
        assert out2.result == "missing_restaurant_location"

    publish_calls: list[UUID] = []

    async def _counting_publish(self, *, dispatch_job_id: UUID, order_id: UUID) -> str:
        publish_calls.append(order_id)
        return await original_publish(
            self, dispatch_job_id=dispatch_job_id, order_id=order_id
        )

    monkeypatch.setattr(DispatchQueue, "publish", _counting_publish)
    responses = await asyncio.gather(
        *(
            db_client.put(
                f"/api/restaurants/{restaurant.id}/location",
                json={"lat": 17.385, "lng": 78.486},
                headers=auth_headers(restaurant.id, restaurant.role),
            )
            for _ in range(3)
        )
    )
    monkeypatch.setattr(DispatchQueue, "publish", original_publish)
    assert [r.status_code for r in responses] == [200, 200, 200]
    assert publish_calls == [order2_id]

    await worker.run_once(block_ms=100)
    async with db_session_factory() as session:
        j2_cnt = (
            await session.execute(
                select(func.count(DispatchJob.id)).where(DispatchJob.order_id == order2_id)
            )
        ).scalar_one()
        o2_cnt = (
            await session.execute(
                select(func.count(RiderOffer.id)).where(RiderOffer.order_id == order2_id)
            )
        ).scalar_one()
        assert j2_cnt == 1
        assert o2_cnt == 1

    # C. Atomic rollback: failure while requeuing rolls back pickup coordinates too.
    async with db_session_factory() as session:
        await session.execute(
            update(RestaurantProfile)
            .where(RestaurantProfile.user_id == restaurant.id)
            .values(pickup_latitude=None, pickup_longitude=None)
        )
        await session.commit()

    async def _boom_requeue(self, **_kwargs):
        raise RuntimeError("simulated requeue failure")

    monkeypatch.setattr(
        DispatchRepository,
        "list_missing_location_eligible_order_ids",
        _boom_requeue,
    )
    fail_res = await db_client.put(
        f"/api/restaurants/{restaurant.id}/location",
        json={"lat": 17.39, "lng": 78.49},
        headers=auth_headers(restaurant.id, restaurant.role),
    )
    assert fail_res.status_code == 500
    async with db_session_factory() as session:
        prof = await RestaurantRepository(session).get_active_profile_by_user_id(restaurant.id)
        assert prof is not None
        assert prof.pickup_latitude is None
        assert prof.pickup_longitude is None
