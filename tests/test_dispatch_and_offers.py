"""Integration and concurrency tests for Phase 5 dispatch, outbox, offers, and acceptance."""

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import time
from uuid import UUID, uuid4

from fastapi import FastAPI
from httpx import AsyncClient
import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.errors import ConflictError

from app.core.config import Settings
from app.core.webhook_signature import compute_webhook_signature
from app.main import create_app, lifespan
from app.models.dispatch import DispatchJob, DispatchJobStatus, OfferStatus, RiderOffer
from app.models.order import Order, OrderStatus
from app.models.rider_profile import RiderProfile
from app.models.user import User, UserRole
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
    lat: str = "17.385000",
    lng: str = "78.486000",
    total: str = "299.00",
) -> UUID:
    create_res = await client.post(
        "/api/orders",
        json={
            "restaurant_id": str(restaurant_id),
            "total": total,
            "currency": "INR",
            "delivery_address": "12 Banjara Hills, Hyderabad",
            "delivery_latitude": lat,
            "delivery_longitude": lng,
        },
        headers={**customer_headers, "Idempotency-Key": f"disp-{uuid4().hex}"},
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


async def _set_rider_location(
    redis_client: Redis,
    settings: Settings,
    *,
    rider_id: UUID,
    lat: float,
    lng: float,
    recorded_at: datetime | None = None,
    is_available_cached: bool = True,
    capacity_cached: int = 2,
) -> None:
    repo = RiderLocationRepository(redis_client, key_prefix=settings.redis_key_prefix)
    await repo.update_location(
        rider_id=rider_id,
        lat=lat,
        lng=lng,
        recorded_at=recorded_at or datetime.now(tz=timezone.utc),
        is_available=is_available_cached,
        capacity=capacity_cached,
    )


async def test_ready_paid_order_dispatch_selects_nearest_eligible_rider(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Create outbox job on READY, filter stale/unavailable/at-capacity/non-rider, pick nearest."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="d-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="d-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    near_stale = await create_test_user(role=UserRole.RIDER, label="stale")
    near_unavail = await create_test_user(role=UserRole.RIDER, label="unavail", is_available=False)
    near_inactive = await create_test_user(role=UserRole.RIDER, label="inact", is_active=False)
    near_customer_in_geo = await create_test_user(role=UserRole.CUSTOMER, label="fake-rider")
    near_full = await create_test_user(role=UserRole.RIDER, label="full", capacity=1)
    eligible_near = await create_test_user(role=UserRole.RIDER, label="win")
    eligible_far = await create_test_user(role=UserRole.RIDER, label="far")

    # Fill `near_full` capacity with an active READY assigned order.
    async with db_session_factory() as session:
        filler = Order(
            id=uuid4(),
            customer_id=customer.id,
            restaurant_id=restaurant.id,
            assigned_rider_id=near_full.id,
            assigned_at=datetime.now(tz=timezone.utc),
            status=OrderStatus.READY,
            total=Decimal("100.00"),
            currency="INR",
            delivery_address="Filler Addr",
            delivery_latitude=Decimal("17.385000"),
            delivery_longitude=Decimal("78.486000"),
            idempotency_key=f"fill-{uuid4().hex}",
            request_fingerprint="a" * 64,
        )
        session.add(filler)
        await session.commit()

    now = datetime.now(tz=timezone.utc)
    # Closest invalid candidates (forge Redis cached availability/capacity=99 to prove DB wins).
    await _set_rider_location(
        db_redis_client, db_settings, rider_id=near_stale.id,
        lat=17.3851, lng=78.4861, recorded_at=now - timedelta(seconds=61),
    )
    await _set_rider_location(
        db_redis_client, db_settings, rider_id=near_unavail.id,
        lat=17.3852, lng=78.4862, is_available_cached=True, capacity_cached=99,
    )
    await _set_rider_location(
        db_redis_client, db_settings, rider_id=near_inactive.id,
        lat=17.3852, lng=78.4862,
    )
    await _set_rider_location(
        db_redis_client, db_settings, rider_id=near_customer_in_geo.id,
        lat=17.3852, lng=78.4862,
    )
    await _set_rider_location(
        db_redis_client, db_settings, rider_id=near_full.id,
        lat=17.3853, lng=78.4863, is_available_cached=True, capacity_cached=99,
    )
    await _set_rider_location(
        db_redis_client, db_settings, rider_id=eligible_near.id,
        lat=17.3900, lng=78.4900,
    )
    await _set_rider_location(
        db_redis_client, db_settings, rider_id=eligible_far.id,
        lat=17.4050, lng=78.5000,
    )

    order_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )

    # Confirm duplicate READY job creation is a no-op.
    async with db_session_factory() as session:
        dup_job = await DispatchRepository(session).create_job_idempotent(
            order_id=order_id, max_attempts=5
        )
        assert dup_job is None
        job_count = (
            await session.execute(
                select(func.count(DispatchJob.id)).where(DispatchJob.order_id == order_id)
            )
        ).scalar_one()
        assert job_count == 1

    worker = DispatchWorker(
        session_factory=db_session_factory,
        redis_client=db_redis_client,
        settings=db_settings,
    )
    stats = await worker.run_once(block_ms=100)
    assert stats["processed"] >= 1

    # Verify offer created for `eligible_near` with 30-second expiry and no customer PII.
    offers_res = await db_client.get(
        f"/api/riders/{eligible_near.id}/offers",
        headers=auth_headers(eligible_near.id, eligible_near.role),
    )
    assert offers_res.status_code == 200
    body = offers_res.json()
    assert isinstance(body, dict) and set(body.keys()) == {"offers"}
    offers = body["offers"]
    assert len(offers) == 1
    offer = offers[0]
    assert set(offer.keys()) == {"offer_id", "order_id"}
    assert offer["order_id"] == str(order_id)
    async with db_session_factory() as session:
        stored_offer = await OfferRepository(session).get_by_id(UUID(offer["offer_id"]))
        assert stored_offer is not None
        assert stored_offer.status == OfferStatus.PENDING
        assert 29.0 <= (stored_offer.expires_at - stored_offer.created_at).total_seconds() <= 31.0

    # Unpaid order is never dispatched.
    unpaid_res = await db_client.post(
        "/api/orders",
        json={
            "restaurant_id": str(restaurant.id),
            "total": "150.00",
            "currency": "INR",
            "delivery_address": "123 Rd",
            "delivery_latitude": "17.385000",
            "delivery_longitude": "78.486000",
        },
        headers={**auth_headers(customer.id, customer.role), "Idempotency-Key": f"up-{uuid4().hex}"},
    )
    unpaid_order_id = UUID(unpaid_res.json()["id"])
    async with db_session_factory() as session:
        assert await DispatchRepository(session).get_by_order_id(unpaid_order_id) is None

    # Clean up filler order directly before teardown (fk constraints).
    async with db_session_factory() as session:
        await session.execute(update(Order).where(Order.id == filler.id).values(assigned_rider_id=None))
        await session.commit()


async def test_offer_auth_expiry_rejection_next_candidate_and_acceptance_lifecycle(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Verify RBAC, expiry/rejection advances to next rider without repeats, and pickup stays separate."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="o-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="o-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    admin = await create_test_user(role=UserRole.ADMIN, label="o-a")
    rider1 = await create_test_user(role=UserRole.RIDER, label="o-r1")
    rider2 = await create_test_user(role=UserRole.RIDER, label="o-r2")

    await _set_rider_location(db_redis_client, db_settings, rider_id=rider1.id, lat=17.3851, lng=78.4861)
    await _set_rider_location(db_redis_client, db_settings, rider_id=rider2.id, lat=17.3920, lng=78.4920)

    order_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )

    worker = DispatchWorker(
        session_factory=db_session_factory,
        redis_client=db_redis_client,
        settings=db_settings,
    )
    await worker.run_once(block_ms=100)

    r1_offers = (
        await db_client.get(
            f"/api/riders/{rider1.id}/offers",
            headers=auth_headers(rider1.id, rider1.role),
        )
    ).json()["offers"]
    offer1_id = UUID(r1_offers[0]["offer_id"])

    # Auth/RBAC checks on GET offers and POST accept.
    assert (await db_client.get(f"/api/riders/{rider1.id}/offers")).status_code == 401
    for actor in (customer, restaurant, rider2):
        assert (
            await db_client.get(
                f"/api/riders/{rider1.id}/offers",
                headers=auth_headers(actor.id, actor.role),
            )
        ).status_code == 403
    assert (
        await db_client.get(
            f"/api/riders/{rider1.id}/offers",
            headers=auth_headers(admin.id, admin.role),
        )
    ).status_code == 200

    assert (
        await db_client.post(f"/api/riders/{rider1.id}/offers/{offer1_id}/accept")
    ).status_code == 401
    for actor in (customer, restaurant, admin, rider2):
        assert (
            await db_client.post(
                f"/api/riders/{rider1.id}/offers/{offer1_id}/accept",
                headers=auth_headers(actor.id, actor.role),
            )
        ).status_code == 403
    assert (
        await db_client.post(
            f"/api/riders/{rider2.id}/offers/{offer1_id}/accept",
            headers=auth_headers(rider2.id, rider2.role),
        )
    ).status_code == 403

    # Force offer1 expired -> accept fails with 409 OFFER_EXPIRED and queues rider2.
    async with db_session_factory() as session:
        await session.execute(
            update(RiderOffer)
            .where(RiderOffer.id == offer1_id)
            .values(expires_at=datetime.now(tz=timezone.utc) - timedelta(seconds=5))
        )
        await session.commit()

    exp_res = await db_client.post(
        f"/api/riders/{rider1.id}/offers/{offer1_id}/accept",
        headers=auth_headers(rider1.id, rider1.role),
    )
    assert exp_res.status_code == 409
    assert exp_res.json()["error"]["code"] == "OFFER_EXPIRED"

    # Worker advances to rider2 (never re-offers to rider1).
    await worker.run_once(block_ms=100)
    r2_offers = (
        await db_client.get(
            f"/api/riders/{rider2.id}/offers",
            headers=auth_headers(rider2.id, rider2.role),
        )
    ).json()["offers"]
    assert len(r2_offers) == 1
    offer2_id = UUID(r2_offers[0]["offer_id"])

    # Reject rider2's offer -> no candidates remain -> exhausts to NO_RIDER_AVAILABLE.
    async with db_session_factory() as session:
        svc = _build_dispatch_service(session, db_redis_client, db_settings)
        await svc.reject_offer(rider_id=rider2.id, offer_id=offer2_id)

    for _ in range(db_settings.dispatch_max_attempts):
        async with db_session_factory() as session:
            svc = _build_dispatch_service(session, db_redis_client, db_settings)
            outcome = await svc.process_dispatch_job(order_id=order_id)
            if outcome.result == "no_rider_terminal":
                break

    async with db_session_factory() as session:
        job = await DispatchRepository(session).get_by_order_id(order_id)
        assert job is not None and job.status == DispatchJobStatus.NO_RIDER_AVAILABLE
        all_riders = await OfferRepository(session).list_offered_rider_ids_for_order(order_id)
        assert all_riders == {rider1.id, rider2.id}

    # Now test valid acceptance & separation of assignment from pickup.
    # Place a second restaurant and rider3 outside rider1/rider2's 5 km dispatch radius.
    restaurant2 = await create_test_user(
        role=UserRole.RESTAURANT,
        label="o-r2-rest",
        pickup_latitude=Decimal("17.450000"),
        pickup_longitude=Decimal("78.450000"),
    )
    rider3 = await create_test_user(role=UserRole.RIDER, label="o-r3")
    await _set_rider_location(db_redis_client, db_settings, rider_id=rider3.id, lat=17.4501, lng=78.4501)
    order2_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant2.id, restaurant2.role),
        restaurant_id=restaurant2.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
        lat="17.450000",
        lng="78.450000",
    )
    await worker.run_once(block_ms=100)
    r3_offers = (
        await db_client.get(
            f"/api/riders/{rider3.id}/offers",
            headers=auth_headers(rider3.id, rider3.role),
        )
    ).json()["offers"]
    offer3_id = UUID(r3_offers[0]["offer_id"])

    # Unavailable rider cannot accept even after receiving an offer.
    async with db_session_factory() as session:
        await session.execute(
            update(RiderProfile).where(RiderProfile.user_id == rider3.id).values(is_available=False)
        )
        await session.commit()
    unavail_acc = await db_client.post(
        f"/api/riders/{rider3.id}/offers/{offer3_id}/accept",
        headers=auth_headers(rider3.id, rider3.role),
    )
    assert unavail_acc.status_code == 409
    assert unavail_acc.json()["error"]["code"] == "RIDER_UNAVAILABLE"

    # Re-enable rider3, accept succeeds -> order stays READY until physical pickup.
    async with db_session_factory() as session:
        await session.execute(
            update(RiderProfile).where(RiderProfile.user_id == rider3.id).values(is_available=True)
        )
        await session.commit()
    acc_res = await db_client.post(
        f"/api/riders/{rider3.id}/offers/{offer3_id}/accept",
        headers=auth_headers(rider3.id, rider3.role),
    )
    assert acc_res.status_code == 200
    acc_body = acc_res.json()
    assert acc_body["offer_status"] == "ACCEPTED"
    assert acc_body["order_status"] == "READY"
    assert acc_body["assigned_rider_id"] == str(rider3.id)

    # Re-accepting already accepted offer returns 409 OFFER_ACCEPTED.
    dup_acc = await db_client.post(
        f"/api/riders/{rider3.id}/offers/{offer3_id}/accept",
        headers=auth_headers(rider3.id, rider3.role),
    )
    assert dup_acc.status_code == 409
    assert dup_acc.json()["error"]["code"] == "OFFER_ACCEPTED"

    # Assigned rider can read and progress READY -> PICKED_UP -> DELIVERED; unassigned rider cannot.
    assert (
        await db_client.get(
            f"/api/orders/{order2_id}",
            headers=auth_headers(rider1.id, rider1.role),
        )
    ).status_code == 403
    assert (
        await db_client.get(
            f"/api/orders/{order2_id}",
            headers=auth_headers(rider3.id, rider3.role),
        )
    ).status_code == 200
    for target in ("PICKED_UP", "DELIVERED"):
        step = await db_client.post(
            f"/api/orders/{order2_id}/status",
            json={"status": target},
            headers=auth_headers(rider3.id, rider3.role),
        )
        assert step.status_code == 200
        assert step.json()["status"] == target


async def test_cancelled_order_cancels_offer_and_job(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Cancelling a READY order cancels pending offers and prevents assignment."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="can-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="can-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    rider = await create_test_user(role=UserRole.RIDER, label="can-d")
    await _set_rider_location(db_redis_client, db_settings, rider_id=rider.id, lat=17.3851, lng=78.4861)

    order_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )
    worker = DispatchWorker(
        session_factory=db_session_factory,
        redis_client=db_redis_client,
        settings=db_settings,
    )
    await worker.run_once(block_ms=100)

    offers = (
        await db_client.get(
            f"/api/riders/{rider.id}/offers",
            headers=auth_headers(rider.id, rider.role),
        )
    ).json()["offers"]
    offer_id = UUID(offers[0]["offer_id"])

    cancel_res = await db_client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED", "reason": "Kitchen closed"},
        headers=auth_headers(restaurant.id, restaurant.role),
    )
    assert cancel_res.status_code == 200

    acc_res = await db_client.post(
        f"/api/riders/{rider.id}/offers/{offer_id}/accept",
        headers=auth_headers(rider.id, rider.role),
    )
    assert acc_res.status_code == 409

    async with db_session_factory() as session:
        job = await DispatchRepository(session).get_by_order_id(order_id)
        offer = await OfferRepository(session).get_by_id(offer_id)
        assert job is not None and job.status == DispatchJobStatus.CANCELLED
        assert offer is not None and offer.status == OfferStatus.CANCELLED


async def test_concurrency_constraints_capacity_expiry_and_outbox_recovery(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Verify DB unique constraints, concurrent dispatch/accept/capacity/expiry, and worker lifecycle."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="cc-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="cc-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    rider_a = await create_test_user(role=UserRole.RIDER, label="cc-a", capacity=2)
    rider_b = await create_test_user(role=UserRole.RIDER, label="cc-b", capacity=2)
    await _set_rider_location(db_redis_client, db_settings, rider_id=rider_a.id, lat=17.3851, lng=78.4861)

    # 1. Two workers concurrently dispatching the same order create exactly 1 active offer.
    order1_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )

    async def _dispatch_once() -> str:
        async with db_session_factory() as session:
            outcome = await _build_dispatch_service(
                session, db_redis_client, db_settings
            ).process_dispatch_job(order_id=order1_id)
            return outcome.result

    results = await asyncio.gather(_dispatch_once(), _dispatch_once())
    assert sorted(results) == ["awaiting_offer", "offer_created"]

    # DB partial unique index blocks a second PENDING offer for the same order directly.
    async with db_session_factory() as session:
        job1 = await DispatchRepository(session).get_by_order_id(order1_id)
        assert job1 is not None
        with pytest.raises(IntegrityError):
            await OfferRepository(session).create_offer(
                dispatch_job_id=job1.id,
                order_id=order1_id,
                rider_id=rider_b.id,
                distance_km=Decimal("0.500"),
                expires_at=datetime.now(tz=timezone.utc) + timedelta(seconds=30),
            )
        await session.rollback()

    # 2. Same rider concurrently accepting 3 offers for 3 different orders with capacity=2.
    order2_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )
    order3_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )
    await _dispatch_once()  # already awaiting_offer for order1
    async with db_session_factory() as session:
        svc = _build_dispatch_service(session, db_redis_client, db_settings)
        await svc.process_dispatch_job(order_id=order2_id)
    async with db_session_factory() as session:
        svc = _build_dispatch_service(session, db_redis_client, db_settings)
        await svc.process_dispatch_job(order_id=order3_id)

    a_offers = (
        await db_client.get(
            f"/api/riders/{rider_a.id}/offers",
            headers=auth_headers(rider_a.id, rider_a.role),
        )
    ).json()["offers"]
    pending_ids = [o["offer_id"] for o in a_offers]
    assert len(pending_ids) == 3

    acc_responses = await asyncio.gather(
        *(
            db_client.post(
                f"/api/riders/{rider_a.id}/offers/{oid}/accept",
                headers=auth_headers(rider_a.id, rider_a.role),
            )
            for oid in pending_ids
        )
    )
    codes = sorted(r.status_code for r in acc_responses)
    assert codes == [200, 200, 409]
    failed_acc = next(r for r in acc_responses if r.status_code == 409)
    assert failed_acc.json()["error"]["code"] == "RIDER_AT_CAPACITY"

    async with db_session_factory() as session:
        assigned_count = await OrderRepository(session).count_active_assignments_for_rider(
            rider_a.id
        )
        assert assigned_count == 2

    # 3. Expiration racing with acceptance has exactly one valid outcome.
    await _set_rider_location(db_redis_client, db_settings, rider_id=rider_b.id, lat=17.3852, lng=78.4862)
    order4_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )
    async with db_session_factory() as session:
        outcome4 = await _build_dispatch_service(
            session, db_redis_client, db_settings
        ).process_dispatch_job(order_id=order4_id)
        assert outcome4.offer_id is not None
        offer4_id = outcome4.offer_id
        # Force expiry so sweep and accept race directly.
        await session.execute(
            update(RiderOffer)
            .where(RiderOffer.id == offer4_id)
            .values(expires_at=datetime.now(tz=timezone.utc) - timedelta(seconds=1))
        )
        await session.commit()

    async def _sweep_once() -> int:
        async with db_session_factory() as session:
            return await _build_dispatch_service(
                session, db_redis_client, db_settings
            ).sweep_expired_offers()

    _swept, race_acc = await asyncio.gather(
        _sweep_once(),
        db_client.post(
            f"/api/riders/{rider_b.id}/offers/{offer4_id}/accept",
            headers=auth_headers(rider_b.id, rider_b.role),
        ),
    )
    assert race_acc.status_code == 409
    assert race_acc.json()["error"]["code"] == "OFFER_EXPIRED"

    # 4. Duplicate queue delivery & outbox recovery are harmless and acknowledged.
    queue = DispatchQueue(db_redis_client, key_prefix=db_settings.redis_key_prefix)
    await queue.ensure_group()
    async with db_session_factory() as session:
        job4 = await DispatchRepository(session).get_by_order_id(order4_id)
        assert job4 is not None
        await queue.publish(dispatch_job_id=job4.id, order_id=order4_id)
        await queue.publish(dispatch_job_id=job4.id, order_id=order4_id)

    worker = DispatchWorker(
        session_factory=db_session_factory,
        redis_client=db_redis_client,
        settings=db_settings,
    )
    await worker.run_once(block_ms=100)
    pending_after = await db_redis_client.xpending(queue.stream_key, queue.group_name)
    assert pending_after["pending"] == 0

    # 5. Embedded worker lifespan startup & graceful shutdown.
    worker_settings = db_settings.model_copy(update={"dispatch_worker_enabled": True})
    worker_app: FastAPI = create_app(worker_settings)
    async with lifespan(worker_app):
        assert worker_app.state.dispatch_worker_task is not None
        assert not worker_app.state.dispatch_worker_task.done()
    assert worker_app.state.dispatch_worker_task is None


async def test_dispatch_expands_past_50_closer_ineligible_riders(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Ensure >50 closer stale/invalid/unavailable riders never hide an eligible rider within radius."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="pg-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="pg-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    unavail_1 = await create_test_user(role=UserRole.RIDER, label="pg-u1", is_available=False)
    unavail_2 = await create_test_user(role=UserRole.RIDER, label="pg-u2", is_available=False)
    inactive = await create_test_user(role=UserRole.RIDER, label="pg-in", is_active=False)
    at_cap = await create_test_user(role=UserRole.RIDER, label="pg-cap", capacity=1)
    eligible = await create_test_user(role=UserRole.RIDER, label="pg-ok")

    async with db_session_factory() as session:
        session.add(
            Order(
                id=uuid4(),
                customer_id=customer.id,
                restaurant_id=restaurant.id,
                assigned_rider_id=at_cap.id,
                assigned_at=datetime.now(tz=timezone.utc),
                status=OrderStatus.READY,
                total=Decimal("99.00"),
                currency="INR",
                delivery_address="Cap Filler",
                delivery_latitude=Decimal("17.385000"),
                delivery_longitude=Decimal("78.486000"),
                idempotency_key=f"pg-fill-{uuid4().hex}",
                request_fingerprint="b" * 64,
            )
        )
        await session.commit()

    repo = RiderLocationRepository(db_redis_client, key_prefix=db_settings.redis_key_prefix)
    now = datetime.now(tz=timezone.utc)
    stale_time = now - timedelta(seconds=120)

    # 52 stale riders + 4 fresh unregistered UUIDs + 4 ineligible DB riders = 60 closer entries.
    async with db_redis_client.pipeline(transaction=True) as pipe:
        for i in range(52):
            fake_id = uuid4()
            lat = 17.38505 + i * 0.00005
            pipe.geoadd(repo.locations_key, (78.48605, lat, str(fake_id)))
            pipe.zadd(repo.last_seen_key, {str(fake_id): stale_time.timestamp()})
            pipe.hset(
                repo.meta_key(fake_id),
                mapping={
                    "lat": repr(lat),
                    "lng": repr(78.48605),
                    "last_seen": repr(stale_time.timestamp()),
                    "recorded_at": stale_time.isoformat(),
                    "is_available": "1",
                    "capacity": "2",
                },
            )
        for i in range(4):
            ghost_id = uuid4()
            lat = 17.3880 + i * 0.0001
            pipe.geoadd(repo.locations_key, (78.48605, lat, str(ghost_id)))
            pipe.zadd(repo.last_seen_key, {str(ghost_id): now.timestamp()})
            pipe.hset(
                repo.meta_key(ghost_id),
                mapping={
                    "lat": repr(lat),
                    "lng": repr(78.48605),
                    "last_seen": repr(now.timestamp()),
                    "recorded_at": now.isoformat(),
                    "is_available": "1",
                    "capacity": "2",
                },
            )
        await pipe.execute()

    for idx, rider in enumerate((unavail_1, unavail_2, inactive, at_cap)):
        await _set_rider_location(
            db_redis_client,
            db_settings,
            rider_id=rider.id,
            lat=17.3890 + idx * 0.0001,
            lng=78.48605,
        )

    # Candidate #61 (~2.0 km away, well inside 5 km radius).
    await _set_rider_location(
        db_redis_client,
        db_settings,
        rider_id=eligible.id,
        lat=17.4030,
        lng=78.48605,
    )

    order_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )

    async with db_session_factory() as session:
        outcome = await _build_dispatch_service(
            session, db_redis_client, db_settings
        ).process_dispatch_job(order_id=order_id)
    assert outcome.result == "offer_created"
    assert outcome.rider_id == eligible.id

    # Verify strict cap prevents unbounded traversal when max_total_candidates is reached.
    capped = await repo.find_nearby_fresh_riders(
        lat=17.3850,
        lng=78.4860,
        radius_km=5.0,
        now_epoch=now.timestamp(),
        freshness_seconds=60,
        max_candidates=50,
    )
    assert eligible.id not in {c.rider_id for c in capped}


async def test_outbox_recovery_redis_failure_crash_pel_reclaim_and_terminal_jobs(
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
    """Verify outbox durability across publish failure, crash before ack, restart expiry, and retries."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="ob-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="ob-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    rider1 = await create_test_user(role=UserRole.RIDER, label="ob-r1")
    rider2 = await create_test_user(role=UserRole.RIDER, label="ob-r2")
    await _set_rider_location(db_redis_client, db_settings, rider_id=rider1.id, lat=17.3851, lng=78.4861)
    await _set_rider_location(db_redis_client, db_settings, rider_id=rider2.id, lat=17.3920, lng=78.4920)

    # 1. Redis publish failure on READY keeps job durable (published_at IS NULL) and recovers via relay.
    original_publish = DispatchQueue.publish

    async def _fail_publish(self, *, dispatch_job_id: UUID, order_id: UUID) -> str:
        raise RedisConnectionError("simulated redis outage")

    monkeypatch.setattr(DispatchQueue, "publish", _fail_publish)
    order1_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )
    monkeypatch.setattr(DispatchQueue, "publish", original_publish)

    async with db_session_factory() as session:
        job1 = await DispatchRepository(session).get_by_order_id(order1_id)
        assert job1 is not None
        assert job1.status == DispatchJobStatus.PENDING
        assert job1.published_at is None

    worker1 = DispatchWorker(
        session_factory=db_session_factory,
        redis_client=db_redis_client,
        settings=db_settings,
        consumer_name="worker-initial",
    )
    stats = await worker1.run_once(block_ms=100)
    assert stats["relayed"] >= 1
    assert stats["processed"] >= 1

    async with db_session_factory() as session:
        job1_after = await DispatchRepository(session).get_by_order_id(order1_id)
        assert job1_after is not None and job1_after.status == DispatchJobStatus.AWAITING_OFFER
        assert job1_after.published_at is not None

    # 2. Simulated crash after XADD before published_at update is harmlessly deduplicated.
    async with db_session_factory() as session:
        await session.execute(
            update(DispatchJob)
            .where(DispatchJob.order_id == order1_id)
            .values(status=DispatchJobStatus.PENDING, published_at=None)
        )
        await session.commit()
    queue = DispatchQueue(db_redis_client, key_prefix=db_settings.redis_key_prefix)
    await queue.ensure_group()
    await queue.publish(dispatch_job_id=job1.id, order_id=order1_id)
    await worker1.run_once(block_ms=100)

    async with db_session_factory() as session:
        offers_cnt = (
            await session.execute(
                select(func.count(RiderOffer.id)).where(RiderOffer.order_id == order1_id)
            )
        ).scalar_one()
        assert offers_cnt == 1

    # 3. Consumer crash before XACK -> recovered by another worker via XPENDING + XCLAIM.
    await queue.publish(dispatch_job_id=job1.id, order_id=order1_id)
    crashed_batch = await queue.read_batch(
        consumer_name="crashed-consumer",
        count=10,
        block_ms=50,
    )
    assert len(crashed_batch) == 1
    await asyncio.sleep(0.08)

    recovery_settings = db_settings.model_copy(update={"dispatch_stream_claim_idle_ms": 50})
    worker2 = DispatchWorker(
        session_factory=db_session_factory,
        redis_client=db_redis_client,
        settings=recovery_settings,
        consumer_name="worker-restarted",
    )
    rec_stats = await worker2.run_once(block_ms=50)
    assert rec_stats["reclaimed"] >= 1
    assert rec_stats["processed"] >= 1
    pending_info = await db_redis_client.xpending(queue.stream_key, queue.group_name)
    assert pending_info["pending"] == 0

    # 4. Expired offer recovered after worker restart advances cleanly to rider2.
    async with db_session_factory() as session:
        await session.execute(
            update(RiderOffer)
            .where(RiderOffer.order_id == order1_id, RiderOffer.rider_id == rider1.id)
            .values(expires_at=datetime.now(tz=timezone.utc) - timedelta(seconds=5))
        )
        await session.commit()
    restart_stats = await worker2.run_once(block_ms=100)
    assert restart_stats["expired"] >= 1
    async with db_session_factory() as session:
        offers = (
            await session.execute(
                select(RiderOffer).where(RiderOffer.order_id == order1_id)
            )
        ).scalars().all()
        by_rider = {o.rider_id: o.status for o in offers}
        assert by_rider == {rider1.id: OfferStatus.EXPIRED, rider2.id: OfferStatus.PENDING}

    # 5. Terminal dispatch jobs are never republished even if published_at is NULL.
    async with db_session_factory() as session:
        for terminal_status in (
            DispatchJobStatus.ASSIGNED,
            DispatchJobStatus.CANCELLED,
            DispatchJobStatus.NO_RIDER_AVAILABLE,
        ):
            await session.execute(
                update(DispatchJob)
                .where(DispatchJob.order_id == order1_id)
                .values(status=terminal_status, published_at=None)
            )
            await session.flush()
            due = await DispatchRepository(session).list_unpublished_ready_jobs(
                now=datetime.now(tz=timezone.utc) + timedelta(hours=1),
            )
            assert all(j.order_id != order1_id for j in due)
        await session.rollback()

    # 6. Transient Redis error during GEO lookup retries safely and terminates at max_attempts.
    order2_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )

    async def _fail_geo(self, **_kwargs):
        raise RedisConnectionError("geo store down")
        yield  # pragma: no cover

    monkeypatch.setattr(RiderLocationRepository, "iter_nearby_fresh_rider_batches", _fail_geo)
    for attempt in range(1, db_settings.dispatch_max_attempts + 1):
        async with db_session_factory() as session:
            out = await _build_dispatch_service(
                session, db_redis_client, db_settings
            ).process_dispatch_job(order_id=order2_id)
        if attempt < db_settings.dispatch_max_attempts:
            assert out.result == "retry_scheduled"
        else:
            assert out.result == "no_rider_terminal"

    async with db_session_factory() as session:
        job2 = await DispatchRepository(session).get_by_order_id(order2_id)
        assert job2 is not None
        assert job2.status == DispatchJobStatus.NO_RIDER_AVAILABLE
        assert job2.last_error == "LOCATION_STORE_UNAVAILABLE"

    # 7. Atomic rollback: READY transition fails completely if outbox job creation raises.
    order3_res = await db_client.post(
        "/api/orders",
        json={
            "restaurant_id": str(restaurant.id),
            "total": "210.00",
            "currency": "INR",
            "delivery_address": "Rollback Rd",
            "delivery_latitude": "17.385000",
            "delivery_longitude": "78.486000",
        },
        headers={**auth_headers(customer.id, customer.role), "Idempotency-Key": f"rb-{uuid4().hex}"},
    )
    order3_id = UUID(order3_res.json()["id"])
    pay3_body = json.dumps(
        {
            "id": f"{test_event_prefix}-{uuid4().hex[:10]}",
            "type": "payment.succeeded",
            "data": {"order_id": str(order3_id), "amount": 210.0},
        },
        separators=(",", ":"),
    ).encode("utf-8")
    assert (
        await db_client.post(
            "/api/payments/webhook",
            content=pay3_body,
            headers=_sign_webhook(pay3_body, webhook_secret),
        )
    ).status_code == 200
    assert (
        await db_client.post(
            f"/api/orders/{order3_id}/status",
            json={"status": "ACCEPTED"},
            headers=auth_headers(restaurant.id, restaurant.role),
        )
    ).status_code == 200

    async def _boom_job(self, **_kwargs):
        raise RuntimeError("simulated db failure during outbox insert")

    monkeypatch.setattr(DispatchRepository, "create_job_idempotent", _boom_job)
    fail_ready = await db_client.post(
        f"/api/orders/{order3_id}/status",
        json={"status": "READY"},
        headers=auth_headers(restaurant.id, restaurant.role),
    )
    assert fail_ready.status_code == 500
    async with db_session_factory() as session:
        order3 = await OrderRepository(session).get_by_id(order3_id)
        assert order3 is not None and order3.status == OrderStatus.ACCEPTED
        assert await DispatchRepository(session).get_by_order_id(order3_id) is None


async def test_two_riders_order_contention_and_all_non_pending_statuses(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Verify ORDER_ALREADY_ASSIGNED lock race, unique accepted constraint, and non-PENDING guards."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="tr-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="tr-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    rider_a = await create_test_user(role=UserRole.RIDER, label="tr-a")
    rider_b = await create_test_user(role=UserRole.RIDER, label="tr-b")
    await _set_rider_location(db_redis_client, db_settings, rider_id=rider_a.id, lat=17.3851, lng=78.4861)

    order_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )
    async with db_session_factory() as session:
        out = await _build_dispatch_service(
            session, db_redis_client, db_settings
        ).process_dispatch_job(order_id=order_id)
        assert out.offer_id is not None
        offer_a_id = out.offer_id
        job = await DispatchRepository(session).get_by_order_id(order_id)
        assert job is not None
        job_id = job.id

    # Deterministic lock race: tx1 locks order, assigns rider_b, commits; rider_a accept waits & fails.
    order_locked = asyncio.Event()
    release_lock = asyncio.Event()

    async def _assign_other_rider() -> None:
        async with db_session_factory() as s:
            order = await OrderRepository(s).get_by_id_for_update(order_id)
            assert order is not None
            order_locked.set()
            await release_lock.wait()
            order.assigned_rider_id = rider_b.id
            order.assigned_at = datetime.now(tz=timezone.utc)
            await s.commit()

    tx1 = asyncio.create_task(_assign_other_rider())
    await order_locked.wait()
    accept_task = asyncio.create_task(
        db_client.post(
            f"/api/riders/{rider_a.id}/offers/{offer_a_id}/accept",
            headers=auth_headers(rider_a.id, rider_a.role),
        )
    )
    await asyncio.sleep(0.08)
    release_lock.set()
    await tx1
    acc_res = await accept_task
    assert acc_res.status_code == 409
    assert acc_res.json()["error"]["code"] == "ORDER_ALREADY_ASSIGNED"

    async with db_session_factory() as session:
        order = await OrderRepository(session).get_by_id(order_id)
        assert order is not None and order.assigned_rider_id == rider_b.id
        # Partial unique index blocks a second ACCEPTED offer for the same order.
        await session.execute(
            update(RiderOffer)
            .where(RiderOffer.id == offer_a_id)
            .values(status=OfferStatus.ACCEPTED)
        )
        await session.commit()
        with pytest.raises(IntegrityError):
            session.add(
                RiderOffer(
                    id=uuid4(),
                    dispatch_job_id=job_id,
                    order_id=order_id,
                    rider_id=rider_b.id,
                    status=OfferStatus.ACCEPTED,
                    distance_km=Decimal("0.200"),
                    expires_at=datetime.now(tz=timezone.utc) + timedelta(seconds=30),
                )
            )
            await session.flush()
        await session.rollback()

    # Explicitly assert REJECTED and CANCELLED offers cannot be accepted (409).
    for non_pending, expected_code in (
        (OfferStatus.REJECTED, "OFFER_REJECTED"),
        (OfferStatus.CANCELLED, "OFFER_CANCELLED"),
    ):
        async with db_session_factory() as session:
            await session.execute(
                update(RiderOffer)
                .where(RiderOffer.id == offer_a_id)
                .values(status=non_pending)
            )
            await session.commit()
        res = await db_client.post(
            f"/api/riders/{rider_a.id}/offers/{offer_a_id}/accept",
            headers=auth_headers(rider_a.id, rider_a.role),
        )
        assert res.status_code == 409
        assert res.json()["error"]["code"] == expected_code


async def test_cancellation_racing_with_acceptance_never_assigns_cancelled_order(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Verify cancelled orders are never assigned under lock contention or concurrent requests."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="cr-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="cr-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    rider = await create_test_user(role=UserRole.RIDER, label="cr-d")
    await _set_rider_location(db_redis_client, db_settings, rider_id=rider.id, lat=17.3851, lng=78.4861)

    # Case A: Deterministic lock race where cancel wins orders row lock before accept.
    order1_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )
    async with db_session_factory() as session:
        out1 = await _build_dispatch_service(
            session, db_redis_client, db_settings
        ).process_dispatch_job(order_id=order1_id)
        assert out1.offer_id is not None
        offer1_id = out1.offer_id

    locked = asyncio.Event()
    release = asyncio.Event()

    async def _hold_and_cancel() -> None:
        async with db_session_factory() as s:
            order = await OrderRepository(s).get_by_id_for_update(order1_id)
            assert order is not None
            locked.set()
            await release.wait()
            order.status = OrderStatus.CANCELLED
            order.cancelled_by_id = restaurant.id
            await s.commit()

    cancel_tx = asyncio.create_task(_hold_and_cancel())
    await locked.wait()
    accept_task = asyncio.create_task(
        db_client.post(
            f"/api/riders/{rider.id}/offers/{offer1_id}/accept",
            headers=auth_headers(rider.id, rider.role),
        )
    )
    await asyncio.sleep(0.08)
    release.set()
    await cancel_tx
    accept_res = await accept_task
    assert accept_res.status_code == 409
    assert accept_res.json()["error"]["code"] == "ORDER_NOT_ELIGIBLE"

    async with db_session_factory() as session:
        order1 = await OrderRepository(session).get_by_id(order1_id)
        offer1 = await OfferRepository(session).get_by_id(offer1_id)
        assert order1 is not None and order1.status == OrderStatus.CANCELLED
        assert order1.assigned_rider_id is None
        assert offer1 is not None and offer1.status == OfferStatus.CANCELLED

    # Case B: Free concurrent HTTP race between restaurant CANCEL and rider ACCEPT.
    order2_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )
    async with db_session_factory() as session:
        out2 = await _build_dispatch_service(
            session, db_redis_client, db_settings
        ).process_dispatch_job(order_id=order2_id)
        assert out2.offer_id is not None
        offer2_id = out2.offer_id

    cancel_http, accept_http = await asyncio.gather(
        db_client.post(
            f"/api/orders/{order2_id}/status",
            json={"status": "CANCELLED", "reason": "Race test"},
            headers=auth_headers(restaurant.id, restaurant.role),
        ),
        db_client.post(
            f"/api/riders/{rider.id}/offers/{offer2_id}/accept",
            headers=auth_headers(rider.id, rider.role),
        ),
    )
    assert cancel_http.status_code == 200
    assert accept_http.status_code in {200, 409}

    async with db_session_factory() as session:
        order2 = await OrderRepository(session).get_by_id(order2_id)
        offer2 = await OfferRepository(session).get_by_id(offer2_id)
        assert order2 is not None and order2.status == OrderStatus.CANCELLED
        assert offer2 is not None
        if accept_http.status_code == 409:
            assert order2.assigned_rider_id is None
            assert offer2.status == OfferStatus.CANCELLED
        else:
            assert order2.assigned_rider_id == rider.id
            assert offer2.status == OfferStatus.ACCEPTED


async def test_accept_racing_with_reject_prevents_stale_identity_map_overwrite(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Regression test for scalar discovery + populate_existing=True on concurrent accept/reject."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="ar-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="ar-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    rider = await create_test_user(role=UserRole.RIDER, label="ar-d")
    await _set_rider_location(db_redis_client, db_settings, rider_id=rider.id, lat=17.3851, lng=78.4861)

    # Variant 1: reject commits while accept waits on orders lock -> accept must fail 409 OFFER_REJECTED.
    order1_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )
    async with db_session_factory() as session:
        out1 = await _build_dispatch_service(
            session, db_redis_client, db_settings
        ).process_dispatch_job(order_id=order1_id)
        assert out1.offer_id is not None
        offer1_id = out1.offer_id

    locked1 = asyncio.Event()
    release1 = asyncio.Event()

    async def _hold_and_reject() -> None:
        async with db_session_factory() as s:
            await OrderRepository(s).get_by_id_for_update(order1_id)
            locked1.set()
            await release1.wait()
            offer = await OfferRepository(s).get_by_id_for_update(offer1_id)
            assert offer is not None
            offer.status = OfferStatus.REJECTED
            offer.responded_at = datetime.now(tz=timezone.utc)
            await s.commit()

    tx1 = asyncio.create_task(_hold_and_reject())
    await locked1.wait()
    accept_task = asyncio.create_task(
        db_client.post(
            f"/api/riders/{rider.id}/offers/{offer1_id}/accept",
            headers=auth_headers(rider.id, rider.role),
        )
    )
    await asyncio.sleep(0.08)
    release1.set()
    await tx1
    acc_res = await accept_task
    assert acc_res.status_code == 409
    assert acc_res.json()["error"]["code"] == "OFFER_REJECTED"

    async with db_session_factory() as session:
        order1 = await OrderRepository(session).get_by_id(order1_id)
        assert order1 is not None and order1.assigned_rider_id is None

    # Variant 2: accept commits while reject waits on orders lock -> reject must fail OFFER_NOT_PENDING.
    order2_id = await _create_paid_ready_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        restaurant_id=restaurant.id,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )
    async with db_session_factory() as session:
        out2 = await _build_dispatch_service(
            session, db_redis_client, db_settings
        ).process_dispatch_job(order_id=order2_id)
        assert out2.offer_id is not None
        offer2_id = out2.offer_id

    locked2 = asyncio.Event()
    release2 = asyncio.Event()

    async def _hold_and_accept() -> None:
        async with db_session_factory() as s:
            order = await OrderRepository(s).get_by_id_for_update(order2_id)
            assert order is not None
            locked2.set()
            await release2.wait()
            offer = await OfferRepository(s).get_by_id_for_update(offer2_id)
            assert offer is not None
            now_utc = datetime.now(tz=timezone.utc)
            order.assigned_rider_id = rider.id
            order.assigned_at = now_utc
            offer.status = OfferStatus.ACCEPTED
            offer.responded_at = now_utc
            await s.commit()

    async def _call_reject() -> None:
        async with db_session_factory() as s:
            await _build_dispatch_service(
                s, db_redis_client, db_settings
            ).reject_offer(rider_id=rider.id, offer_id=offer2_id)

    tx2 = asyncio.create_task(_hold_and_accept())
    await locked2.wait()
    reject_task = asyncio.create_task(_call_reject())
    await asyncio.sleep(0.08)
    release2.set()
    await tx2
    with pytest.raises(ConflictError) as exc_info:
        await reject_task
    assert exc_info.value.code == "OFFER_NOT_PENDING"

    async with db_session_factory() as session:
        order2 = await OrderRepository(session).get_by_id(order2_id)
        offer2 = await OfferRepository(session).get_by_id(offer2_id)
        assert order2 is not None and order2.assigned_rider_id == rider.id
        assert offer2 is not None and offer2.status == OfferStatus.ACCEPTED
