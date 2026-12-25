"""Unit and real PostgreSQL/Redis integration tests for Phase 10C route batching."""

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import time
from uuid import UUID, uuid4

from httpx import ASGITransport, AsyncClient
import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.api.errors import ConflictError
from app.core.config import Settings
from app.core.webhook_signature import compute_webhook_signature
from app.main import create_app
from app.models.dispatch import DispatchJob, DispatchJobStatus, OfferStatus, RiderOffer
from app.models.order import Order, OrderStatus, PaymentStatus
from app.models.restaurant_profile import RestaurantProfile
from app.models.route import (
    DeliveryRoute,
    RouteOriginMode,
    RouteStatus,
    RouteStop,
    StopStatus,
    StopType,
)
from app.models.user import User, UserRole
from app.repositories.dispatch_queue import DispatchQueue
from app.repositories.dispatch_repository import DispatchRepository, OfferRepository
from app.repositories.order_repository import OrderRepository
from app.repositories.restaurant_repository import RestaurantRepository
from app.repositories.rider_location_repository import (
    RiderLocationRepository,
    StoredRiderLocation,
)
from app.repositories.rider_repository import RiderRepository
from app.repositories.route_repository import RouteRepository
from app.repositories.tracking_repository import TrackingEventRepository
from app.repositories.user_repository import UserRepository
from app.schemas.order import UpdateOrderStatusRequest
from app.schemas.tracking import TrackingEventName
from app.services.dispatch_service import DispatchService
from app.services.eta_service import EtaService, RouteStopPoint
from app.services.order_service import OrderService
from app.services.route_batching import (
    BatchOrderCandidate,
    PlannedStop,
    evaluate_batch_compatibility,
)
from app.services.surge_service import SurgeService
from app.services.tracking_hub import OrderTrackingHub
from app.services.tracking_service import OrderTrackingPublisher, build_tracking_payload
from app.workers.dispatch_worker import DispatchWorker


def _sign_webhook(raw_body: bytes, secret: str) -> dict[str, str]:
    ts = int(time.time())
    sig = compute_webhook_signature(timestamp=ts, raw_body=raw_body, secret=secret)
    return {"Content-Type": "application/json", "X-Signature": f"t={ts},v1={sig}"}


def _make_candidate(
    *,
    restaurant_id: UUID | None = None,
    status: OrderStatus = OrderStatus.READY,
    payment_status: PaymentStatus = PaymentStatus.PAID,
    assigned_rider_id: UUID | None = None,
    pickup_lat: float | None = 17.400,
    pickup_lng: float | None = 78.500,
    delivery_lat: float | None = 17.410,
    delivery_lng: float | None = 78.500,
    pickup_completed: bool = False,
    picked_up_at: datetime | None = None,
) -> BatchOrderCandidate:
    return BatchOrderCandidate(
        order_id=uuid4(),
        restaurant_id=restaurant_id or uuid4(),
        status=status,
        payment_status=payment_status,
        assigned_rider_id=assigned_rider_id,
        pickup_lat=pickup_lat,
        pickup_lng=pickup_lng,
        delivery_lat=delivery_lat,
        delivery_lng=delivery_lng,
        pickup_completed=pickup_completed,
        picked_up_at=picked_up_at,
    )


def _batch_settings(
    db_settings: Settings,
    *,
    surge_enabled: bool = False,
    rate_limit_enabled: bool = True,
    max_orders: int = 2,
) -> Settings:
    return db_settings.model_copy(
        update={
            "route_batching_enabled": True,
            "route_max_orders": max_orders,
            "surge_dispatch_enabled": surge_enabled,
            "rate_limit_enabled": rate_limit_enabled,
        }
    )


async def _make_batch_app(
    settings: Settings,
    db_engine: AsyncEngine,
    db_session_factory: async_sessionmaker[AsyncSession],
    db_redis_client: Redis | None,
) -> tuple[AsyncClient, object]:
    application = create_app(settings)
    application.state.db_engine = db_engine
    application.state.db_session_factory = db_session_factory
    application.state.redis_client = db_redis_client
    hub = (
        OrderTrackingHub(
            redis_client=db_redis_client,
            channel=f"{settings.redis_key_prefix}:tracking:events",
            subscriber_queue_size=settings.tracking_subscriber_queue_size,
            max_subscribers=settings.tracking_max_subscribers,
        )
        if db_redis_client is not None
        else None
    )
    application.state.tracking_hub = hub
    client = AsyncClient(transport=ASGITransport(app=application), base_url="http://testserver")
    return client, hub


async def _create_paid_ready_order(
    client: AsyncClient,
    *,
    customer_headers: dict[str, str],
    restaurant_headers: dict[str, str],
    restaurant_id: UUID,
    webhook_secret: str,
    event_prefix: str,
    delivery_lat: str = "17.410000",
    delivery_lng: str = "78.500000",
    delivery_address: str = "10 Batch Road",
    total: str = "300.00",
) -> UUID:
    res = await client.post(
        "/api/orders",
        json={
            "restaurant_id": str(restaurant_id),
            "total": total,
            "currency": "INR",
            "delivery_address": delivery_address,
            "delivery_latitude": delivery_lat,
            "delivery_longitude": delivery_lng,
        },
        headers={**customer_headers, "Idempotency-Key": f"rb-{uuid4().hex}"},
    )
    assert res.status_code == 201
    order_id = UUID(res.json()["id"])

    raw = json.dumps(
        {
            "id": f"{event_prefix}-{uuid4().hex[:10]}",
            "type": "payment.succeeded",
            "data": {"order_id": str(order_id), "amount": float(total)},
        },
        separators=(",", ":"),
    ).encode("utf-8")
    assert (
        await client.post(
            "/api/payments/webhook",
            content=raw,
            headers=_sign_webhook(raw, webhook_secret),
        )
    ).status_code == 200
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=restaurant_headers,
        )
    ).status_code == 200
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers=restaurant_headers,
        )
    ).status_code == 200
    return order_id


def _build_dispatch_service(
    session: AsyncSession,
    *,
    redis_client: Redis | None,
    settings: Settings,
) -> DispatchService:
    loc_repo = RiderLocationRepository(redis_client, key_prefix=settings.redis_key_prefix)
    tracking_repo = TrackingEventRepository(
        redis_client,
        key_prefix=settings.redis_key_prefix,
        stream_maxlen=settings.tracking_stream_maxlen,
        stream_ttl_seconds=settings.tracking_stream_ttl_seconds,
    )
    eta = EtaService(
        avg_speed_kmh=settings.eta_avg_speed_kmh,
        prep_buffer_minutes=settings.eta_prep_buffer_minutes,
        freshness_seconds=settings.rider_location_freshness_seconds,
    )
    publisher = OrderTrackingPublisher(
        tracking_repo=tracking_repo,
        eta_service=eta,
        freshness_seconds=settings.rider_location_freshness_seconds,
    )
    return DispatchService(
        session=session,
        orders=OrderRepository(session),
        riders=RiderRepository(session),
        restaurants=RestaurantRepository(session),
        locations=loc_repo,
        dispatch_jobs=DispatchRepository(session),
        offers=OfferRepository(session),
        queue=DispatchQueue(redis_client, key_prefix=settings.redis_key_prefix)
        if redis_client is not None
        else None,
        settings=settings,
        tracking_publisher=publisher,
        surge_service=SurgeService(redis_client=redis_client, settings=settings),
        routes=RouteRepository(session),
    )


def test_batch_compatibility_all_rules() -> None:
    """Cover compatibility rules 1–10 including pickup, detour, drop-off, cap, age, and coords."""
    now = datetime(2026, 12, 25, 8, 0, 0, tzinfo=timezone.utc)
    rest_a = uuid4()
    rest_b = uuid4()

    # 1. Same restaurant compatible orders (collinear north).
    o1 = _make_candidate(restaurant_id=rest_a, pickup_lat=17.400, pickup_lng=78.500, delivery_lat=17.410, delivery_lng=78.500)
    o2 = _make_candidate(restaurant_id=rest_a, pickup_lat=17.400, pickup_lng=78.500, delivery_lat=17.416, delivery_lng=78.501)
    r_same = evaluate_batch_compatibility(
        existing_orders=[o1],
        candidate=o2,
        rider_capacity=2,
        rider_lat=17.400,
        rider_lng=78.500,
        now=now,
    )
    assert r_same.compatible and r_same.same_restaurant and r_same.origin_mode == RouteOriginMode.BATCHED
    assert len(r_same.stops) == 4
    seqs = { (s.order_id, s.stop_type): s.sequence for s in r_same.stops }
    assert seqs[(o1.order_id, StopType.PICKUP)] < seqs[(o1.order_id, StopType.DROPOFF)]
    assert seqs[(o2.order_id, StopType.PICKUP)] < seqs[(o2.order_id, StopType.DROPOFF)]

    # 2. Different restaurant pickup distance within 0.5 km (~0.33 km apart).
    o2_near = _make_candidate(restaurant_id=rest_b, pickup_lat=17.403, pickup_lng=78.500, delivery_lat=17.416, delivery_lng=78.501)
    r_near = evaluate_batch_compatibility(
        existing_orders=[o1], candidate=o2_near, rider_capacity=2, rider_lat=17.400, rider_lng=78.500, now=now
    )
    assert r_near.compatible and not r_near.same_restaurant
    assert r_near.pickup_distance_km is not None and r_near.pickup_distance_km <= 0.5

    # 3. Different restaurant pickup distance outside 0.5 km (~0.78 km apart).
    o2_far = _make_candidate(restaurant_id=rest_b, pickup_lat=17.407, pickup_lng=78.500, delivery_lat=17.416, delivery_lng=78.501)
    r_far = evaluate_batch_compatibility(
        existing_orders=[o1], candidate=o2_far, rider_capacity=2, rider_lat=17.400, rider_lng=78.500, now=now
    )
    assert not r_far.compatible and r_far.reason == "PICKUP_DISTANCE_EXCEEDED"

    # 4. Detour distance below and above threshold.
    assert evaluate_batch_compatibility(
        existing_orders=[o1], candidate=o2_near, rider_capacity=2, rider_lat=17.400, rider_lng=78.500, now=now, max_detour_km=1.5
    ).compatible
    o2_opp = _make_candidate(restaurant_id=rest_a, pickup_lat=17.400, pickup_lng=78.500, delivery_lat=17.390, delivery_lng=78.500)
    r_detour_d = evaluate_batch_compatibility(
        existing_orders=[o1], candidate=o2_opp, rider_capacity=2, rider_lat=17.400, rider_lng=78.500, now=now, max_detour_km=1.5
    )
    assert not r_detour_d.compatible and r_detour_d.reason == "DETOUR_DISTANCE_EXCEEDED"

    # 5. Detour time below and above threshold (2 min intermediate dwell -> fails 1.5 min cap, passes 6.0 min).
    assert evaluate_batch_compatibility(
        existing_orders=[o1], candidate=o2, rider_capacity=2, rider_lat=17.400, rider_lng=78.500, now=now, max_detour_minutes=6.0
    ).compatible
    r_detour_t = evaluate_batch_compatibility(
        existing_orders=[o1], candidate=o2, rider_capacity=2, rider_lat=17.400, rider_lng=78.500, now=now, max_detour_minutes=1.5
    )
    assert not r_detour_t.compatible and r_detour_t.reason == "DETOUR_TIME_EXCEEDED"

    # 6. Drop-off separation threshold for different restaurants (<= 2.5 km vs > 2.5 km).
    o2_drop_ok = _make_candidate(restaurant_id=rest_b, pickup_lat=17.403, pickup_lng=78.500, delivery_lat=17.420, delivery_lng=78.500)
    assert evaluate_batch_compatibility(
        existing_orders=[o1], candidate=o2_drop_ok, rider_capacity=2, rider_lat=17.400, rider_lng=78.500, now=now
    ).compatible
    o2_drop_far = _make_candidate(restaurant_id=rest_b, pickup_lat=17.403, pickup_lng=78.500, delivery_lat=17.440, delivery_lng=78.500)
    r_drop_far = evaluate_batch_compatibility(
        existing_orders=[o1], candidate=o2_drop_far, rider_capacity=2, rider_lat=17.400, rider_lng=78.500, now=now
    )
    assert not r_drop_far.compatible and r_drop_far.reason == "DROPOFF_SEPARATION_EXCEEDED"

    # 7. Maximum two orders even when rider capacity is 4.
    r_cap = evaluate_batch_compatibility(
        existing_orders=[o1, o2], candidate=o2_near, rider_capacity=4, rider_lat=17.400, rider_lng=78.500, now=now
    )
    assert not r_cap.compatible and r_cap.reason == "MAX_BATCH_SIZE_REACHED"

    # 8. Capacity one rider cannot batch.
    r_cap1 = evaluate_batch_compatibility(
        existing_orders=[o1], candidate=o2, rider_capacity=1, rider_lat=17.400, rider_lng=78.500, now=now
    )
    assert not r_cap1.compatible and r_cap1.reason == "CAPACITY_LIMIT_EXCEEDED"

    # 9. Picked-up order age: <= 600s allowed, > 600s rejected, missing timestamp rejected.
    o1_pu_ok = _make_candidate(
        restaurant_id=rest_a,
        status=OrderStatus.PICKED_UP,
        pickup_completed=True,
        picked_up_at=now - timedelta(seconds=600),
    )
    r_pu_ok = evaluate_batch_compatibility(
        existing_orders=[o1_pu_ok], candidate=o2, rider_capacity=2, rider_lat=17.401, rider_lng=78.500, now=now
    )
    assert r_pu_ok.compatible and len(r_pu_ok.stops) == 3

    o1_pu_old = _make_candidate(
        restaurant_id=rest_a,
        status=OrderStatus.PICKED_UP,
        pickup_completed=True,
        picked_up_at=now - timedelta(seconds=601),
    )
    r_pu_old = evaluate_batch_compatibility(
        existing_orders=[o1_pu_old], candidate=o2, rider_capacity=2, rider_lat=17.401, rider_lng=78.500, now=now
    )
    assert not r_pu_old.compatible and r_pu_old.reason == "EXISTING_ORDER_PICKED_UP_TOO_LONG"

    o1_pu_missing = _make_candidate(
        restaurant_id=rest_a, status=OrderStatus.PICKED_UP, pickup_completed=True, picked_up_at=None
    )
    assert evaluate_batch_compatibility(
        existing_orders=[o1_pu_missing], candidate=o2, rider_capacity=2, rider_lat=17.401, rider_lng=78.500, now=now
    ).reason == "MISSING_PICKED_UP_TIMESTAMP"

    # 10. Missing coordinates rejected.
    o_bad = _make_candidate(restaurant_id=rest_a, pickup_lat=None, pickup_lng=None)
    assert evaluate_batch_compatibility(
        existing_orders=[o1], candidate=o_bad, rider_capacity=2, rider_lat=17.400, rider_lng=78.500, now=now
    ).reason == "MISSING_COORDINATES"
    assert evaluate_batch_compatibility(
        existing_orders=[o_bad], candidate=o2, rider_capacity=2, rider_lat=17.400, rider_lng=78.500, now=now
    ).reason == "MISSING_COORDINATES"


def test_batched_eta_and_single_eta_unchanged() -> None:
    """Combined ETA walks ordered stops with 2-minute intermediate dwell and preserves single ETA."""
    eta = EtaService(avg_speed_kmh=25.0, prep_buffer_minutes=5.0, freshness_seconds=60)
    now = 1_700_000_000.0
    o1, o2 = uuid4(), uuid4()
    solo = eta.estimate(
        order_status=OrderStatus.PICKED_UP,
        delivery_lat=17.410,
        delivery_lng=78.500,
        restaurant_lat=17.400,
        restaurant_lng=78.500,
        rider_lat=17.400,
        rider_lng=78.500,
        rider_last_seen_epoch=now,
        now_epoch=now,
    )
    assert solo.is_live_location_used and solo.eta_minutes is not None

    stops = [
        RouteStopPoint(order_id=o1, stop_type=StopType.PICKUP, sequence=1, latitude=17.400, longitude=78.500),
        RouteStopPoint(order_id=o2, stop_type=StopType.PICKUP, sequence=2, latitude=17.400, longitude=78.500),
        RouteStopPoint(order_id=o1, stop_type=StopType.DROPOFF, sequence=3, latitude=17.410, longitude=78.500),
        RouteStopPoint(order_id=o2, stop_type=StopType.DROPOFF, sequence=4, latitude=17.420, longitude=78.500),
    ]
    e1 = eta.estimate_batched(
        order_status=OrderStatus.READY,
        target_order_id=o1,
        pending_stops=stops,
        rider_lat=17.400,
        rider_lng=78.500,
        rider_last_seen_epoch=now,
        now_epoch=now,
        dwell_minutes=2.0,
    )
    e2 = eta.estimate_batched(
        order_status=OrderStatus.READY,
        target_order_id=o2,
        pending_stops=stops,
        rider_lat=17.400,
        rider_lng=78.500,
        rider_last_seen_epoch=now,
        now_epoch=now,
        dwell_minutes=2.0,
    )
    assert e1.stops_ahead == 2 and e2.stops_ahead == 3
    assert e1.eta_minutes is not None and e2.eta_minutes is not None and e2.eta_minutes > e1.eta_minutes

    # Stale GPS always yields None.
    stale = eta.estimate_batched(
        order_status=OrderStatus.READY,
        target_order_id=o1,
        pending_stops=stops,
        rider_lat=17.400,
        rider_lng=78.500,
        rider_last_seen_epoch=now - 61.0,
        now_epoch=now,
        dwell_minutes=2.0,
    )
    assert stale.eta_minutes is None and stale.stops_ahead is None and not stale.is_live_location_used


async def test_route_persistence_constraints_and_rollback(
    db_engine: AsyncEngine,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    db_settings: Settings,
    db_redis_client: Redis | None,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Verify solo/batched routes, DB unique constraints, and atomic rollback on failure."""
    settings = _batch_settings(db_settings)
    client, hub = await _make_batch_app(settings, db_engine, db_session_factory, db_redis_client)
    try:
        cust = await create_test_user(role=UserRole.CUSTOMER, label="rb-c1")
        rest = await create_test_user(
            role=UserRole.RESTAURANT,
            label="rb-r1",
            pickup_latitude=Decimal("17.400000"),
            pickup_longitude=Decimal("78.500000"),
        )
        rider = await create_test_user(role=UserRole.RIDER, label="rb-rd1", capacity=4)
        async with db_session_factory() as s:
            pass
        from app.core.security import create_access_token
        def _h(uid: UUID, role: UserRole) -> dict[str, str]:
            tok, _ = create_access_token(subject=uid, role=role, settings=settings)
            return {"Authorization": f"Bearer {tok}"}

        cust_h, rest_h, rider_h = _h(cust.id, cust.role), _h(rest.id, rest.role), _h(rider.id, rider.role)
        o1 = await _create_paid_ready_order(
            client, customer_headers=cust_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
            delivery_lat="17.410000", delivery_lng="78.500000",
        )
        o2 = await _create_paid_ready_order(
            client, customer_headers=cust_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
            delivery_lat="17.415000", delivery_lng="78.501000",
        )

        # Failed duplicate stop creation leaves zero partial route persisted.
        with pytest.raises(IntegrityError):
            async with db_session_factory() as s:
                await RouteRepository(s).create_route_with_stops(
                    rider_id=rider.id,
                    origin_mode=RouteOriginMode.SINGLE,
                    stops=[
                        PlannedStop(order_id=o1, stop_type=StopType.PICKUP, sequence=1, latitude=17.4, longitude=78.5),
                        PlannedStop(order_id=o1, stop_type=StopType.PICKUP, sequence=2, latitude=17.4, longitude=78.5),
                    ],
                )
                await s.commit()
        async with db_session_factory() as s:
            assert int((await s.execute(select(func.count(DeliveryRoute.id)).where(DeliveryRoute.rider_id == rider.id))).scalar_one()) == 0
            assert int((await s.execute(select(func.count(RouteStop.id)).where(RouteStop.order_id == o1))).scalar_one()) == 0

        # Seed rider location in Redis.
        if db_redis_client is not None:
            loc_repo = RiderLocationRepository(db_redis_client, key_prefix=settings.redis_key_prefix)
            await loc_repo.update_location(
                rider_id=rider.id, lat=17.400, lng=78.500, recorded_at=datetime.now(tz=timezone.utc), is_available=True, capacity=4
            )
        else:
            pytest.skip("REDIS_URL required.")

        # Dispatch & accept order 1 -> creates SINGLE route with 2 stops.
        async with db_session_factory() as s:
            out1 = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=o1)
        assert out1.result == "offer_created" and out1.offer_id is not None

        # Verify exact evaluator shape on GET /api/riders/{id}/offers.
        offers_res = await client.get(f"/api/riders/{rider.id}/offers", headers=rider_h)
        assert offers_res.status_code == 200
        body = offers_res.json()
        assert set(body.keys()) == {"offers"}
        assert len(body["offers"]) == 1 and set(body["offers"][0].keys()) == {"offer_id", "order_id"}

        acc1 = await client.post(f"/api/riders/{rider.id}/offers/{out1.offer_id}/accept", headers=rider_h)
        assert acc1.status_code == 200
        async with db_session_factory() as s:
            routes = list((await s.execute(select(DeliveryRoute).where(DeliveryRoute.rider_id == rider.id))).scalars().all())
            assert len(routes) == 1 and routes[0].origin_mode == RouteOriginMode.SINGLE and routes[0].status == RouteStatus.ACTIVE
            stops = list((await s.execute(select(RouteStop).where(RouteStop.route_id == routes[0].id).order_by(RouteStop.sequence))).scalars().all())
            assert [(st.order_id, st.stop_type, st.sequence, st.status) for st in stops] == [
                (o1, StopType.PICKUP, 1, StopStatus.PENDING),
                (o1, StopType.DROPOFF, 2, StopStatus.PENDING),
            ]

            # DB unique index forbids a second ACTIVE route for the same rider.
            with pytest.raises(IntegrityError):
                s.add(DeliveryRoute(id=uuid4(), rider_id=rider.id, status=RouteStatus.ACTIVE, origin_mode=RouteOriginMode.SINGLE))
                await s.flush()
            await s.rollback()

        # Dispatch & accept order 2 -> promotes route to BATCHED with 4 unique ordered stops.
        async with db_session_factory() as s:
            out2 = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=o2)
        assert out2.result == "offer_created" and out2.offer_id is not None
        acc2 = await client.post(f"/api/riders/{rider.id}/offers/{out2.offer_id}/accept", headers=rider_h)
        assert acc2.status_code == 200

        async with db_session_factory() as s:
            routes = list((await s.execute(select(DeliveryRoute).where(DeliveryRoute.rider_id == rider.id))).scalars().all())
            assert len(routes) == 1 and routes[0].origin_mode == RouteOriginMode.BATCHED
            stops = list((await s.execute(select(RouteStop).where(RouteStop.route_id == routes[0].id).order_by(RouteStop.sequence))).scalars().all())
            assert len(stops) == 4
            assert len({st.sequence for st in stops}) == 4
            assert len({(st.order_id, st.stop_type) for st in stops}) == 4
            seq_map = {(st.order_id, st.stop_type): st.sequence for st in stops}
            assert seq_map[(o1, StopType.PICKUP)] < seq_map[(o1, StopType.DROPOFF)]
            assert seq_map[(o2, StopType.PICKUP)] < seq_map[(o2, StopType.DROPOFF)]

        # Third order must never be offered to the full batched rider even though capacity=4.
        o3 = await _create_paid_ready_order(
            client, customer_headers=cust_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
        )
        async with db_session_factory() as s:
            out3 = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=o3)
        assert out3.result == "retry_scheduled"
    finally:
        await client.aclose()
        if hub is not None:
            await hub.close()


async def test_batch_concurrency_incompatibility_expiry_and_redis_outage(
    db_engine: AsyncEngine,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    db_settings: Settings,
    db_redis_client: Redis | None,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Cover concurrent accepts, concurrent workers, BATCH_INCOMPATIBLE revalidation, expiry, and Redis outage."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL required.")

    settings = _batch_settings(db_settings, surge_enabled=True)
    client, hub = await _make_batch_app(settings, db_engine, db_session_factory, db_redis_client)
    try:
        cust = await create_test_user(role=UserRole.CUSTOMER, label="rb-cc-c")
        rest = await create_test_user(
            role=UserRole.RESTAURANT,
            label="rb-cc-r",
            pickup_latitude=Decimal("17.400000"),
            pickup_longitude=Decimal("78.500000"),
        )
        rider = await create_test_user(role=UserRole.RIDER, label="rb-cc-rd", capacity=2)
        from app.core.security import create_access_token
        def _h(uid: UUID, role: UserRole) -> dict[str, str]:
            tok, _ = create_access_token(subject=uid, role=role, settings=settings)
            return {"Authorization": f"Bearer {tok}"}

        cust_h, rest_h, rider_h = _h(cust.id, cust.role), _h(rest.id, rest.role), _h(rider.id, rider.role)
        loc_repo = RiderLocationRepository(db_redis_client, key_prefix=settings.redis_key_prefix)
        await loc_repo.update_location(
            rider_id=rider.id, lat=17.400, lng=78.500, recorded_at=datetime.now(tz=timezone.utc), is_available=True, capacity=2
        )

        # O1 north, O2 north (compatible), O3 south (incompatible with O1/O2).
        o1 = await _create_paid_ready_order(
            client, customer_headers=cust_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
            delivery_lat="17.410000", delivery_lng="78.500000",
        )
        o2 = await _create_paid_ready_order(
            client, customer_headers=cust_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
            delivery_lat="17.415000", delivery_lng="78.500000",
        )
        o3_opp = await _create_paid_ready_order(
            client, customer_headers=cust_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
            delivery_lat="17.390000", delivery_lng="78.500000",
        )

        # Concurrent dispatch workers trying to dispatch O1 create 1 offer; O1 & O2 offered to same rider.
        async def _dispatch(oid: UUID) -> str:
            async with db_session_factory() as s:
                return (await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=oid)).result

        res_dup = await asyncio.gather(_dispatch(o1), _dispatch(o1), _dispatch(o1))
        assert res_dup.count("offer_created") == 1
        assert (await asyncio.gather(_dispatch(o2), _dispatch(o3_opp))) == ["offer_created", "offer_created"]

        async with db_session_factory() as s:
            offers = {
                row.order_id: row.id
                for row in (await s.execute(select(RiderOffer).where(RiderOffer.order_id.in_((o1, o2, o3_opp))))).scalars().all()
            }

        # Concurrent acceptance on O1 & O2 batches cleanly (1 BATCHED route, 2 accepted, zero dupes).
        acc_results = await asyncio.gather(
            client.post(f"/api/riders/{rider.id}/offers/{offers[o1]}/accept", headers=rider_h),
            client.post(f"/api/riders/{rider.id}/offers/{offers[o2]}/accept", headers=rider_h),
        )
        assert sorted(r.status_code for r in acc_results) == [200, 200]

        # Duplicate accept on already-accepted offer rejected.
        dup_acc = await client.post(f"/api/riders/{rider.id}/offers/{offers[o1]}/accept", headers=rider_h)
        assert dup_acc.status_code == 409

        # O3 (south) rejected because rider is already at batch capacity (2).
        cap_acc = await client.post(f"/api/riders/{rider.id}/offers/{offers[o3_opp]}/accept", headers=rider_h)
        assert cap_acc.status_code == 409 and cap_acc.json()["error"]["code"] == "RIDER_AT_CAPACITY"

        # Now deliver O1 & O2 so rider is free; create incompatible pair accepted via stale pending offer -> 409 BATCH_INCOMPATIBLE.
        for oid in (o1, o2):
            assert (await client.post(f"/api/orders/{oid}/status", json={"status": "PICKED_UP"}, headers=rider_h)).status_code == 200
            assert (await client.post(f"/api/orders/{oid}/status", json={"status": "DELIVERED"}, headers=rider_h)).status_code == 200

        o_north = await _create_paid_ready_order(
            client, customer_headers=cust_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
            delivery_lat="17.410000", delivery_lng="78.500000",
        )
        o_south = await _create_paid_ready_order(
            client, customer_headers=cust_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
            delivery_lat="17.390000", delivery_lng="78.500000",
        )
        await _dispatch(o_north)
        await _dispatch(o_south)
        async with db_session_factory() as s:
            off_north = (await s.execute(select(RiderOffer).where(RiderOffer.order_id == o_north))).scalar_one()
            off_south = (await s.execute(select(RiderOffer).where(RiderOffer.order_id == o_south))).scalar_one()

        assert (await client.post(f"/api/riders/{rider.id}/offers/{off_north.id}/accept", headers=rider_h)).status_code == 200
        incomp_res = await client.post(f"/api/riders/{rider.id}/offers/{off_south.id}/accept", headers=rider_h)
        assert incomp_res.status_code == 409 and incomp_res.json()["error"]["code"] == "BATCH_INCOMPATIBLE"

        async with db_session_factory() as s:
            refreshed_off = await s.get(RiderOffer, off_south.id)
            refreshed_job = (await s.execute(select(DispatchJob).where(DispatchJob.order_id == o_south))).scalar_one()
            assert refreshed_off is not None and refreshed_off.status == OfferStatus.CANCELLED
            assert refreshed_job.status.value == "PENDING"

        # Late offer acceptance after expiry returns 409 OFFER_EXPIRED without corrupting north route.
        o_exp = await _create_paid_ready_order(
            client, customer_headers=cust_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
            delivery_lat="17.412000", delivery_lng="78.500000",
        )
        await _dispatch(o_exp)
        async with db_session_factory() as s:
            off_exp = (await s.execute(select(RiderOffer).where(RiderOffer.order_id == o_exp))).scalar_one()
            await s.execute(
                update(RiderOffer)
                .where(RiderOffer.id == off_exp.id)
                .values(expires_at=datetime.now(tz=timezone.utc) - timedelta(seconds=5))
            )
            await s.commit()
        late = await client.post(f"/api/riders/{rider.id}/offers/{off_exp.id}/accept", headers=rider_h)
        assert late.status_code == 409 and late.json()["error"]["code"] == "OFFER_EXPIRED"

        # Redis outage during accept_offer still persists route cleanly in PostgreSQL.
        class _DownRedisLoc(RiderLocationRepository):
            async def get_location_snapshot(self, rider_id: UUID):
                raise RedisConnectionError("redis down")

        o_down = await _create_paid_ready_order(
            client, customer_headers=cust_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
            delivery_lat="17.412000", delivery_lng="78.500000",
        )
        await _dispatch(o_down)
        async with db_session_factory() as s:
            off_down = (await s.execute(select(RiderOffer).where(RiderOffer.order_id == o_down))).scalar_one()
        async with db_session_factory() as s:
            svc_down = _build_dispatch_service(s, redis_client=db_redis_client, settings=settings)
            svc_down._locations = _DownRedisLoc(db_redis_client, key_prefix=settings.redis_key_prefix)
            accepted = await svc_down.accept_offer(rider_id=rider.id, offer_id=off_down.id, actor=rider)
        assert accepted.order_id == o_down
        async with db_session_factory() as s:
            active_rt = (
                await s.execute(
                    select(DeliveryRoute).where(DeliveryRoute.rider_id == rider.id, DeliveryRoute.status == RouteStatus.ACTIVE)
                )
            ).scalar_one()
            assert active_rt.origin_mode == RouteOriginMode.BATCHED
            st_cnt = int((await s.execute(select(func.count(RouteStop.id)).where(RouteStop.route_id == active_rt.id))).scalar_one())
            assert st_cnt == 4
        # Deliver o_north while o_down remains active -> route stays ACTIVE with origin_mode=BATCHED.
        assert (await client.post(f"/api/orders/{o_north}/status", json={"status": "PICKED_UP"}, headers=rider_h)).status_code == 200
        assert (await client.post(f"/api/orders/{o_north}/status", json={"status": "DELIVERED"}, headers=rider_h)).status_code == 200
        async with db_session_factory() as s:
            active_rt = await s.get(DeliveryRoute, active_rt.id)
            assert active_rt is not None and active_rt.status == RouteStatus.ACTIVE and active_rt.origin_mode == RouteOriginMode.BATCHED
        # Cancel o_down after o_north was delivered -> route closes as COMPLETED.
        assert (await client.post(f"/api/orders/{o_down}/status", json={"status": "CANCELLED"}, headers=rest_h)).status_code == 200
        async with db_session_factory() as s:
            active_rt = await s.get(DeliveryRoute, active_rt.id)
            assert active_rt is not None and active_rt.status == RouteStatus.COMPLETED and active_rt.completed_at is not None

        # Capacity-1 rider stays strictly single-order even with compatible second order.
        rider_cap1 = await create_test_user(role=UserRole.RIDER, label="rb-cap1", capacity=1)
        r1_h = _h(rider_cap1.id, rider_cap1.role)
        await loc_repo.update_location(
            rider_id=rider_cap1.id, lat=17.400, lng=78.500, recorded_at=datetime.now(tz=timezone.utc), is_available=True, capacity=1
        )
        # Take original rider offline so dispatch evaluates only rider_cap1.
        await loc_repo.remove_rider_locations([rider.id])
        c1_a = await _create_paid_ready_order(
            client, customer_headers=cust_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
        )
        c1_b = await _create_paid_ready_order(
            client, customer_headers=cust_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
        )
        async with db_session_factory() as s:
            out_a = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=c1_a)
        assert out_a.rider_id == rider_cap1.id and out_a.offer_id is not None
        assert (await client.post(f"/api/riders/{rider_cap1.id}/offers/{out_a.offer_id}/accept", headers=r1_h)).status_code == 200
        async with db_session_factory() as s:
            out_b = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=c1_b)
        assert out_b.result == "retry_scheduled"
    finally:
        await client.aclose()
        if hub is not None:
            await hub.close()


async def test_route_lifecycle_partial_cancel_tracking_privacy_and_rate_limit(
    db_engine: AsyncEngine,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    db_settings: Settings,
    db_redis_client: Redis | None,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Verify stop completion, partial/full cancel, sibling ETA recalculation, SSE privacy, and rate limiting."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL required.")

    settings = _batch_settings(db_settings, surge_enabled=False, rate_limit_enabled=True)
    settings = settings.model_copy(
        update={"rate_limit_orders_create_rpm": 1, "rate_limit_orders_create_burst": 2}
    )
    client, hub = await _make_batch_app(settings, db_engine, db_session_factory, db_redis_client)
    try:
        cust_a = await create_test_user(role=UserRole.CUSTOMER, label="rb-p-ca")
        cust_b = await create_test_user(role=UserRole.CUSTOMER, label="rb-p-cb")
        admin = await create_test_user(role=UserRole.ADMIN, label="rb-p-adm")
        rest = await create_test_user(
            role=UserRole.RESTAURANT,
            label="rb-p-r",
            pickup_latitude=Decimal("17.400000"),
            pickup_longitude=Decimal("78.500000"),
        )
        rider = await create_test_user(role=UserRole.RIDER, label="rb-p-rd", capacity=2)
        from app.core.security import create_access_token
        def _h(uid: UUID, role: UserRole) -> dict[str, str]:
            tok, _ = create_access_token(subject=uid, role=role, settings=settings)
            return {"Authorization": f"Bearer {tok}"}

        ca_h, cb_h, adm_h = _h(cust_a.id, cust_a.role), _h(cust_b.id, cust_b.role), _h(admin.id, admin.role)
        rest_h, rider_h = _h(rest.id, rest.role), _h(rider.id, rider.role)

        loc_repo = RiderLocationRepository(db_redis_client, key_prefix=settings.redis_key_prefix)
        await loc_repo.update_location(
            rider_id=rider.id, lat=17.400, lng=78.500, recorded_at=datetime.now(tz=timezone.utc), is_available=True, capacity=2
        )

        oa = await _create_paid_ready_order(
            client, customer_headers=ca_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
            delivery_lat="17.410000", delivery_lng="78.500000", delivery_address="SECRET_ADDR_A", total="275.50",
        )
        ob = await _create_paid_ready_order(
            client, customer_headers=cb_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
            delivery_lat="17.415000", delivery_lng="78.501000", delivery_address="SECRET_ADDR_B", total="420.00",
        )

        # Verify distributed rate limiting remains functional under batching.
        rl_3rd = await client.post(
            "/api/orders",
            json={
                "restaurant_id": str(rest.id),
                "total": "100.00",
                "currency": "INR",
                "delivery_address": "Burst 3",
                "delivery_latitude": "17.410000",
                "delivery_longitude": "78.500000",
            },
            headers={**ca_h, "Idempotency-Key": f"rb-rl-{uuid4().hex}"},
        )
        # Note: ca_h already created 1 order (oa), burst=2 allows 2nd, 3rd returns 429.
        rl_2nd = rl_3rd
        assert rl_2nd.status_code == 201
        rl_blocked = await client.post(
            "/api/orders",
            json={
                "restaurant_id": str(rest.id),
                "total": "100.00",
                "currency": "INR",
                "delivery_address": "Burst 4",
                "delivery_latitude": "17.410000",
                "delivery_longitude": "78.500000",
            },
            headers={**ca_h, "Idempotency-Key": f"rb-rl-{uuid4().hex}"},
        )
        assert rl_blocked.status_code == 429 and rl_blocked.json()["error"]["code"] == "RATE_LIMITED"

        # Batch oa and ob onto rider.
        for oid in (oa, ob):
            async with db_session_factory() as s:
                out = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=oid)
            assert out.result == "offer_created" and out.offer_id is not None
            assert (await client.post(f"/api/riders/{rider.id}/offers/{out.offer_id}/accept", headers=rider_h)).status_code == 200

        # Tracking privacy: stream events for oa must NEVER contain ob ID, address, coords, or route ID.
        track_repo = TrackingEventRepository(db_redis_client, key_prefix=settings.redis_key_prefix)
        async with db_session_factory() as s:
            rt = (await s.execute(select(DeliveryRoute).where(DeliveryRoute.rider_id == rider.id, DeliveryRoute.status == RouteStatus.ACTIVE))).scalar_one()
        events_a, _ = await track_repo.read_events_after(order_id=oa, last_event_id="0-0", limit=20)
        assert events_a
        rider_events = 0
        for ev in events_a:
            assert str(ob) not in ev.payload_json
            assert "SECRET_ADDR_B" not in ev.payload_json
            assert "17.415" not in ev.payload_json
            assert "78.501" not in ev.payload_json
            assert str(rt.id) not in ev.payload_json
            parsed = json.loads(ev.payload_json)
            assert parsed["order_id"] == str(oa)
            assert "stops_ahead" in parsed
            if ev.event_name in {
                TrackingEventName.RIDER_ASSIGNED.value,
                TrackingEventName.RIDER_LOCATION_UPDATED.value,
            }:
                rider_events += 1
                assert parsed["eta_basis"] == "haversine_straight_line"
                assert parsed["eta_minutes"] is not None
        assert rider_events >= 2

        # Customer B cannot track Customer A's order (returns 404).
        assert (await client.get(f"/api/orders/{oa}/track", headers=cb_h)).status_code == 404

        # Pickup oa -> PICKUP stop COMPLETED.
        assert (await client.post(f"/api/orders/{oa}/status", json={"status": "PICKED_UP"}, headers=rider_h)).status_code == 200
        async with db_session_factory() as s:
            pu_a = (await s.execute(select(RouteStop).where(RouteStop.order_id == oa, RouteStop.stop_type == StopType.PICKUP))).scalar_one()
            assert pu_a.status == StopStatus.COMPLETED and pu_a.completed_at is not None

        # Partial cancel ob -> ob stops CANCELLED, oa preserved, route demoted to SINGLE, oa ETA recalculated.
        assert (await client.post(f"/api/orders/{ob}/status", json={"status": "CANCELLED", "reason": "test"}, headers=rest_h)).status_code == 200
        async with db_session_factory() as s:
            rt_after = await s.get(DeliveryRoute, rt.id)
            assert rt_after is not None and rt_after.status == RouteStatus.ACTIVE and rt_after.origin_mode == RouteOriginMode.SINGLE
            ob_stops = list((await s.execute(select(RouteStop).where(RouteStop.order_id == ob))).scalars().all())
            assert all(st.status == StopStatus.CANCELLED and st.completed_at is not None for st in ob_stops)
            oa_row = await s.get(Order, oa)
            assert oa_row is not None and oa_row.total == Decimal("275.50")

        events_a_after, _ = await track_repo.read_events_after(order_id=oa, last_event_id="0-0", limit=50)
        latest_a = json.loads(events_a_after[-1].payload_json)
        assert latest_a["stops_ahead"] == 0 and latest_a["eta_basis"] == "haversine_straight_line"

        # Deliver oa -> closes route COMPLETED.
        assert (await client.post(f"/api/orders/{oa}/status", json={"status": "DELIVERED"}, headers=rider_h)).status_code == 200
        async with db_session_factory() as s:
            rt_done = await s.get(DeliveryRoute, rt.id)
            assert rt_done is not None and rt_done.status == RouteStatus.COMPLETED and rt_done.completed_at is not None

        # Full cancellation of a solo route sets route.status = CANCELLED.
        oc = await _create_paid_ready_order(
            client, customer_headers=cb_h, restaurant_headers=rest_h,
            restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
        )
        async with db_session_factory() as s:
            out_c = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=oc)
        assert out_c.offer_id is not None
        assert (await client.post(f"/api/riders/{rider.id}/offers/{out_c.offer_id}/accept", headers=rider_h)).status_code == 200
        assert (await client.post(f"/api/orders/{oc}/status", json={"status": "CANCELLED"}, headers=adm_h)).status_code == 200
        async with db_session_factory() as s:
            rt_c_id = (await s.execute(select(RouteStop.route_id).where(RouteStop.order_id == oc).limit(1))).scalar_one()
            rt_c = await s.get(DeliveryRoute, rt_c_id)
            assert rt_c is not None and rt_c.status == RouteStatus.CANCELLED and rt_c.completed_at is not None
    finally:
        await client.aclose()
        if hub is not None:
            await hub.close()


async def test_concurrent_pickup_and_batch_accept_no_deadlock_and_two_order_route_cap(
    db_engine: AsyncEngine,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    db_settings: Settings,
    db_redis_client: Redis | None,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Race `PICKED_UP` on order 1 against `accept_offer` batching order 2 across 5 rounds with zero deadlocks."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL required.")

    settings = _batch_settings(db_settings, surge_enabled=False, rate_limit_enabled=False)
    client, hub = await _make_batch_app(settings, db_engine, db_session_factory, db_redis_client)
    try:
        cust = await create_test_user(role=UserRole.CUSTOMER, label="rb-dl-c")
        rest = await create_test_user(
            role=UserRole.RESTAURANT,
            label="rb-dl-r",
            pickup_latitude=Decimal("17.400000"),
            pickup_longitude=Decimal("78.500000"),
        )
        rider = await create_test_user(role=UserRole.RIDER, label="rb-dl-rd", capacity=2)
        from app.core.security import create_access_token
        def _h(uid: UUID, role: UserRole) -> dict[str, str]:
            tok, _ = create_access_token(subject=uid, role=role, settings=settings)
            return {"Authorization": f"Bearer {tok}"}

        ch, rh, rdh = _h(cust.id, cust.role), _h(rest.id, rest.role), _h(rider.id, rider.role)
        loc_repo = RiderLocationRepository(db_redis_client, key_prefix=settings.redis_key_prefix)
        await loc_repo.update_location(
            rider_id=rider.id, lat=17.400, lng=78.500, recorded_at=datetime.now(tz=timezone.utc), is_available=True, capacity=2
        )

        for _round in range(5):
            o1 = await _create_paid_ready_order(
                client, customer_headers=ch, restaurant_headers=rh,
                restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
                delivery_lat="17.410000", delivery_lng="78.500000",
            )
            o2 = await _create_paid_ready_order(
                client, customer_headers=ch, restaurant_headers=rh,
                restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
                delivery_lat="17.411000", delivery_lng="78.500000",
            )
            async with db_session_factory() as s:
                out1 = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=o1)
            assert out1.offer_id is not None
            assert (await client.post(f"/api/riders/{rider.id}/offers/{out1.offer_id}/accept", headers=rdh)).status_code == 200
            async with db_session_factory() as s:
                out2 = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=o2)
            assert out2.offer_id is not None

            # Race PICKED_UP on o1 against accept_offer batching o2 onto the same active route.
            r_pu, r_acc = await asyncio.gather(
                client.post(f"/api/orders/{o1}/status", json={"status": "PICKED_UP"}, headers=rdh),
                client.post(f"/api/riders/{rider.id}/offers/{out2.offer_id}/accept", headers=rdh),
            )
            assert r_pu.status_code == 200 and r_acc.status_code == 200

            # Deliver o1 while o2 stays active; o3 must NOT be appended to the same 2-order route.
            assert (await client.post(f"/api/orders/{o1}/status", json={"status": "DELIVERED"}, headers=rdh)).status_code == 200
            if _round == 0:
                o3 = await _create_paid_ready_order(
                    client, customer_headers=ch, restaurant_headers=rh,
                    restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
                    delivery_lat="17.412000", delivery_lng="78.500000",
                )
                async with db_session_factory() as s:
                    out3 = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=o3)
                assert out3.result == "retry_scheduled"

            assert (await client.post(f"/api/orders/{o2}/status", json={"status": "PICKED_UP"}, headers=rdh)).status_code == 200
            assert (await client.post(f"/api/orders/{o2}/status", json={"status": "DELIVERED"}, headers=rdh)).status_code == 200

            if _round == 0:
                async with db_session_factory() as s:
                    max_distinct = int(
                        (
                            await s.execute(
                                select(func.count(func.distinct(RouteStop.order_id)))
                                .join(DeliveryRoute, DeliveryRoute.id == RouteStop.route_id)
                                .where(DeliveryRoute.rider_id == rider.id)
                                .group_by(RouteStop.route_id)
                                .order_by(func.count(func.distinct(RouteStop.order_id)).desc())
                                .limit(1)
                            )
                        ).scalar_one()
                    )
                    assert max_distinct == 2
                    # Now o3 can be dispatched onto a brand-new route.
                    out3_after = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=o3)
                assert out3_after.offer_id is not None
                assert (await client.post(f"/api/riders/{rider.id}/offers/{out3_after.offer_id}/accept", headers=rdh)).status_code == 200
                assert (await client.post(f"/api/orders/{o3}/status", json={"status": "PICKED_UP"}, headers=rdh)).status_code == 200
                assert (await client.post(f"/api/orders/{o3}/status", json={"status": "DELIVERED"}, headers=rdh)).status_code == 200
    finally:
        await client.aclose()
        if hub is not None:
            await hub.close()


async def test_partial_cancel_releases_batch_capacity_and_preserves_history(
    db_engine: AsyncEngine,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    db_settings: Settings,
    db_redis_client: Redis | None,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Cancelled orders (pre- or post-pickup) release batch capacity while preserving historical stops."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL required.")

    settings = _batch_settings(db_settings, surge_enabled=False, rate_limit_enabled=False)
    client, hub = await _make_batch_app(settings, db_engine, db_session_factory, db_redis_client)
    try:
        cust = await create_test_user(role=UserRole.CUSTOMER, label="rb-pc-c")
        admin = await create_test_user(role=UserRole.ADMIN, label="rb-pc-adm")
        rest = await create_test_user(
            role=UserRole.RESTAURANT,
            label="rb-pc-r",
            pickup_latitude=Decimal("17.400000"),
            pickup_longitude=Decimal("78.500000"),
        )
        rider = await create_test_user(role=UserRole.RIDER, label="rb-pc-rd", capacity=2)
        from app.core.security import create_access_token
        def _h(uid: UUID, role: UserRole) -> dict[str, str]:
            tok, _ = create_access_token(subject=uid, role=role, settings=settings)
            return {"Authorization": f"Bearer {tok}"}

        ch, rh, rdh, admh = (
            _h(cust.id, cust.role),
            _h(rest.id, rest.role),
            _h(rider.id, rider.role),
            _h(admin.id, admin.role),
        )
        loc_repo = RiderLocationRepository(db_redis_client, key_prefix=settings.redis_key_prefix)
        await loc_repo.update_location(
            rider_id=rider.id, lat=17.400, lng=78.500, recorded_at=datetime.now(tz=timezone.utc), is_available=True, capacity=2
        )

        async def _assign(oid: UUID) -> None:
            async with db_session_factory() as s:
                out = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=oid)
            assert out.result == "offer_created" and out.offer_id is not None
            assert (await client.post(f"/api/riders/{rider.id}/offers/{out.offer_id}/accept", headers=rdh)).status_code == 200

        o1 = await _create_paid_ready_order(client, customer_headers=ch, restaurant_headers=rh, restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix, delivery_lat="17.410000", delivery_lng="78.500000")
        o2 = await _create_paid_ready_order(client, customer_headers=ch, restaurant_headers=rh, restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix, delivery_lat="17.411000", delivery_lng="78.500000")
        await _assign(o1)
        await _assign(o2)

        # Cancel o2 before pickup -> demotes route to SINGLE while preserving o2 stops.
        assert (await client.post(f"/api/orders/{o2}/status", json={"status": "CANCELLED"}, headers=rh)).status_code == 200
        async with db_session_factory() as s:
            rt = (await s.execute(select(DeliveryRoute).where(DeliveryRoute.rider_id == rider.id, DeliveryRoute.status == RouteStatus.ACTIVE))).scalar_one()
            assert rt.origin_mode == RouteOriginMode.SINGLE

        # o3 must now batch cleanly onto o1's route.
        o3 = await _create_paid_ready_order(client, customer_headers=ch, restaurant_headers=rh, restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix, delivery_lat="17.412000", delivery_lng="78.500000")
        await _assign(o3)

        # Pick up o3 then admin-cancel o3 -> post-pickup cancelled order also releases capacity.
        assert (await client.post(f"/api/orders/{o3}/status", json={"status": "PICKED_UP"}, headers=rdh)).status_code == 200
        assert (await client.post(f"/api/orders/{o3}/status", json={"status": "CANCELLED"}, headers=admh)).status_code == 200

        # o4 must batch cleanly onto o1 while o2 and o3 historical stops stay intact.
        o4 = await _create_paid_ready_order(client, customer_headers=ch, restaurant_headers=rh, restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix, delivery_lat="17.413000", delivery_lng="78.500000")
        await _assign(o4)

        # A 3rd active order (o5) must still be refused because o1 + o4 = 2 active orders.
        o5 = await _create_paid_ready_order(client, customer_headers=ch, restaurant_headers=rh, restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix, delivery_lat="17.414000", delivery_lng="78.500000")
        async with db_session_factory() as s:
            out5 = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=o5)
        assert out5.result == "retry_scheduled"

        async with db_session_factory() as s:
            rt_now = await s.get(DeliveryRoute, rt.id)
            assert rt_now is not None and rt_now.status == RouteStatus.ACTIVE and rt_now.origin_mode == RouteOriginMode.BATCHED
            stops = list((await s.execute(select(RouteStop).where(RouteStop.route_id == rt.id).order_by(RouteStop.sequence))).scalars().all())
            assert len(stops) == 8
            assert len({st.sequence for st in stops}) == 8
            o2_statuses = {st.status for st in stops if st.order_id == o2}
            o3_statuses = {st.stop_type: st.status for st in stops if st.order_id == o3}
            assert o2_statuses == {StopStatus.CANCELLED}
            assert o3_statuses == {StopType.PICKUP: StopStatus.COMPLETED, StopType.DROPOFF: StopStatus.CANCELLED}
            pending_orders = {st.order_id for st in stops if st.status == StopStatus.PENDING}
            assert pending_orders == {o1, o4}
    finally:
        await client.aclose()
        if hub is not None:
            await hub.close()


async def test_reassignment_after_expired_rejected_unavailable_and_cancelled_route(
    db_engine: AsyncEngine,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    db_settings: Settings,
    db_redis_client: Redis | None,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Verify safe redispatch and partial unique index invariants across reassignment scenarios."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL required.")

    settings = _batch_settings(db_settings, surge_enabled=False, rate_limit_enabled=False)
    client, hub = await _make_batch_app(settings, db_engine, db_session_factory, db_redis_client)
    try:
        cust = await create_test_user(role=UserRole.CUSTOMER, label="rb-ra-c")
        rest = await create_test_user(
            role=UserRole.RESTAURANT,
            label="rb-ra-r",
            pickup_latitude=Decimal("17.400000"),
            pickup_longitude=Decimal("78.500000"),
        )
        rider1 = await create_test_user(role=UserRole.RIDER, label="rb-ra-r1", capacity=2)
        rider2 = await create_test_user(role=UserRole.RIDER, label="rb-ra-r2", capacity=2)
        from app.core.security import create_access_token
        def _h(uid: UUID, role: UserRole) -> dict[str, str]:
            tok, _ = create_access_token(subject=uid, role=role, settings=settings)
            return {"Authorization": f"Bearer {tok}"}

        ch, rh, r1h, r2h = (
            _h(cust.id, cust.role),
            _h(rest.id, rest.role),
            _h(rider1.id, rider1.role),
            _h(rider2.id, rider2.role),
        )
        loc_repo = RiderLocationRepository(db_redis_client, key_prefix=settings.redis_key_prefix)
        now = datetime.now(tz=timezone.utc)
        await loc_repo.update_location(rider_id=rider1.id, lat=17.4001, lng=78.5001, recorded_at=now, is_available=True, capacity=2)
        await loc_repo.update_location(rider_id=rider2.id, lat=17.4020, lng=78.5020, recorded_at=now, is_available=True, capacity=2)

        # 1. Expired offer -> redispatch to rider2 succeeds.
        o_exp = await _create_paid_ready_order(client, customer_headers=ch, restaurant_headers=rh, restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix)
        async with db_session_factory() as s:
            out_exp = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=o_exp)
        assert out_exp.rider_id == rider1.id and out_exp.offer_id is not None
        async with db_session_factory() as s:
            await s.execute(update(RiderOffer).where(RiderOffer.id == out_exp.offer_id).values(expires_at=datetime.now(tz=timezone.utc) - timedelta(seconds=5)))
            await s.commit()
        async with db_session_factory() as s:
            out_exp2 = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=o_exp)
        assert out_exp2.rider_id == rider2.id and out_exp2.offer_id is not None
        assert (await client.post(f"/api/riders/{rider2.id}/offers/{out_exp2.offer_id}/accept", headers=r2h)).status_code == 200

        # 2. Rejected/cancelled offer -> redispatch to rider2 succeeds.
        o_rej = await _create_paid_ready_order(client, customer_headers=ch, restaurant_headers=rh, restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix)
        async with db_session_factory() as s:
            out_rej = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=o_rej)
        assert out_rej.rider_id == rider1.id and out_rej.offer_id is not None
        async with db_session_factory() as s:
            await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).reject_offer(rider_id=rider1.id, offer_id=out_rej.offer_id)
        async with db_session_factory() as s:
            out_rej2 = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=o_rej)
        assert out_rej2.rider_id == rider2.id and out_rej2.offer_id is not None
        assert (await client.post(f"/api/riders/{rider2.id}/offers/{out_rej2.offer_id}/accept", headers=r2h)).status_code == 200

        # Finish rider2's two orders so rider2 is free again.
        for oid in (o_exp, o_rej):
            assert (await client.post(f"/api/orders/{oid}/status", json={"status": "PICKED_UP"}, headers=r2h)).status_code == 200
            assert (await client.post(f"/api/orders/{oid}/status", json={"status": "DELIVERED"}, headers=r2h)).status_code == 200

        # 3. Rider becoming unavailable -> dispatch skips rider1 and assigns rider2.
        from app.models.rider_profile import RiderProfile
        async with db_session_factory() as s:
            await s.execute(update(RiderProfile).where(RiderProfile.user_id == rider1.id).values(is_available=False))
            await s.commit()
        o_unav = await _create_paid_ready_order(client, customer_headers=ch, restaurant_headers=rh, restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix)
        async with db_session_factory() as s:
            out_unav = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=o_unav)
        assert out_unav.rider_id == rider2.id and out_unav.offer_id is not None
        assert (await client.post(f"/api/riders/{rider2.id}/offers/{out_unav.offer_id}/accept", headers=r2h)).status_code == 200

        # 4. Cancelled route preserving historical CANCELLED stops allows reassignment to a new route on rider1.
        async with db_session_factory() as s:
            await s.execute(update(RiderProfile).where(RiderProfile.user_id == rider1.id).values(is_available=True))
            route_bundle = await RouteRepository(s).get_active_route_for_order_for_update(o_unav)
            assert route_bundle is not None
            old_route, old_stops = route_bundle
            old_route_id = old_route.id
            now_cancel = datetime.now(tz=timezone.utc)
            await RouteRepository(s).cancel_order_stops(route=old_route, stops=old_stops, order_id=o_unav, now=now_cancel)
            # An unassign/re-route flow must also cancel the prior ACCEPTED offer to satisfy uq_rider_offers_one_accepted_per_order.
            await s.execute(
                update(RiderOffer)
                .where(RiderOffer.order_id == o_unav, RiderOffer.status == OfferStatus.ACCEPTED)
                .values(status=OfferStatus.CANCELLED, responded_at=now_cancel)
            )
            await s.execute(update(Order).where(Order.id == o_unav).values(assigned_rider_id=None, assigned_at=None))
            await s.execute(update(DispatchJob).where(DispatchJob.order_id == o_unav).values(status=DispatchJobStatus.PENDING, published_at=None))
            await s.commit()

        async with db_session_factory() as s:
            out_re = await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=o_unav)
        assert out_re.rider_id == rider1.id and out_re.offer_id is not None
        assert (await client.post(f"/api/riders/{rider1.id}/offers/{out_re.offer_id}/accept", headers=r1h)).status_code == 200

        async with db_session_factory() as s:
            old_route_after = await s.get(DeliveryRoute, old_route_id)
            assert old_route_after is not None and old_route_after.status == RouteStatus.CANCELLED
            all_stops = list((await s.execute(select(RouteStop).where(RouteStop.order_id == o_unav))).scalars().all())
            old_cancelled = [st for st in all_stops if st.route_id == old_route_id]
            new_pending = [st for st in all_stops if st.route_id != old_route_id]
            assert len(old_cancelled) == 2 and all(st.status == StopStatus.CANCELLED for st in old_cancelled)
            assert len(new_pending) == 2 and all(st.status == StopStatus.PENDING for st in new_pending)
            # Duplicate active (PENDING/COMPLETED) stop for the same (order_id, stop_type) is still rejected by PostgreSQL.
            with pytest.raises(IntegrityError):
                s.add(
                    RouteStop(
                        id=uuid4(),
                        route_id=new_pending[0].route_id,
                        order_id=o_unav,
                        stop_type=StopType.PICKUP,
                        sequence=99,
                        status=StopStatus.PENDING,
                        latitude=Decimal("17.400000"),
                        longitude=Decimal("78.500000"),
                    )
                )
                await s.flush()
            await s.rollback()
    finally:
        await client.aclose()
        if hub is not None:
            await hub.close()


async def test_dispatch_worker_scoped_order_ids_isolates_foreign_jobs(
    db_engine: AsyncEngine,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    db_settings: Settings,
    db_redis_client: Redis | None,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Test-only `scoped_order_ids` ensures a workload worker never relays, sweeps, or processes foreign jobs."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL required.")

    settings = _batch_settings(db_settings, surge_enabled=False, rate_limit_enabled=False)
    client, hub = await _make_batch_app(settings, db_engine, db_session_factory, db_redis_client)
    try:
        cust = await create_test_user(role=UserRole.CUSTOMER, label="rb-sc-c")
        rest = await create_test_user(
            role=UserRole.RESTAURANT,
            label="rb-sc-r",
            pickup_latitude=Decimal("17.400000"),
            pickup_longitude=Decimal("78.500000"),
        )
        rider = await create_test_user(role=UserRole.RIDER, label="rb-sc-rd", capacity=2)
        from app.core.security import create_access_token
        def _h(uid: UUID, role: UserRole) -> dict[str, str]:
            tok, _ = create_access_token(subject=uid, role=role, settings=settings)
            return {"Authorization": f"Bearer {tok}"}

        ch, rh = _h(cust.id, cust.role), _h(rest.id, rest.role)
        loc_repo = RiderLocationRepository(db_redis_client, key_prefix=settings.redis_key_prefix)
        await loc_repo.update_location(
            rider_id=rider.id, lat=17.400, lng=78.500, recorded_at=datetime.now(tz=timezone.utc), is_available=True, capacity=2
        )

        owned_order = await _create_paid_ready_order(client, customer_headers=ch, restaurant_headers=rh, restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix)
        foreign_order = await _create_paid_ready_order(client, customer_headers=ch, restaurant_headers=rh, restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix)
        foreign_exp_order = await _create_paid_ready_order(client, customer_headers=ch, restaurant_headers=rh, restaurant_id=rest.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix)

        async with db_session_factory() as s:
            await s.execute(update(DispatchJob).where(DispatchJob.order_id.in_((owned_order, foreign_order))).values(published_at=None))
            await s.commit()
            await _build_dispatch_service(s, redis_client=db_redis_client, settings=settings).process_dispatch_job(order_id=foreign_exp_order)
        async with db_session_factory() as s:
            await s.execute(update(RiderOffer).where(RiderOffer.order_id == foreign_exp_order).values(expires_at=datetime.now(tz=timezone.utc) - timedelta(seconds=10)))
            await s.commit()

        # Clear Redis stream so only scoped worker relay can enqueue jobs.
        queue = DispatchQueue(db_redis_client, key_prefix=settings.redis_key_prefix)
        await db_redis_client.delete(queue.stream_key)

        # Empty scope touches nothing.
        empty_worker = DispatchWorker(
            session_factory=db_session_factory,
            redis_client=db_redis_client,
            settings=settings,
            consumer_name="empty-sc",
            scoped_order_ids=frozenset(),
        )
        assert await empty_worker.run_once(block_ms=100) == {"expired": 0, "relayed": 0, "reclaimed": 0, "processed": 0}

        # Push a foreign message onto the stream manually and verify scoped worker ignores it.
        await queue.ensure_group()
        await queue.publish(dispatch_job_id=uuid4(), order_id=foreign_order)

        scoped_worker = DispatchWorker(
            session_factory=db_session_factory,
            redis_client=db_redis_client,
            settings=settings,
            consumer_name="owned-sc",
            scoped_order_ids=frozenset({owned_order}),
        )
        stats = await scoped_worker.run_once(block_ms=100)
        assert stats["expired"] == 0 and stats["relayed"] == 1 and stats["processed"] == 1

        async with db_session_factory() as s:
            owned_offers = list((await s.execute(select(RiderOffer).where(RiderOffer.order_id == owned_order))).scalars().all())
            foreign_offers = list((await s.execute(select(RiderOffer).where(RiderOffer.order_id == foreign_order))).scalars().all())
            foreign_job = (await s.execute(select(DispatchJob).where(DispatchJob.order_id == foreign_order))).scalar_one()
            foreign_exp_offer = (await s.execute(select(RiderOffer).where(RiderOffer.order_id == foreign_exp_order))).scalar_one()
            assert len(owned_offers) == 1
            assert len(foreign_offers) == 0
            assert foreign_job.published_at is None
            assert foreign_exp_offer.status == OfferStatus.PENDING
    finally:
        await client.aclose()
        if hub is not None:
            await hub.close()
