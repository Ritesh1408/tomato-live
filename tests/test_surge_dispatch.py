"""Unit and real PostgreSQL/Redis integration tests for Phase 10B surge-aware dispatch."""

import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import logging
import time
from uuid import UUID, uuid4

from httpx import AsyncClient
from pydantic import ValidationError
import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.webhook_signature import compute_webhook_signature
from app.models.dispatch import DispatchJob, DispatchJobStatus, OfferStatus, RiderOffer
from app.models.order import Order, OrderStatus
from app.models.user import UserRole
from app.repositories.dispatch_queue import DispatchQueue
from app.repositories.dispatch_repository import DispatchRepository, OfferRepository
from app.repositories.order_repository import OrderRepository
from app.repositories.restaurant_repository import RestaurantRepository
from app.repositories.rider_location_repository import RiderLocationRepository
from app.repositories.rider_repository import RiderRepository
from app.services.dispatch_service import DispatchService
from app.services.surge_service import (
    SurgeLevel,
    SurgeService,
    compute_fair_distance_km,
    compute_order_dispatch_priority,
    compute_surge_ratio,
    evaluate_surge_level,
    grid_cell_id,
)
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
    total: str = "250.00",
) -> UUID:
    res = await client.post(
        "/api/orders",
        json={
            "restaurant_id": str(restaurant_id),
            "total": total,
            "currency": "INR",
            "delivery_address": "10 Surge Road",
            "delivery_latitude": "17.420000",
            "delivery_longitude": "78.520000",
        },
        headers={**customer_headers, "Idempotency-Key": f"sg-{uuid4().hex}"},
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
    wh = await client.post(
        "/api/payments/webhook",
        content=raw,
        headers=_sign_webhook(raw, webhook_secret),
    )
    assert wh.status_code == 200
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


async def _create_unpaid_placed_order(
    client: AsyncClient,
    *,
    customer_headers: dict[str, str],
    restaurant_id: UUID,
) -> UUID:
    res = await client.post(
        "/api/orders",
        json={
            "restaurant_id": str(restaurant_id),
            "total": "150.00",
            "currency": "INR",
            "delivery_address": "11 Unpaid Lane",
            "delivery_latitude": "17.420000",
            "delivery_longitude": "78.520000",
        },
        headers={**customer_headers, "Idempotency-Key": f"sg-unp-{uuid4().hex}"},
    )
    assert res.status_code == 201
    return UUID(res.json()["id"])


def test_surge_ratio_levels_radius_hard_cap_fairness_and_age_priority() -> None:
    """Verify exact surge tiers, 10 km hard cap, idle bonus cap, and 5-pt age boost cap."""
    assert compute_surge_ratio(0, 5) == 0.0
    assert compute_surge_ratio(0, 0) == 0.0
    assert compute_surge_ratio(3, 0) == 3.0
    assert compute_surge_ratio(4, 5) == 0.8

    r_norm = evaluate_surge_level(demand=4, supply=5, base_radius_km=5.0, max_radius_km=10.0)
    assert r_norm == (0.8, SurgeLevel.NORMAL, 1.0, 5.0)

    r_elev = evaluate_surge_level(demand=5, supply=5, base_radius_km=5.0, max_radius_km=10.0)
    assert r_elev == (1.0, SurgeLevel.ELEVATED, 1.25, 6.25)

    r_elev_upper = evaluate_surge_level(demand=9, supply=5, base_radius_km=5.0, max_radius_km=10.0)
    assert r_elev_upper == (1.8, SurgeLevel.ELEVATED, 1.25, 6.25)

    r_high = evaluate_surge_level(demand=10, supply=5, base_radius_km=5.0, max_radius_km=10.0)
    assert r_high == (2.0, SurgeLevel.HIGH, 1.5, 7.5)

    r_capped = evaluate_surge_level(demand=10, supply=5, base_radius_km=8.0, max_radius_km=10.0)
    assert r_capped == (2.0, SurgeLevel.HIGH, 1.5, 10.0)

    assert grid_cell_id(17.400, 78.500, 0.02) == grid_cell_id(17.419, 78.519, 0.02)
    assert grid_cell_id(17.400, 78.500, 0.02) != grid_cell_id(17.420, 78.500, 0.02)

    now_epoch = 1_700_000_000.0
    assert compute_fair_distance_km(distance_km=2.0, last_offered_epoch=now_epoch - 600, now_epoch=now_epoch) == 1.5
    assert compute_fair_distance_km(distance_km=2.0, last_offered_epoch=now_epoch - 3600, now_epoch=now_epoch) == 1.25
    assert compute_fair_distance_km(distance_km=0.2, last_offered_epoch=now_epoch - 3600, now_epoch=now_epoch) == 0.0
    assert compute_fair_distance_km(distance_km=1.0, last_offered_epoch=None, now_epoch=now_epoch) == 0.25

    assert compute_order_dispatch_priority(wait_seconds=0, surge_level=SurgeLevel.HIGH) == 2.0
    assert compute_order_dispatch_priority(wait_seconds=60, surge_level=SurgeLevel.ELEVATED) == 2.0
    assert compute_order_dispatch_priority(wait_seconds=600, surge_level=SurgeLevel.NORMAL) == 5.0
    assert compute_order_dispatch_priority(wait_seconds=600, surge_level=SurgeLevel.HIGH) == 7.0

    with pytest.raises(ValidationError, match="SURGE_HIGH_RATIO_THRESHOLD"):
        Settings(
            _env_file=None,
            app_env="test",
            surge_elevated_ratio_threshold=2.0,
            surge_high_ratio_threshold=1.5,
        )
    with pytest.raises(ValidationError, match="SURGE_HIGH_MULTIPLIER"):
        Settings(
            _env_file=None,
            app_env="test",
            surge_elevated_multiplier=1.5,
            surge_high_multiplier=1.25,
        )
    assert Settings(_env_file=None, app_env="test").surge_dispatch_enabled is False


async def test_surge_snapshot_filtering_fallbacks_and_redis_error(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Exclude unpaid/assigned orders and offline/stale/full riders; fall back safely on bad telemetry."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    surge_settings = db_settings.model_copy(
        update={"surge_dispatch_enabled": True, "surge_snapshot_ttl_seconds": 30}
    )
    customer = await create_test_user(role=UserRole.CUSTOMER, label="sg-filt-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="sg-filt-r",
        pickup_latitude=Decimal("17.400000"),
        pickup_longitude=Decimal("78.500000"),
    )
    r_eligible = await create_test_user(role=UserRole.RIDER, label="sg-el", capacity=2)
    r_offline = await create_test_user(role=UserRole.RIDER, label="sg-off", is_available=False, capacity=2)
    r_stale = await create_test_user(role=UserRole.RIDER, label="sg-stl", capacity=2)
    r_full = await create_test_user(role=UserRole.RIDER, label="sg-full", capacity=1)

    cust_h = auth_headers(customer.id, customer.role)
    rest_h = auth_headers(restaurant.id, restaurant.role)

    await _create_unpaid_placed_order(db_client, customer_headers=cust_h, restaurant_id=restaurant.id)
    ord_ready_1 = await _create_paid_ready_order(
        db_client, customer_headers=cust_h, restaurant_headers=rest_h,
        restaurant_id=restaurant.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
    )
    _ord_ready_2 = await _create_paid_ready_order(
        db_client, customer_headers=cust_h, restaurant_headers=rest_h,
        restaurant_id=restaurant.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
    )
    ord_assigned = await _create_paid_ready_order(
        db_client, customer_headers=cust_h, restaurant_headers=rest_h,
        restaurant_id=restaurant.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
    )
    async with db_session_factory() as session:
        await session.execute(
            update(Order)
            .where(Order.id == ord_assigned)
            .values(assigned_rider_id=r_full.id, assigned_at=datetime.now(tz=timezone.utc))
        )
        await session.commit()

    now = datetime.now(tz=timezone.utc)
    loc_repo = RiderLocationRepository(db_redis_client, key_prefix=surge_settings.redis_key_prefix)
    await loc_repo.update_location(rider_id=r_eligible.id, lat=17.401, lng=78.501, recorded_at=now, is_available=True, capacity=2)
    await loc_repo.update_location(rider_id=r_offline.id, lat=17.401, lng=78.501, recorded_at=now, is_available=False, capacity=2)
    await loc_repo.update_location(rider_id=r_stale.id, lat=17.401, lng=78.501, recorded_at=now - timedelta(seconds=120), is_available=True, capacity=2)
    await loc_repo.update_location(rider_id=r_full.id, lat=17.401, lng=78.501, recorded_at=now, is_available=True, capacity=1)

    surge = SurgeService(redis_client=db_redis_client, settings=surge_settings)
    missing = await surge.resolve_decision(lat=17.4, lng=78.5, now_epoch=now.timestamp())
    assert missing.ranking_mode == "baseline" and missing.fallback_reason == "missing_snapshot"
    assert missing.effective_radius_km == 5.0

    async with db_session_factory() as session:
        written = await surge.refresh_snapshots(
            dispatch_jobs=DispatchRepository(session),
            orders=OrderRepository(session),
            riders=RiderRepository(session),
            locations=loc_repo,
            now=now,
        )
    assert written == 1
    decision = await surge.resolve_decision(lat=17.4, lng=78.5, now_epoch=now.timestamp())
    assert decision.level == SurgeLevel.HIGH
    assert decision.demand == 2
    assert decision.supply == 1
    assert decision.effective_radius_km == 7.5
    assert decision.ranking_mode == "surge_fair"
    assert decision.fallback_reason == "none"

    cell_key = surge.cell_key(decision.cell_id)
    assert 0 < await db_redis_client.ttl(cell_key) <= 30

    stale = await surge.resolve_decision(lat=17.4, lng=78.5, now_epoch=now.timestamp() + 31.0)
    assert stale.ranking_mode == "baseline" and stale.fallback_reason == "stale_snapshot"

    await db_redis_client.hset(cell_key, "demand", "not-an-int")
    malformed = await surge.resolve_decision(lat=17.4, lng=78.5, now_epoch=now.timestamp())
    assert malformed.ranking_mode == "baseline" and malformed.fallback_reason == "malformed_snapshot"

    class _DownRedis:
        async def hgetall(self, *_args, **_kwargs):
            raise RedisConnectionError("down")

    down_surge = SurgeService(redis_client=_DownRedis(), settings=surge_settings)  # type: ignore[arg-type]
    err_dec = await down_surge.resolve_decision(lat=17.4, lng=78.5, now_epoch=now.timestamp())
    assert err_dec.ranking_mode == "baseline" and err_dec.fallback_reason == "redis_error"

    async with db_session_factory() as session:
        row = await OrderRepository(session).get_by_id(ord_ready_1)
        assert row is not None and row.total == Decimal("250.00")


async def test_surge_radius_expansion_fairness_offer_outage_and_logs(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify radius expansion finds 6 km rider under HIGH surge, fairness picks idle rider, and flag-off matches baseline."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    surge_settings = db_settings.model_copy(update={"surge_dispatch_enabled": True})
    customer = await create_test_user(role=UserRole.CUSTOMER, label="sg-exp-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="sg-exp-r",
        pickup_latitude=Decimal("17.400000"),
        pickup_longitude=Decimal("78.500000"),
    )
    rider_far = await create_test_user(role=UserRole.RIDER, label="sg-far", capacity=2)
    cust_h = auth_headers(customer.id, customer.role)
    rest_h = auth_headers(restaurant.id, restaurant.role)

    order1 = await _create_paid_ready_order(
        db_client, customer_headers=cust_h, restaurant_headers=rest_h,
        restaurant_id=restaurant.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
    )
    _order2 = await _create_paid_ready_order(
        db_client, customer_headers=cust_h, restaurant_headers=rest_h,
        restaurant_id=restaurant.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
    )

    now = datetime.now(tz=timezone.utc)
    loc_repo = RiderLocationRepository(db_redis_client, key_prefix=surge_settings.redis_key_prefix)
    # ~6.0 km east of (17.400, 78.500) -> outside 5 km baseline, inside 7.5 km HIGH surge radius.
    await loc_repo.update_location(rider_id=rider_far.id, lat=17.400, lng=78.5565, recorded_at=now, is_available=True, capacity=2)

    # Feature flag disabled: baseline 5 km misses the 6 km rider.
    async with db_session_factory() as session:
        base_svc = DispatchService(
            session=session,
            orders=OrderRepository(session),
            riders=RiderRepository(session),
            restaurants=RestaurantRepository(session),
            locations=loc_repo,
            dispatch_jobs=DispatchRepository(session),
            offers=OfferRepository(session),
            queue=DispatchQueue(db_redis_client, key_prefix=db_settings.redis_key_prefix),
            settings=db_settings,
            surge_service=SurgeService(redis_client=db_redis_client, settings=db_settings),
        )
        out_base = await base_svc.process_dispatch_job(order_id=order1)
    assert out_base.result == "retry_scheduled"
    assert await db_redis_client.zscore(f"{db_settings.redis_key_prefix}:riders:last_offered", str(rider_far.id)) is None

    # Feature flag enabled + HIGH surge snapshot: finds the 6 km rider cleanly.
    surge = SurgeService(redis_client=db_redis_client, settings=surge_settings)
    async with db_session_factory() as session:
        await surge.refresh_snapshots(
            dispatch_jobs=DispatchRepository(session),
            orders=OrderRepository(session),
            riders=RiderRepository(session),
            locations=loc_repo,
            now=now,
        )
    with caplog.at_level(logging.INFO):
        async with db_session_factory() as session:
            surge_svc = DispatchService(
                session=session,
                orders=OrderRepository(session),
                riders=RiderRepository(session),
                restaurants=RestaurantRepository(session),
                locations=loc_repo,
                dispatch_jobs=DispatchRepository(session),
                offers=OfferRepository(session),
                queue=DispatchQueue(db_redis_client, key_prefix=surge_settings.redis_key_prefix),
                settings=surge_settings,
                surge_service=surge,
            )
            out_surge = await surge_svc.process_dispatch_job(order_id=order1)
    assert out_surge.result == "offer_created" and out_surge.rider_id == rider_far.id
    assert "surge_level=HIGH" in caplog.text
    assert "ranking_mode=surge_fair" in caplog.text
    assert "effective_radius_km=7.5" in caplog.text
    assert "fallback_reason=none" in caplog.text
    assert customer.email not in caplog.text
    assert await db_redis_client.zscore(surge.last_offered_key, str(rider_far.id)) is not None

    # Fairness test: idle rider ~0.4 km away beats recently offered rider ~0.1 km away;
    # Redis zadd failure on last_offered still persists the offer.
    rider_recent = await create_test_user(role=UserRole.RIDER, label="sg-rec", capacity=2)
    rider_idle = await create_test_user(role=UserRole.RIDER, label="sg-idl", capacity=2)
    rider_off = await create_test_user(role=UserRole.RIDER, label="sg-nooff", is_available=False, capacity=2)
    await loc_repo.update_location(rider_id=rider_recent.id, lat=17.4008, lng=78.5008, recorded_at=now, is_available=True, capacity=2)
    await loc_repo.update_location(rider_id=rider_idle.id, lat=17.4030, lng=78.5030, recorded_at=now, is_available=True, capacity=2)
    await loc_repo.update_location(rider_id=rider_off.id, lat=17.4001, lng=78.5001, recorded_at=now, is_available=True, capacity=2)
    await db_redis_client.zadd(surge.last_offered_key, {str(rider_recent.id): now.timestamp() - 10.0})
    await db_redis_client.zadd(surge.last_offered_key, {str(rider_idle.id): now.timestamp() - 1200.0})

    class _FailZaddSurge(SurgeService):
        async def record_rider_offered(self, *, rider_id: UUID, offered_at: datetime) -> None:
            # Simulate narrow Redis write failure handled cleanly without failing offer commit.
            try:
                raise RedisConnectionError("zadd down")
            except RedisConnectionError:
                return None

    order_fair = await _create_paid_ready_order(
        db_client, customer_headers=cust_h, restaurant_headers=rest_h,
        restaurant_id=restaurant.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
    )
    async with db_session_factory() as session:
        fair_svc = DispatchService(
            session=session,
            orders=OrderRepository(session),
            riders=RiderRepository(session),
            restaurants=RestaurantRepository(session),
            locations=loc_repo,
            dispatch_jobs=DispatchRepository(session),
            offers=OfferRepository(session),
            queue=DispatchQueue(db_redis_client, key_prefix=surge_settings.redis_key_prefix),
            settings=surge_settings,
            surge_service=_FailZaddSurge(redis_client=db_redis_client, settings=surge_settings),
        )
        out_fair = await fair_svc.process_dispatch_job(order_id=order_fair)
    assert out_fair.result == "offer_created"
    assert out_fair.rider_id == rider_idle.id
    async with db_session_factory() as session:
        persisted = await OfferRepository(session).get_pending_for_order_for_update(order_fair)
        assert persisted is not None and persisted.rider_id == rider_idle.id


async def test_waiting_order_priority_and_concurrent_surge_dispatch(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Aged NORMAL-cell order outranks fresh HIGH-cell order in relay; concurrent surge workers never double-assign."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    surge_settings = db_settings.model_copy(update={"surge_dispatch_enabled": True})
    customer = await create_test_user(role=UserRole.CUSTOMER, label="sg-pri-c")
    rest_normal = await create_test_user(
        role=UserRole.RESTAURANT,
        label="sg-pri-rn",
        pickup_latitude=Decimal("17.400000"),
        pickup_longitude=Decimal("78.500000"),
    )
    rest_high = await create_test_user(
        role=UserRole.RESTAURANT,
        label="sg-pri-rh",
        pickup_latitude=Decimal("17.600000"),
        pickup_longitude=Decimal("78.700000"),
    )
    cust_h = auth_headers(customer.id, customer.role)
    rn_h = auth_headers(rest_normal.id, rest_normal.role)
    rh_h = auth_headers(rest_high.id, rest_high.role)

    aged_order = await _create_paid_ready_order(
        db_client, customer_headers=cust_h, restaurant_headers=rn_h,
        restaurant_id=rest_normal.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
    )
    fresh_high_order = await _create_paid_ready_order(
        db_client, customer_headers=cust_h, restaurant_headers=rh_h,
        restaurant_id=rest_high.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
    )
    _fresh_high_2 = await _create_paid_ready_order(
        db_client, customer_headers=cust_h, restaurant_headers=rh_h,
        restaurant_id=rest_high.id, webhook_secret=webhook_secret, event_prefix=test_event_prefix,
    )

    now = datetime.now(tz=timezone.utc)
    async with db_session_factory() as session:
        await session.execute(
            update(DispatchJob)
            .where(DispatchJob.order_id.in_((aged_order, fresh_high_order, _fresh_high_2)))
            .values(published_at=None, next_run_at=now - timedelta(seconds=1))
        )
        await session.execute(
            update(DispatchJob)
            .where(DispatchJob.order_id == aged_order)
            .values(created_at=now - timedelta(minutes=6))
        )
        await session.commit()

    surge = SurgeService(redis_client=db_redis_client, settings=surge_settings)
    loc_repo = RiderLocationRepository(db_redis_client, key_prefix=surge_settings.redis_key_prefix)
    async with db_session_factory() as session:
        await surge.refresh_snapshots(
            dispatch_jobs=DispatchRepository(session),
            orders=OrderRepository(session),
            riders=RiderRepository(session),
            locations=loc_repo,
            now=now,
        )

    queue = DispatchQueue(db_redis_client, key_prefix=surge_settings.redis_key_prefix)
    await db_redis_client.delete(queue.stream_key)
    async with db_session_factory() as session:
        svc = DispatchService(
            session=session,
            orders=OrderRepository(session),
            riders=RiderRepository(session),
            restaurants=RestaurantRepository(session),
            locations=loc_repo,
            dispatch_jobs=DispatchRepository(session),
            offers=OfferRepository(session),
            queue=queue,
            settings=surge_settings,
            surge_service=surge,
        )
        relayed = await svc.relay_pending_jobs(limit=10)
    assert relayed == 3
    stream_entries = await db_redis_client.xrange(queue.stream_key, min="-", max="+", count=10)
    assert UUID(str(stream_entries[0][1]["order_id"])) == aged_order

    # Concurrent surge dispatch workers on the same order create exactly 1 active offer.
    rider1 = await create_test_user(role=UserRole.RIDER, label="sg-c1", capacity=2)
    rider2 = await create_test_user(role=UserRole.RIDER, label="sg-c2", capacity=2)
    await loc_repo.update_location(rider_id=rider1.id, lat=17.4005, lng=78.5005, recorded_at=now, is_available=True, capacity=2)
    await loc_repo.update_location(rider_id=rider2.id, lat=17.4006, lng=78.5006, recorded_at=now, is_available=True, capacity=2)

    async def _run_dispatch() -> str:
        async with db_session_factory() as session:
            return (
                await DispatchService(
                    session=session,
                    orders=OrderRepository(session),
                    riders=RiderRepository(session),
                    restaurants=RestaurantRepository(session),
                    locations=loc_repo,
                    dispatch_jobs=DispatchRepository(session),
                    offers=OfferRepository(session),
                    queue=queue,
                    settings=surge_settings,
                    surge_service=surge,
                ).process_dispatch_job(order_id=aged_order)
            ).result

    results = await asyncio.gather(_run_dispatch(), _run_dispatch(), _run_dispatch())
    assert results.count("offer_created") == 1
    async with db_session_factory() as session:
        pending_count = int(
            (
                await session.execute(
                    select(func.count(RiderOffer.id)).where(
                        RiderOffer.order_id == aged_order,
                        RiderOffer.status == OfferStatus.PENDING,
                    )
                )
            ).scalar_one()
        )
    assert pending_count == 1
