"""Reproducible 100-rider / 300-order / 2-minute async dispatch workload stress test."""

import asyncio
from datetime import datetime, timedelta, timezone
import json
import time
from uuid import UUID, uuid4

from httpx import ASGITransport, AsyncClient
import pytest
from sqlalchemy import delete, func, select, update

from app.core.config import Settings
from app.core.database import create_db_engine, create_session_factory, dispose_db_engine
from app.core.redis import close_redis_client, create_redis_client
from app.core.webhook_signature import compute_webhook_signature
from app.main import create_app
from app.models.dispatch import DispatchJob, DispatchJobStatus, OfferStatus, RiderOffer
from app.models.order import Order, OrderStatus
from app.models.payment_webhook_event import PaymentWebhookEvent
from app.models.route import DeliveryRoute, RouteStop
from app.models.user import User
from app.repositories.rider_location_repository import RiderLocationRepository
from app.workers.dispatch_worker import DispatchWorker


def _sign_webhook(raw_body: bytes, secret: str) -> dict[str, str]:
    ts = int(time.time())
    sig = compute_webhook_signature(timestamp=ts, raw_body=raw_body, secret=secret)
    return {"Content-Type": "application/json", "X-Signature": f"t={ts},v1={sig}"}


async def test_evaluator_100_riders_300_orders_async_dispatch_workload(
    db_settings: Settings,
    webhook_secret: str,
) -> None:
    """Run the official 100-rider, 300-order, <=120s async dispatch workload with real PG+Redis.

    Uses a pooled SQLAlchemy engine matching production, an isolated Redis prefix, two
    concurrent `DispatchWorker` instances, and real HTTP calls for actor setup, order
    creation, webhook payment, restaurant `READY`, rider offer acceptance, pickup, and
    delivery completion.
    """
    if db_settings.database_url is None or db_settings.redis_url is None:
        pytest.skip("DATABASE_URL and REDIS_URL are required.")

    isolated_prefix = f"tomato-wl-{uuid4().hex[:8]}"
    wl_settings = db_settings.model_copy(
        update={
            "redis_key_prefix": isolated_prefix,
            "eval_actors_enabled": True,
            "db_pool_size": 15,
            "db_max_overflow": 20,
            "dispatch_poll_interval_seconds": 0.1,
            "dispatch_worker_enabled": False,
        }
    )

    app = create_app(wl_settings)
    engine = create_db_engine(wl_settings)
    session_factory = create_session_factory(engine)
    redis_client = create_redis_client(wl_settings)
    app.state.db_engine = engine
    app.state.db_session_factory = session_factory
    app.state.redis_client = redis_client

    all_user_ids: list[UUID] = []
    all_rider_ids: list[UUID] = []
    all_order_ids: list[UUID] = []
    peak_active_per_rider: dict[UUID, int] = {}

    try:
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://testserver") as client:
            # 1. Provision 100 riders (capacity=2), 1 restaurant, 300 customers via eval hook.
            t_prov0 = time.perf_counter()
            prov = await client.post(
                "/api/eval/actors",
                json={
                    "riders": 100,
                    "restaurants": 1,
                    "customers": 300,
                    "near": {"lat": 17.4, "lng": 78.5},
                    "rider_capacity": 2,
                },
            )
            prov_s = time.perf_counter() - t_prov0
            assert prov.status_code == 200
            actors = prov.json()
            riders = actors["riders"]
            restaurant = actors["restaurants"][0]
            customers = actors["customers"]
            assert len(riders) == 100 and len(customers) == 300

            rider_tokens = {r["id"]: f"Bearer {r['token']}" for r in riders}
            rest_headers = {"Authorization": f"Bearer {restaurant['token']}"}
            all_rider_ids = [UUID(r["id"]) for r in riders]
            all_user_ids = (
                all_rider_ids
                + [UUID(restaurant["id"])]
                + [UUID(c["id"]) for c in customers]
            )

            # 2. Enqueue 300 paid, READY, dispatchable orders (bounded concurrency).
            t_setup0 = time.perf_counter()
            setup_sem = asyncio.Semaphore(15)

            async def _create_pay_ready(idx: int, cust: dict[str, str]) -> UUID:
                async with setup_sem:
                    ch = {"Authorization": f"Bearer {cust['token']}"}
                    c_res = await client.post(
                        "/api/orders",
                        json={
                            "restaurant_id": restaurant["id"],
                            "total": "100.00",
                            "currency": "INR",
                            "delivery_address": f"Workload Lane {idx}",
                            "delivery_latitude": "17.410000",
                            "delivery_longitude": "78.510000",
                        },
                        headers={**ch, "Idempotency-Key": f"wl-{isolated_prefix}-{idx}"},
                    )
                    assert c_res.status_code == 201
                    oid = UUID(c_res.json()["id"])

                    raw_wh = json.dumps(
                        {
                            "id": f"evt-{isolated_prefix}-{idx}",
                            "type": "payment.succeeded",
                            "data": {"order_id": str(oid), "amount": 100},
                        },
                        separators=(",", ":"),
                    ).encode("utf-8")
                    wh_res = await client.post(
                        "/api/payments/webhook",
                        content=raw_wh,
                        headers=_sign_webhook(raw_wh, webhook_secret),
                    )
                    assert wh_res.status_code == 200

                    acc = await client.post(
                        f"/api/orders/{oid}/status",
                        json={"status": "ACCEPTED"},
                        headers=rest_headers,
                    )
                    assert acc.status_code == 200
                    rdy = await client.post(
                        f"/api/orders/{oid}/status",
                        json={"status": "READY"},
                        headers=rest_headers,
                    )
                    assert rdy.status_code == 200
                    return oid

            all_order_ids = list(
                await asyncio.gather(
                    *(_create_pay_ready(i, c) for i, c in enumerate(customers))
                )
            )
            setup_s = time.perf_counter() - t_setup0
            assert len(all_order_ids) == 300

            # 3. Verify 2 concurrent async DispatchWorkers + simulated riders accepting & delivering.
            t_disp0 = time.perf_counter()
            stop_workers = asyncio.Event()
            scoped_orders = frozenset(all_order_ids)
            worker_1 = DispatchWorker(
                session_factory=session_factory,
                redis_client=redis_client,
                settings=wl_settings,
                consumer_name="wl-worker-1",
                scoped_order_ids=scoped_orders,
            )
            worker_2 = DispatchWorker(
                session_factory=session_factory,
                redis_client=redis_client,
                settings=wl_settings,
                consumer_name="wl-worker-2",
                scoped_order_ids=scoped_orders,
            )
            # Keep riders online with periodic GPS heartbeats every 20s (matching 60s freshness rule).
            async def _rider_heartbeats() -> None:
                hb_sem = asyncio.Semaphore(20)

                async def _ping_one(idx: int, r: dict[str, object]) -> None:
                    async with hb_sem:
                        lat = 17.4 + ((idx % 10) * 0.0005)
                        lng = 78.5 + ((idx // 10) * 0.0005)
                        await client.post(
                            f"/api/riders/{r['id']}/location",
                            json={"lat": lat, "lng": lng},
                            headers={"Authorization": rider_tokens[str(r["id"])]},
                        )

                while not stop_workers.is_set():
                    await asyncio.gather(*(_ping_one(i, r) for i, r in enumerate(riders)))
                    try:
                        await asyncio.wait_for(stop_workers.wait(), timeout=20.0)
                        return
                    except TimeoutError:
                        continue

            w1_task = asyncio.create_task(worker_1.run_forever(stop_workers))
            w2_task = asyncio.create_task(worker_2.run_forever(stop_workers))
            hb_task = asyncio.create_task(_rider_heartbeats())

            # Track one deliberately expired offer rejection check after workload runs.
            deadline = time.monotonic() + 120.0
            delivered_count = 0
            in_flight_accept: set[UUID] = set()
            rider_sem = asyncio.Semaphore(15)

            async def _handle_offer(rider_id: UUID, offer_id: UUID, order_id: UUID) -> None:
                async with rider_sem:
                    rh = {"Authorization": rider_tokens[str(rider_id)]}
                    # Verify exact contract shape on GET /api/riders/{id}/offers.
                    list_res = await client.get(f"/api/riders/{rider_id}/offers", headers=rh)
                    assert list_res.status_code == 200
                    offers_payload = list_res.json()
                    assert set(offers_payload.keys()) == {"offers"}
                    if offers_payload["offers"]:
                        assert set(offers_payload["offers"][0].keys()) == {"offer_id", "order_id"}

                    acc_res = await client.post(
                        f"/api/riders/{rider_id}/offers/{offer_id}/accept",
                        headers=rh,
                    )
                    if acc_res.status_code != 200:
                        return

                    # Snapshot rider active load immediately after assignment.
                    async with session_factory() as s:
                        active_cnt = int(
                            (
                                await s.execute(
                                    select(func.count(Order.id)).where(
                                        Order.assigned_rider_id == rider_id,
                                        Order.status.in_((OrderStatus.READY, OrderStatus.PICKED_UP)),
                                    )
                                )
                            ).scalar_one()
                        )
                        prev = peak_active_per_rider.get(rider_id, 0)
                        if active_cnt > prev:
                            peak_active_per_rider[rider_id] = active_cnt

                    p_res = await client.post(
                        f"/api/orders/{order_id}/status",
                        json={"status": "PICKED_UP"},
                        headers=rh,
                    )
                    assert p_res.status_code == 200
                    d_res = await client.post(
                        f"/api/orders/{order_id}/status",
                        json={"status": "DELIVERED"},
                        headers=rh,
                    )
                    assert d_res.status_code == 200

            try:
                while time.monotonic() < deadline:
                    async with session_factory() as s:
                        delivered_count = int(
                            (
                                await s.execute(
                                    select(func.count(Order.id)).where(
                                        Order.id.in_(all_order_ids),
                                        Order.status == OrderStatus.DELIVERED,
                                    )
                                )
                            ).scalar_one()
                        )
                        if delivered_count == 300:
                            break
                        pending_rows = (
                            await s.execute(
                                select(RiderOffer.rider_id, RiderOffer.id, RiderOffer.order_id).where(
                                    RiderOffer.order_id.in_(all_order_ids),
                                    RiderOffer.status == OfferStatus.PENDING,
                                )
                            )
                        ).all()

                    batch_tasks = []
                    for rid, oid_offer, oid_order in pending_rows:
                        if oid_offer in in_flight_accept:
                            continue
                        in_flight_accept.add(oid_offer)
                        batch_tasks.append(_handle_offer(rid, oid_offer, oid_order))

                    if batch_tasks:
                        batch_results = await asyncio.gather(*batch_tasks, return_exceptions=True)
                        for res in batch_results:
                            if isinstance(res, BaseException):
                                raise res
                    else:
                        await asyncio.sleep(0.1)
            finally:
                stop_workers.set()
                await asyncio.gather(w1_task, w2_task, hb_task, return_exceptions=True)

            dispatch_s = time.perf_counter() - t_disp0

            # 4. Duplicate worker sweep after completion must create zero duplicate assignments.
            dup_worker = DispatchWorker(
                session_factory=session_factory,
                redis_client=redis_client,
                settings=wl_settings,
                consumer_name="wl-worker-dup",
                scoped_order_ids=scoped_orders,
            )
            await dup_worker.run_once(block_ms=100)

            # 5. Collect authoritative DB invariants and metrics.
            async with session_factory() as s:
                assigned_total = int(
                    (
                        await s.execute(
                            select(func.count(Order.id)).where(
                                Order.id.in_(all_order_ids),
                                Order.assigned_rider_id.is_not(None),
                            )
                        )
                    ).scalar_one()
                )
                delivered_total = int(
                    (
                        await s.execute(
                            select(func.count(Order.id)).where(
                                Order.id.in_(all_order_ids),
                                Order.status == OrderStatus.DELIVERED,
                            )
                        )
                    ).scalar_one()
                )
                pending_jobs = int(
                    (
                        await s.execute(
                            select(func.count(DispatchJob.id)).where(
                                DispatchJob.order_id.in_(all_order_ids),
                                DispatchJob.status.in_(
                                    (DispatchJobStatus.PENDING, DispatchJobStatus.AWAITING_OFFER)
                                ),
                            )
                        )
                    ).scalar_one()
                )
                failed_jobs = int(
                    (
                        await s.execute(
                            select(func.count(DispatchJob.id)).where(
                                DispatchJob.order_id.in_(all_order_ids),
                                DispatchJob.status.in_(
                                    (
                                        DispatchJobStatus.NO_RIDER_AVAILABLE,
                                        DispatchJobStatus.MISSING_RESTAURANT_LOCATION,
                                    )
                                ),
                            )
                        )
                    ).scalar_one()
                )
                expired_offers = int(
                    (
                        await s.execute(
                            select(func.count(RiderOffer.id)).where(
                                RiderOffer.order_id.in_(all_order_ids),
                                RiderOffer.status == OfferStatus.EXPIRED,
                            )
                        )
                    ).scalar_one()
                )
                multi_accepted = (
                    await s.execute(
                        select(RiderOffer.order_id, func.count(RiderOffer.id))
                        .where(
                            RiderOffer.order_id.in_(all_order_ids),
                            RiderOffer.status == OfferStatus.ACCEPTED,
                        )
                        .group_by(RiderOffer.order_id)
                        .having(func.count(RiderOffer.id) > 1)
                    )
                ).all()
                max_active_final = (
                    await s.execute(
                        select(func.count(Order.id))
                        .where(
                            Order.assigned_rider_id.in_(all_rider_ids),
                            Order.status.in_((OrderStatus.READY, OrderStatus.PICKED_UP)),
                        )
                        .group_by(Order.assigned_rider_id)
                    )
                ).scalars().all()

            max_peak_seen = max(peak_active_per_rider.values(), default=0)
            print(
                f"WORKLOAD_METRICS provision_s={prov_s:.2f} setup_300_s={setup_s:.2f} "
                f"dispatch_s={dispatch_s:.2f} assigned={assigned_total} "
                f"delivered={delivered_total} pending_jobs={pending_jobs} "
                f"failed_jobs={failed_jobs} expired_offers={expired_offers} "
                f"max_peak_per_rider={max_peak_seen}"
            )

            assert len(multi_accepted) == 0
            assert max_peak_seen <= 2
            assert all(cnt <= 2 for cnt in max_active_final)
            assert assigned_total == 300
            assert delivered_total == 300
            assert pending_jobs == 0
            assert failed_jobs == 0
            assert dispatch_s <= 120.0

            # 6. Verify expired offer acceptance is strictly rejected (409 OFFER_EXPIRED).
            exp_cust = customers[0]
            exp_ch = {"Authorization": f"Bearer {exp_cust['token']}"}
            ec_res = await client.post(
                "/api/orders",
                json={
                    "restaurant_id": restaurant["id"],
                    "total": "100.00",
                    "currency": "INR",
                    "delivery_address": "Expiry Check Lane",
                    "delivery_latitude": "17.410000",
                    "delivery_longitude": "78.510000",
                },
                headers={**exp_ch, "Idempotency-Key": f"wl-exp-{isolated_prefix}"},
            )
            exp_order_id = UUID(ec_res.json()["id"])
            all_order_ids.append(exp_order_id)
            exp_worker = DispatchWorker(
                session_factory=session_factory,
                redis_client=redis_client,
                settings=wl_settings,
                consumer_name="wl-worker-exp",
                scoped_order_ids=frozenset({exp_order_id}),
            )
            raw_exp_wh = json.dumps(
                {
                    "id": f"evt-exp-{isolated_prefix}",
                    "type": "payment.succeeded",
                    "data": {"order_id": str(exp_order_id), "amount": 100},
                },
                separators=(",", ":"),
            ).encode("utf-8")
            assert (await client.post("/api/payments/webhook", content=raw_exp_wh, headers=_sign_webhook(raw_exp_wh, webhook_secret))).status_code == 200
            assert (await client.post(f"/api/orders/{exp_order_id}/status", json={"status": "ACCEPTED"}, headers=rest_headers)).status_code == 200
            assert (await client.post(f"/api/orders/{exp_order_id}/status", json={"status": "READY"}, headers=rest_headers)).status_code == 200
            await exp_worker.run_once(block_ms=100)
            async with session_factory() as s:
                exp_offer = (
                    await s.execute(
                        select(RiderOffer).where(
                            RiderOffer.order_id == exp_order_id,
                            RiderOffer.status == OfferStatus.PENDING,
                        )
                    )
                ).scalar_one()
                exp_offer_id = exp_offer.id
                exp_rider_id = exp_offer.rider_id
                await s.execute(
                    update(RiderOffer)
                    .where(RiderOffer.id == exp_offer_id)
                    .values(expires_at=datetime.now(tz=timezone.utc) - timedelta(seconds=5))
                )
                await s.commit()
            late_acc = await client.post(
                f"/api/riders/{exp_rider_id}/offers/{exp_offer_id}/accept",
                headers={"Authorization": rider_tokens[str(exp_rider_id)]},
            )
            assert late_acc.status_code == 409
            assert late_acc.json()["error"]["code"] == "OFFER_EXPIRED"
    finally:
        # Clean up strictly isolated workload DB rows and isolated Redis prefix keys.
        async with session_factory() as s:
            if all_order_ids:
                await s.execute(delete(RouteStop).where(RouteStop.order_id.in_(all_order_ids)))
                await s.execute(delete(PaymentWebhookEvent).where(PaymentWebhookEvent.order_id.in_(all_order_ids)))
                await s.execute(delete(RiderOffer).where(RiderOffer.order_id.in_(all_order_ids)))
                await s.execute(delete(DispatchJob).where(DispatchJob.order_id.in_(all_order_ids)))
                await s.execute(delete(Order).where(Order.id.in_(all_order_ids)))
            if all_user_ids:
                await s.execute(delete(DeliveryRoute).where(DeliveryRoute.rider_id.in_(all_user_ids)))
                await s.execute(delete(User).where(User.id.in_(all_user_ids)))
            await s.commit()

        loc_repo = RiderLocationRepository(redis_client, key_prefix=isolated_prefix)
        await loc_repo.remove_rider_locations(all_rider_ids)
        keys_to_delete = [k async for k in redis_client.scan_iter(match=f"{isolated_prefix}:*", count=500)]
        if keys_to_delete:
            await redis_client.delete(*keys_to_delete)

        await close_redis_client(redis_client)
        await dispose_db_engine(engine)
