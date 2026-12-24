"""Phase 8 end-to-end lifecycle, hardening, pagination, and measured benchmark tests."""

import asyncio
from decimal import Decimal
import json
import statistics
import time
from uuid import UUID, uuid4

from httpx import AsyncClient
import pytest
from redis.asyncio import Redis
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.webhook_signature import compute_webhook_signature
from app.models.dispatch import DispatchJobStatus
from app.models.order import OrderStatus
from app.models.user import UserRole
from app.repositories.dispatch_queue import DispatchQueue
from app.repositories.dispatch_repository import DispatchRepository
from app.repositories.order_repository import OrderRepository
from app.repositories.restaurant_repository import RestaurantRepository
from app.repositories.rider_location_repository import RiderLocationRepository
from app.repositories.tracking_repository import TrackingEventRepository
from app.repositories.user_repository import UserRepository
from app.services.delay_classifier import DelayClassifier, DelayClassifierConfig
from app.services.eta_service import EtaService
from app.services.support_tools import SupportToolExecutor
from app.services.tracking_hub import OrderTrackingHub
from app.services.tracking_service import OrderTrackingPublisher, OrderTrackingService
from app.workers.dispatch_worker import DispatchWorker


def _sign_webhook(raw_body: bytes, secret: str) -> dict[str, str]:
    ts = int(time.time())
    sig = compute_webhook_signature(timestamp=ts, raw_body=raw_body, secret=secret)
    return {"Content-Type": "application/json", "X-Signature": f"t={ts},v1={sig}"}


def _percentile(values_ms: list[float], pct: float) -> float:
    ordered = sorted(values_ms)
    idx = min(len(ordered) - 1, max(0, int(round((pct / 100.0) * (len(ordered) - 1)))))
    return ordered[idx]


async def test_docs_available_and_eval_hook_disabled_by_default(
    db_client: AsyncClient,
) -> None:
    """Confirm `/docs` serves OpenAPI UI and `POST /api/eval/actors` is disabled by default."""
    docs = await db_client.get("/docs")
    assert docs.status_code == 200
    assert "swagger" in docs.text.lower()

    eval_res = await db_client.post(
        "/api/eval/actors",
        json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 17.4, "lng": 78.5}},
    )
    assert eval_res.status_code == 404
    assert eval_res.json()["error"]["code"] == "EVAL_ACTORS_DISABLED"


async def test_full_end_to_end_order_dispatch_tracking_and_support_lifecycle(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Exercise the entire Phase 1-7 lifecycle end-to-end against real PostgreSQL and Redis."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    # 1. Register customer, restaurant, and rider via public auth API.
    customer_email = f"p8-cust-{uuid4().hex[:8]}@example.com"
    rest_email = f"p8-rest-{uuid4().hex[:8]}@example.com"
    rider_email = f"p8-rider-{uuid4().hex[:8]}@example.com"
    password = "StrongPassword123!"

    reg_cust = await db_client.post(
        "/api/auth/register",
        json={"email": customer_email, "full_name": "P8 Customer", "password": password, "role": "CUSTOMER"},
    )
    reg_rest = await db_client.post(
        "/api/auth/register",
        json={"email": rest_email, "full_name": "P8 Bistro", "password": password, "role": "RESTAURANT"},
    )
    reg_rider = await db_client.post(
        "/api/auth/register",
        json={"email": rider_email, "full_name": "P8 Rider", "password": password, "role": "RIDER"},
    )
    assert reg_cust.status_code == 201 and reg_rest.status_code == 201 and reg_rider.status_code == 201

    customer_id = UUID(reg_cust.json()["id"])
    restaurant_id = UUID(reg_rest.json()["id"])
    rider_id = UUID(reg_rider.json()["id"])

    cust_tok = (await db_client.post("/api/auth/login", json={"email": customer_email, "password": password})).json()["access_token"]
    rest_tok = (await db_client.post("/api/auth/login", json={"email": rest_email, "password": password})).json()["access_token"]
    rider_tok = (await db_client.post("/api/auth/login", json={"email": rider_email, "password": password})).json()["access_token"]
    cust_h = {"Authorization": f"Bearer {cust_tok}"}
    rest_h = {"Authorization": f"Bearer {rest_tok}"}
    rider_h = {"Authorization": f"Bearer {rider_tok}"}

    # Track created users for cleanup via direct SQL delete at end of test.
    try:
        # 2. Create order + idempotent replay.
        idem_key = f"p8-e2e-{uuid4().hex}"
        order_payload = {
            "restaurant_id": str(restaurant_id),
            "total": "499.00",
            "currency": "INR",
            "delivery_address": "100 Jubilee Hills",
            "delivery_latitude": "17.430000",
            "delivery_longitude": "78.410000",
        }
        create_1 = await db_client.post("/api/orders", json=order_payload, headers={**cust_h, "Idempotency-Key": idem_key})
        assert create_1.status_code == 201
        order_id = UUID(create_1.json()["id"])
        create_2 = await db_client.post("/api/orders", json=order_payload, headers={**cust_h, "Idempotency-Key": idem_key})
        assert create_2.status_code == 200
        assert create_2.headers.get("idempotency-replayed") == "true"
        assert UUID(create_2.json()["id"]) == order_id

        # 3. Payment webhook (HMAC-SHA256 t=...,v1=...) marks PAID while leaving PLACED.
        pay_event = {
            "id": f"{test_event_prefix}-{uuid4().hex[:10]}",
            "type": "payment.succeeded",
            "data": {"order_id": str(order_id), "amount": 499.0},
        }
        raw_pay = json.dumps(pay_event, separators=(",", ":")).encode("utf-8")
        pay_headers = _sign_webhook(raw_pay, webhook_secret)
        pay_res = await db_client.post("/api/payments/webhook", content=raw_pay, headers=pay_headers)
        assert pay_res.status_code == 200 and pay_res.json()["payment_status"] == "PAID"
        assert pay_res.json()["order_status"] == "PLACED"
        # Duplicate delivery is idempotent.
        pay_dup = await db_client.post("/api/payments/webhook", content=raw_pay, headers=pay_headers)
        assert pay_dup.status_code == 200 and pay_dup.json()["duplicate"] is True

        # 4. Restaurant configures pickup coordinates, accepts, and marks READY.
        loc_res = await db_client.put(
            f"/api/restaurants/{restaurant_id}/location",
            json={"lat": "17.385000", "lng": "78.486000", "address": "Bistro Road 1"},
            headers=rest_h,
        )
        assert loc_res.status_code == 200
        assert (await db_client.post(f"/api/orders/{order_id}/status", json={"status": "ACCEPTED"}, headers=rest_h)).status_code == 200
        assert (await db_client.post(f"/api/orders/{order_id}/status", json={"status": "READY"}, headers=rest_h)).status_code == 200

        # 5. Rider reports live location, worker dispatches offer, rider checks bounded offers API & accepts.
        assert (
            await db_client.post(f"/api/riders/{rider_id}/location", json={"lat": 17.386, "lng": 78.487}, headers=rider_h)
        ).status_code == 200
        worker = DispatchWorker(
            session_factory=db_session_factory,
            redis_client=db_redis_client,
            settings=db_settings,
        )
        await worker.run_once(block_ms=100)

        # Verify bounded pagination parameters and `{"offers": [...]}` wrapper on GET /api/riders/{id}/offers.
        assert (await db_client.get(f"/api/riders/{rider_id}/offers?limit=500", headers=rider_h)).status_code == 422
        assert (await db_client.get(f"/api/riders/{rider_id}/offers?offset=1", headers=rider_h)).json() == {"offers": []}
        offers_body = (await db_client.get(f"/api/riders/{rider_id}/offers?limit=10&offset=0", headers=rider_h)).json()
        assert isinstance(offers_body, dict) and set(offers_body.keys()) == {"offers"}
        offers = offers_body["offers"]
        assert len(offers) == 1 and set(offers[0].keys()) == {"offer_id", "order_id"}
        offer_id = offers[0]["offer_id"]

        acc = await db_client.post(f"/api/riders/{rider_id}/offers/{offer_id}/accept", headers=rider_h)
        assert acc.status_code == 200
        assert acc.json()["order_status"] == "READY"
        assert acc.json()["assigned_rider_id"] == str(rider_id)

        # 6. Subscribe to live tracking stream, publish GPS + PICKED_UP + DELIVERED, assert updates.
        tracking_repo = TrackingEventRepository(db_redis_client, key_prefix=db_settings.redis_key_prefix)
        hub = OrderTrackingHub(redis_client=db_redis_client, channel=tracking_repo.pubsub_channel)
        queue = await hub.subscribe(order_id)
        try:
            assert (
                await db_client.post(f"/api/riders/{rider_id}/location", json={"lat": 17.400, "lng": 78.460}, headers=rider_h)
            ).status_code == 200
            msg = await asyncio.wait_for(queue.get(), timeout=3.0)
            assert msg.kind == "event" and msg.event is not None
            ev_data = json.loads(msg.event.payload_json)
            assert ev_data["order_id"] == str(order_id)
            assert ev_data["eta_minutes"] is not None
            assert ev_data["eta_basis"] == "haversine_straight_line"

            assert (await db_client.post(f"/api/orders/{order_id}/status", json={"status": "PICKED_UP"}, headers=rider_h)).status_code == 200
            assert (await db_client.post(f"/api/orders/{order_id}/status", json={"status": "DELIVERED"}, headers=rider_h)).status_code == 200
        finally:
            await hub.unsubscribe(order_id, queue)
            await hub.close()

        # 7. AI customer support reads completed order safely with no rider PII leakage.
        sup = await db_client.post(
            "/api/support/chat",
            json={"message": f"Where is my order {order_id} and what is my payment status?"},
            headers=cust_h,
        )
        assert sup.status_code == 200
        sup_body = sup.json()
        assert "DELIVERED" in sup_body["answer"]
        assert "PAID" in sup_body["answer"]
        assert rider_email not in sup_body["answer"]
        assert str(rider_id) not in sup_body["answer"]
        assert "minutes" not in sup_body["answer"].lower()
    finally:
        # Clean up registered users and cascading/dependent records in FK order.
        from sqlalchemy import delete
        from app.models.dispatch import DispatchJob, RiderOffer
        from app.models.payment_webhook_event import PaymentWebhookEvent
        from app.models.order import Order
        from app.models.user import User

        async with db_session_factory() as session:
            order_ids_res = await session.execute(
                Order.__table__.select().with_only_columns(Order.id).where(Order.customer_id == customer_id)
            )
            created_order_ids = [r[0] for r in order_ids_res.all()]
            if created_order_ids:
                await session.execute(delete(PaymentWebhookEvent).where(PaymentWebhookEvent.order_id.in_(created_order_ids)))
                await session.execute(delete(RiderOffer).where(RiderOffer.order_id.in_(created_order_ids)))
                await session.execute(delete(DispatchJob).where(DispatchJob.order_id.in_(created_order_ids)))
                await session.execute(delete(Order).where(Order.id.in_(created_order_ids)))
            await session.execute(delete(User).where(User.id.in_([customer_id, restaurant_id, rider_id])))
            await session.commit()


async def test_support_get_customer_orders_batches_restaurants_and_no_n_plus_one(
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    db_redis_client: Redis | None,
    db_settings: Settings,
) -> None:
    """Confirm `get_customer_orders` batches restaurant lookups instead of issuing N+1 queries."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="p8-n1-c")
    restaurants = [
        await create_test_user(role=UserRole.RESTAURANT, label=f"p8-n1-r{i}")
        for i in range(5)
    ]
    async with db_session_factory() as session:
        for idx, rest in enumerate(restaurants):
            await OrderRepository(session).insert_order_idempotent(
                customer_id=customer.id,
                restaurant_id=rest.id,
                total=Decimal("100.00") + idx,
                currency="INR",
                delivery_address="Test Address",
                delivery_latitude=Decimal("17.400000"),
                delivery_longitude=Decimal("78.500000"),
                idempotency_key=f"p8-n1-{idx}-{uuid4().hex}",
                request_fingerprint="c" * 64,
            )
        await session.commit()

    async with db_session_factory() as session:
        select_count = 0
        sync_conn = await session.connection()

        def _count_sql(_conn, _cursor, statement: str, _params, _ctx, _many) -> None:
            nonlocal select_count
            if statement.lstrip().upper().startswith("SELECT"):
                select_count += 1

        event.listen(sync_conn.sync_engine, "before_cursor_execute", _count_sql)
        try:
            executor = SupportToolExecutor(
                actor=customer,
                session=session,
                orders=OrderRepository(session),
                users=UserRepository(session),
                restaurants=RestaurantRepository(session),
                dispatch_jobs=DispatchRepository(session),
                locations=RiderLocationRepository(db_redis_client, key_prefix=db_settings.redis_key_prefix),
                tracking_repo=TrackingEventRepository(db_redis_client, key_prefix=db_settings.redis_key_prefix),
                eta_service=EtaService(),
                delay_classifier=DelayClassifier(DelayClassifierConfig()),
                settings=db_settings,
            )
            res = await executor.execute(name="get_customer_orders", raw_arguments={"limit": 10})
            assert res.ok
            items = json.loads(res.payload_json)
            assert len(items) == 5
            # Expect exactly 2 SELECTs (orders + batched restaurants), not 1 + 5 = 6.
            assert select_count == 2
        finally:
            event.remove(sync_conn.sync_engine, "before_cursor_execute", _count_sql)


async def test_cancel_missing_location_job_and_bounded_dispatch_stream_maxlen(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Cancelling a MISSING_RESTAURANT_LOCATION order cancels its job; stream MAXLEN bounds Redis memory."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="p8-ml-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="p8-ml-r")
    cust_h = auth_headers(customer.id, customer.role)
    rest_h = auth_headers(restaurant.id, restaurant.role)

    order_res = await db_client.post(
        "/api/orders",
        json={
            "restaurant_id": str(restaurant.id),
            "total": "210.00",
            "currency": "INR",
            "delivery_address": "No Coords Ave",
            "delivery_latitude": "17.400000",
            "delivery_longitude": "78.500000",
        },
        headers={**cust_h, "Idempotency-Key": f"p8-ml-{uuid4().hex}"},
    )
    order_id = UUID(order_res.json()["id"])
    pay_raw = json.dumps(
        {
            "id": f"{test_event_prefix}-{uuid4().hex[:10]}",
            "type": "payment.succeeded",
            "data": {"order_id": str(order_id), "amount": 210.0},
        },
        separators=(",", ":"),
    ).encode("utf-8")
    assert (await db_client.post("/api/payments/webhook", content=pay_raw, headers=_sign_webhook(pay_raw, webhook_secret))).status_code == 200
    assert (await db_client.post(f"/api/orders/{order_id}/status", json={"status": "ACCEPTED"}, headers=rest_h)).status_code == 200
    assert (await db_client.post(f"/api/orders/{order_id}/status", json={"status": "READY"}, headers=rest_h)).status_code == 200

    worker = DispatchWorker(session_factory=db_session_factory, redis_client=db_redis_client, settings=db_settings)
    await worker.run_once(block_ms=100)
    async with db_session_factory() as session:
        job_before = await DispatchRepository(session).get_by_order_id(order_id)
        assert job_before is not None and job_before.status == DispatchJobStatus.MISSING_RESTAURANT_LOCATION

    cancel_res = await db_client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED", "reason": "Kitchen closed"},
        headers=rest_h,
    )
    assert cancel_res.status_code == 200
    async with db_session_factory() as session:
        job_after = await DispatchRepository(session).get_by_order_id(order_id)
        assert job_after is not None and job_after.status == DispatchJobStatus.CANCELLED

    # Verify bounded Redis Stream MAXLEN ~ trims entries cleanly.
    bounded_queue = DispatchQueue(
        db_redis_client,
        key_prefix=f"{db_settings.redis_key_prefix}-maxlen",
        stream_maxlen=100,
    )
    try:
        for _ in range(250):
            await bounded_queue.publish(dispatch_job_id=uuid4(), order_id=uuid4())
        stream_len = await db_redis_client.xlen(bounded_queue.stream_key)
        assert stream_len < 250
    finally:
        await db_redis_client.delete(bounded_queue.stream_key)


async def test_phase8_measured_local_latencies(
    db_client: AsyncClient,
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
) -> None:
    """Measure real local single-machine latencies for order create, rider GEO writes, and GEORADIUS."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="p8-bm-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="p8-bm-r")
    rider = await create_test_user(role=UserRole.RIDER, label="p8-bm-rd")
    cust_h = auth_headers(customer.id, customer.role)
    rider_h = auth_headers(rider.id, rider.role)

    order_ms: list[float] = []
    for i in range(25):
        t0 = time.perf_counter()
        res = await db_client.post(
            "/api/orders",
            json={
                "restaurant_id": str(restaurant.id),
                "total": "199.00",
                "currency": "INR",
                "delivery_address": f"Bench Lane {i}",
                "delivery_latitude": "17.410000",
                "delivery_longitude": "78.490000",
            },
            headers={**cust_h, "Idempotency-Key": f"p8-bm-{i}-{uuid4().hex}"},
        )
        order_ms.append((time.perf_counter() - t0) * 1000.0)
        assert res.status_code == 201

    loc_ms: list[float] = []
    for i in range(25):
        t0 = time.perf_counter()
        res = await db_client.post(
            f"/api/riders/{rider.id}/location",
            json={"lat": 17.385 + (i * 0.0001), "lng": 78.486 + (i * 0.0001)},
            headers=rider_h,
        )
        loc_ms.append((time.perf_counter() - t0) * 1000.0)
        assert res.status_code == 200

    loc_repo = RiderLocationRepository(db_redis_client, key_prefix=db_settings.redis_key_prefix)
    now_epoch = time.time()
    geo_ms: list[float] = []
    for _ in range(25):
        t0 = time.perf_counter()
        found = await loc_repo.find_nearby_fresh_riders(
            lat=17.385,
            lng=78.486,
            radius_km=5.0,
            now_epoch=now_epoch,
            freshness_seconds=60,
        )
        geo_ms.append((time.perf_counter() - t0) * 1000.0)
        assert len(found) >= 1

    print(
        f"MEASURED_BENCHMARK order_create p50={statistics.median(order_ms):.2f}ms "
        f"p95={_percentile(order_ms, 95):.2f}ms | "
        f"rider_loc p50={statistics.median(loc_ms):.2f}ms "
        f"p95={_percentile(loc_ms, 95):.2f}ms | "
        f"georadius p50={statistics.median(geo_ms):.2f}ms "
        f"p95={_percentile(geo_ms, 95):.2f}ms"
    )
