"""Real PostgreSQL + Redis integration tests for Phase 6 SSE live order tracking."""

import asyncio
from contextlib import suppress
from dataclasses import dataclass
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
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.security import create_access_token
from app.core.webhook_signature import compute_webhook_signature
from app.models.order import Order, OrderStatus
from app.models.user import UserRole
from app.repositories.dispatch_queue import DispatchQueue
from app.repositories.dispatch_repository import DispatchRepository, OfferRepository
from app.repositories.order_repository import OrderRepository
from app.repositories.restaurant_repository import RestaurantRepository
from app.repositories.rider_location_repository import RiderLocationRepository
from app.repositories.rider_repository import RiderRepository
from app.repositories.tracking_repository import TrackingEventRepository
from app.services.dispatch_service import DispatchService
from app.services.tracking_hub import OrderTrackingHub
from app.workers.dispatch_worker import DispatchWorker


@dataclass(frozen=True, slots=True)
class ParsedSseEvent:
    """Single parsed SSE frame received over the ASGI stream."""

    event_id: str | None
    event_name: str
    data: dict[str, object]


def _parse_sse_chunk(raw_chunk: str) -> list[ParsedSseEvent]:
    events: list[ParsedSseEvent] = []
    for block in raw_chunk.split("\n\n"):
        if not block.strip():
            continue
        event_id: str | None = None
        event_name = "message"
        data_lines: list[str] = []
        for line in block.splitlines():
            if line.startswith("id:"):
                event_id = line[3:].strip()
            elif line.startswith("event:"):
                event_name = line[6:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].strip())
        if data_lines:
            events.append(
                ParsedSseEvent(
                    event_id=event_id,
                    event_name=event_name,
                    data=json.loads("".join(data_lines)),
                )
            )
    return events


class LiveAsgiSseClient:
    """Drives a FastAPI ASGI SSE route chunk-by-chunk with real disconnect signaling."""

    def __init__(
        self,
        app: FastAPI,
        *,
        path: str,
        headers: dict[str, str] | None = None,
    ) -> None:
        self._app = app
        self._path = path
        self._headers = [
            (k.lower().encode("latin-1"), v.encode("latin-1"))
            for k, v in (headers or {}).items()
        ]
        self._events: asyncio.Queue[ParsedSseEvent] = asyncio.Queue()
        self._buffer = ""
        self._disconnected = asyncio.Event()
        self._started = asyncio.Event()
        self._done = asyncio.Event()
        self.status_code: int | None = None
        self.response_headers: dict[str, str] = {}
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": self._path,
            "raw_path": self._path.encode("ascii"),
            "query_string": b"",
            "headers": self._headers,
            "client": ("127.0.0.1", 12345),
            "server": ("testserver", 80),
        }

        async def _receive() -> dict[str, object]:
            await self._disconnected.wait()
            return {"type": "http.disconnect"}

        async def _send(message: dict[str, object]) -> None:
            msg_type = message["type"]
            if msg_type == "http.response.start":
                self.status_code = int(message["status"])  # type: ignore[arg-type]
                raw_headers = message.get("headers", [])
                self.response_headers = {
                    k.decode("latin-1").lower(): v.decode("latin-1")
                    for k, v in raw_headers  # type: ignore[attr-defined]
                }
                self._started.set()
            elif msg_type == "http.response.body":
                body = message.get("body", b"")
                if body:
                    self._buffer += body.decode("utf-8")  # type: ignore[attr-defined]
                    while "\n\n" in self._buffer:
                        block, self._buffer = self._buffer.split("\n\n", 1)
                        for parsed in _parse_sse_chunk(block + "\n\n"):
                            await self._events.put(parsed)
                if not message.get("more_body", False):
                    self._done.set()

        self._task = asyncio.create_task(self._app(scope, _receive, _send))
        await asyncio.wait_for(self._started.wait(), timeout=5.0)

    async def next_event(self, *, timeout: float = 5.0) -> ParsedSseEvent:
        return await asyncio.wait_for(self._events.get(), timeout=timeout)

    async def next_non_heartbeat(self, *, timeout: float = 5.0) -> ParsedSseEvent:
        deadline = time.monotonic() + timeout
        while True:
            remaining = max(0.05, deadline - time.monotonic())
            ev = await self.next_event(timeout=remaining)
            if ev.event_name != "heartbeat":
                return ev

    async def wait_closed(self, *, timeout: float = 5.0) -> None:
        await asyncio.wait_for(self._done.wait(), timeout=timeout)

    async def close(self) -> None:
        self._disconnected.set()
        if self._task is not None and not self._task.done():
            try:
                await asyncio.wait_for(self._task, timeout=3.0)
            except TimeoutError:
                self._task.cancel()
                with suppress(asyncio.CancelledError):
                    await self._task


def _sign_webhook(raw_body: bytes, secret: str) -> dict[str, str]:
    ts = int(time.time())
    sig = compute_webhook_signature(timestamp=ts, raw_body=raw_body, secret=secret)
    return {"Content-Type": "application/json", "X-Signature": f"t={ts},v1={sig}"}


async def _create_order(
    client: AsyncClient,
    *,
    customer_headers: dict[str, str],
    restaurant_id: UUID,
    delivery_lat: str = "17.420000",
    delivery_lng: str = "78.520000",
    total: str = "250.00",
) -> UUID:
    res = await client.post(
        "/api/orders",
        json={
            "restaurant_id": str(restaurant_id),
            "total": total,
            "currency": "INR",
            "delivery_address": "Customer Address Secret 99",
            "delivery_latitude": delivery_lat,
            "delivery_longitude": delivery_lng,
        },
        headers={**customer_headers, "Idempotency-Key": f"trk-{uuid4().hex}"},
    )
    assert res.status_code == 201
    return UUID(res.json()["id"])


async def _pay_and_ready_order(
    client: AsyncClient,
    *,
    order_id: UUID,
    restaurant_headers: dict[str, str],
    webhook_secret: str,
    event_prefix: str,
    total: float = 250.0,
) -> None:
    pay_body = json.dumps(
        {
            "id": f"{event_prefix}-{uuid4().hex[:10]}",
            "type": "payment.succeeded",
            "data": {"order_id": str(order_id), "amount": total},
        },
        separators=(",", ":"),
    ).encode("utf-8")
    pay = await client.post(
        "/api/payments/webhook",
        content=pay_body,
        headers=_sign_webhook(pay_body, webhook_secret),
    )
    assert pay.status_code == 200
    for target in ("ACCEPTED", "READY"):
        step = await client.post(
            f"/api/orders/{order_id}/status",
            json={"status": target},
            headers=restaurant_headers,
        )
        assert step.status_code == 200


async def _dispatch_and_accept(
    client: AsyncClient,
    *,
    db_session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    settings: Settings,
    order_id: UUID,
    rider_id: UUID,
    rider_headers: dict[str, str],
) -> None:
    worker = DispatchWorker(
        session_factory=db_session_factory,
        redis_client=redis_client,
        settings=settings,
    )
    await worker.run_once(block_ms=100)
    offers = (
        await client.get(f"/api/riders/{rider_id}/offers", headers=rider_headers)
    ).json()
    offer = next(o for o in offers if o["order_id"] == str(order_id) and o["status"] == "PENDING")
    acc = await client.post(
        f"/api/riders/{rider_id}/offers/{offer['offer_id']}/accept",
        headers=rider_headers,
    )
    assert acc.status_code == 200


async def test_tracking_auth_rbac_404_and_no_pii(
    db_app: FastAPI,
    db_client: AsyncClient,
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
) -> None:
    """Enforce JWT auth, CUSTOMER self-only (404 on others), ADMIN access, and zero PII."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    owner = await create_test_user(role=UserRole.CUSTOMER, label="t-own")
    other_customer = await create_test_user(role=UserRole.CUSTOMER, label="t-oth")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="t-res",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    rider = await create_test_user(role=UserRole.RIDER, label="t-rid")
    admin = await create_test_user(role=UserRole.ADMIN, label="t-adm")

    order_id = await _create_order(
        db_client,
        customer_headers=auth_headers(owner.id, owner.role),
        restaurant_id=restaurant.id,
    )

    assert (await db_client.get(f"/api/orders/{order_id}/track")).status_code == 401
    assert (
        await db_client.get(
            f"/api/orders/{order_id}/track",
            headers=auth_headers(rider.id, rider.role),
        )
    ).status_code == 403
    assert (
        await db_client.get(
            f"/api/orders/{order_id}/track",
            headers=auth_headers(restaurant.id, restaurant.role),
        )
    ).status_code == 403
    assert (
        await db_client.get(
            f"/api/orders/{order_id}/track",
            headers=auth_headers(other_customer.id, other_customer.role),
        )
    ).status_code == 404
    assert (
        await db_client.get(
            f"/api/orders/{uuid4()}/track",
            headers=auth_headers(admin.id, admin.role),
        )
    ).status_code == 404

    for actor in (owner, admin):
        stream = LiveAsgiSseClient(
            db_app,
            path=f"/api/orders/{order_id}/track",
            headers=auth_headers(actor.id, actor.role),
        )
        await stream.start()
        try:
            assert stream.status_code == 200
            assert stream.response_headers["content-type"].startswith("text/event-stream")
            snap = await stream.next_event()
            assert snap.event_name == "snapshot"
            assert snap.data["order_id"] == str(order_id)
            assert snap.data["order_status"] == "PLACED"
            assert snap.data["tracking_status"] == "AWAITING_RESTAURANT"
            assert snap.data["rider_location"] is None
            assert snap.data["eta_minutes"] is None
            # Confirm customer-safe payload omits PII and internal identifiers.
            forbidden_keys = {
                "email", "phone", "password_hash", "customer_id",
                "assigned_rider_id", "rider_id", "dispatch_job_id",
                "delivery_address", "payment_status",
            }
            assert forbidden_keys.isdisjoint(snap.data.keys())
        finally:
            await stream.close()


async def test_sse_live_lifecycle_heartbeats_multi_subscriber_and_cleanup(
    db_app: FastAPI,
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Stream snapshot, status/assignment/GPS/ETA/heartbeat/completion across 2 shared subscribers."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    fast_settings = db_settings.model_copy(update={"tracking_heartbeat_seconds": 0.15})
    db_app.state.settings = fast_settings

    customer = await create_test_user(role=UserRole.CUSTOMER, label="sl-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="sl-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    rider = await create_test_user(role=UserRole.RIDER, label="sl-d")
    admin = await create_test_user(role=UserRole.ADMIN, label="sl-a")

    order_id = await _create_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_id=restaurant.id,
        delivery_lat="17.420000",
        delivery_lng="78.520000",
    )

    cust_stream = LiveAsgiSseClient(
        db_app,
        path=f"/api/orders/{order_id}/track",
        headers=auth_headers(customer.id, customer.role),
    )
    admin_stream = LiveAsgiSseClient(
        db_app,
        path=f"/api/orders/{order_id}/track",
        headers=auth_headers(admin.id, admin.role),
    )
    await cust_stream.start()
    await admin_stream.start()
    try:
        hub: OrderTrackingHub = db_app.state.tracking_hub
        assert hub.subscriber_count == 2
        assert hub.has_active_listener is True

        snap = await cust_stream.next_event()
        assert snap.event_name == "snapshot"
        assert (await admin_stream.next_event()).event_name == "snapshot"

        # Idle heartbeat emitted with no id cursor.
        hb = await cust_stream.next_event(timeout=2.0)
        assert hb.event_name == "heartbeat"
        assert hb.event_id is None
        assert hb.data["order_id"] == str(order_id)

        # Seed rider location near restaurant before assignment.
        rider_headers = auth_headers(rider.id, rider.role)
        assert (
            await db_client.post(
                f"/api/riders/{rider.id}/location",
                json={"lat": 17.3800, "lng": 78.4800},
                headers=rider_headers,
            )
        ).status_code == 200

        await _pay_and_ready_order(
            db_client,
            order_id=order_id,
            restaurant_headers=auth_headers(restaurant.id, restaurant.role),
            webhook_secret=webhook_secret,
            event_prefix=test_event_prefix,
        )
        ev_acc = await cust_stream.next_non_heartbeat()
        assert ev_acc.event_name == "order.status_updated"
        assert ev_acc.data["order_status"] == "ACCEPTED"
        assert ev_acc.data["tracking_status"] == "PREPARING"

        ev_ready = await cust_stream.next_non_heartbeat()
        assert ev_ready.event_name == "order.status_updated"
        assert ev_ready.data["order_status"] == "READY"

        await _dispatch_and_accept(
            db_client,
            db_session_factory=db_session_factory,
            redis_client=db_redis_client,
            settings=fast_settings,
            order_id=order_id,
            rider_id=rider.id,
            rider_headers=rider_headers,
        )
        ev_assigned = await cust_stream.next_non_heartbeat()
        assert ev_assigned.event_name == "rider.assigned"
        assert ev_assigned.data["tracking_status"] == "EN_ROUTE_TO_PICKUP"
        assert ev_assigned.data["eta_minutes"] is not None
        assert ev_assigned.data["eta_basis"] == "haversine_straight_line"
        pre_pickup_eta = float(ev_assigned.data["eta_minutes"])  # type: ignore[arg-type]

        # Move rider closer to restaurant -> rider.location_updated delivered to BOTH streams.
        assert (
            await db_client.post(
                f"/api/riders/{rider.id}/location",
                json={"lat": 17.3845, "lng": 78.4855},
                headers=rider_headers,
            )
        ).status_code == 200
        ev_loc_c = await cust_stream.next_non_heartbeat()
        assert ev_loc_c.event_name == "rider.location_updated"
        assert ev_loc_c.data["rider_location"] == {"lat": 17.3845, "lng": 78.4855}
        assert ev_loc_c.data["location_timestamp"] is not None
        assert float(ev_loc_c.data["eta_minutes"]) < pre_pickup_eta  # type: ignore[arg-type]

        # Admin subscriber receives the same live stream events independently.
        admin_seen_names: list[str] = []
        for _ in range(4):
            admin_seen_names.append((await admin_stream.next_non_heartbeat()).event_name)
        assert "rider.assigned" in admin_seen_names
        assert "rider.location_updated" in admin_seen_names

        # PICKED_UP transitions tracking_status -> OUT_FOR_DELIVERY.
        assert (
            await db_client.post(
                f"/api/orders/{order_id}/status",
                json={"status": "PICKED_UP"},
                headers=rider_headers,
            )
        ).status_code == 200
        ev_pickup = await cust_stream.next_non_heartbeat()
        assert ev_pickup.event_name == "order.status_updated"
        assert ev_pickup.data["order_status"] == "PICKED_UP"
        assert ev_pickup.data["tracking_status"] == "OUT_FOR_DELIVERY"

        # DELIVERED emits order.completed with eta_minutes=None and closes both streams cleanly.
        assert (
            await db_client.post(
                f"/api/orders/{order_id}/status",
                json={"status": "DELIVERED"},
                headers=rider_headers,
            )
        ).status_code == 200
        ev_done = await cust_stream.next_non_heartbeat()
        assert ev_done.event_name == "order.completed"
        assert ev_done.data["order_status"] == "DELIVERED"
        assert ev_done.data["eta_minutes"] is None
        assert ev_done.data["rider_location"] is None

        await cust_stream.wait_closed()
        await admin_stream.wait_closed()
    finally:
        await cust_stream.close()
        await admin_stream.close()

    hub = db_app.state.tracking_hub
    assert hub.subscriber_count == 0
    assert hub.has_active_listener is False


async def test_sse_disconnect_cleanup_and_last_event_id_reconnect(
    db_app: FastAPI,
    db_client: AsyncClient,
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Verify disconnect cleanup, exact Last-Event-ID replay, trimmed cursor resync, and malformed IDs."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="rc-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="rc-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    cust_headers = auth_headers(customer.id, customer.role)
    order_id = await _create_order(
        db_client,
        customer_headers=cust_headers,
        restaurant_id=restaurant.id,
    )

    # First connection disconnects cleanly -> hub subscriber & listener drop to zero.
    s1 = LiveAsgiSseClient(db_app, path=f"/api/orders/{order_id}/track", headers=cust_headers)
    await s1.start()
    snap1 = await s1.next_event()
    assert snap1.event_name == "snapshot"
    await s1.close()

    hub: OrderTrackingHub = db_app.state.tracking_hub
    assert hub.subscriber_count == 0
    assert hub.has_active_listener is False

    # Emit 2 events while disconnected.
    await _pay_and_ready_order(
        db_client,
        order_id=order_id,
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )
    tracking_repo = TrackingEventRepository(
        db_redis_client,
        key_prefix=db_settings.redis_key_prefix,
    )
    all_events, _ = await tracking_repo.read_events_after(
        order_id=order_id,
        last_event_id="0-0",
        limit=20,
    )
    assert len(all_events) == 2
    first_event_id = all_events[0].event_id
    second_event_id = all_events[1].event_id

    # Reconnect with first_event_id -> receives ONLY the second event (no duplicate first).
    s2 = LiveAsgiSseClient(
        db_app,
        path=f"/api/orders/{order_id}/track",
        headers={**cust_headers, "Last-Event-ID": first_event_id},
    )
    await s2.start()
    try:
        replayed = await s2.next_event()
        assert replayed.event_id == second_event_id
        assert replayed.data["order_status"] == "READY"
    finally:
        await s2.close()

    # Reconnect with stale cursor predating retained history -> receives fresh snapshot resync.
    s3 = LiveAsgiSseClient(
        db_app,
        path=f"/api/orders/{order_id}/track",
        headers={**cust_headers, "Last-Event-ID": "1-0"},
    )
    await s3.start()
    try:
        resync_snap = await s3.next_event()
        assert resync_snap.event_name == "snapshot"
        assert resync_snap.data["order_status"] == "READY"
    finally:
        await s3.close()

    # Malformed Last-Event-ID safely falls back to snapshot.
    s4 = LiveAsgiSseClient(
        db_app,
        path=f"/api/orders/{order_id}/track",
        headers={**cust_headers, "Last-Event-ID": "not-a-valid-cursor"},
    )
    await s4.start()
    try:
        bad_snap = await s4.next_event()
        assert bad_snap.event_name == "snapshot"
        assert bad_snap.data["order_status"] == "READY"
    finally:
        await s4.close()

    # Cancel order, then reconnect with latest cursor -> receives CANCELLED and closes.
    assert (
        await db_client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "CANCELLED", "reason": "Customer requested"},
            headers=auth_headers(restaurant.id, restaurant.role),
        )
    ).status_code == 200
    s5 = LiveAsgiSseClient(
        db_app,
        path=f"/api/orders/{order_id}/track",
        headers={**cust_headers, "Last-Event-ID": second_event_id},
    )
    await s5.start()
    try:
        cancel_ev = await s5.next_event()
        assert cancel_ev.event_name == "snapshot"
        assert cancel_ev.data["order_status"] == "CANCELLED"
        assert cancel_ev.data["rider_location"] is None
        assert cancel_ev.data["eta_minutes"] is None
        await s5.wait_closed()
    finally:
        await s5.close()


async def test_multi_order_rider_out_of_order_isolation_and_no_db_write(
    db_app: FastAPI,
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """One rider updates 2 assigned orders, skips unrelated order, drops older timestamps, zero DB writes."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    fast_settings = db_settings.model_copy(update={"tracking_heartbeat_seconds": 0.2})
    db_app.state.settings = fast_settings

    customer = await create_test_user(role=UserRole.CUSTOMER, label="mo-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="mo-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    rider = await create_test_user(role=UserRole.RIDER, label="mo-d", capacity=2)
    cust_headers = auth_headers(customer.id, customer.role)
    rest_headers = auth_headers(restaurant.id, restaurant.role)
    rider_headers = auth_headers(rider.id, rider.role)

    order_a = await _create_order(db_client, customer_headers=cust_headers, restaurant_id=restaurant.id)
    order_b = await _create_order(db_client, customer_headers=cust_headers, restaurant_id=restaurant.id)
    order_c = await _create_order(db_client, customer_headers=cust_headers, restaurant_id=restaurant.id)

    await _pay_and_ready_order(db_client, order_id=order_a, restaurant_headers=rest_headers, webhook_secret=webhook_secret, event_prefix=test_event_prefix)
    await _pay_and_ready_order(db_client, order_id=order_b, restaurant_headers=rest_headers, webhook_secret=webhook_secret, event_prefix=test_event_prefix)

    # Seed rider location and assign BOTH order_a and order_b to rider (order_c unassigned).
    now = datetime.now(tz=timezone.utc)
    loc_repo = RiderLocationRepository(db_redis_client, key_prefix=db_settings.redis_key_prefix)
    await loc_repo.update_location(
        rider_id=rider.id,
        lat=17.3851,
        lng=78.4861,
        recorded_at=now,
        is_available=True,
        capacity=2,
    )
    await _dispatch_and_accept(db_client, db_session_factory=db_session_factory, redis_client=db_redis_client, settings=fast_settings, order_id=order_a, rider_id=rider.id, rider_headers=rider_headers)
    await _dispatch_and_accept(db_client, db_session_factory=db_session_factory, redis_client=db_redis_client, settings=fast_settings, order_id=order_b, rider_id=rider.id, rider_headers=rider_headers)

    sa = LiveAsgiSseClient(db_app, path=f"/api/orders/{order_a}/track", headers=cust_headers)
    sb = LiveAsgiSseClient(db_app, path=f"/api/orders/{order_b}/track", headers=cust_headers)
    sc = LiveAsgiSseClient(db_app, path=f"/api/orders/{order_c}/track", headers=cust_headers)
    await sa.start()
    await sb.start()
    await sc.start()
    try:
        assert (await sa.next_event()).event_name == "snapshot"
        assert (await sb.next_event()).event_name == "snapshot"
        assert (await sc.next_event()).event_name == "snapshot"

        # Capture updated_at before GPS writes (verify no DB writes on routine GPS updates).
        async with db_session_factory() as session:
            before_ts = (
                await session.execute(
                    select(func.max(Order.updated_at)).where(Order.id.in_([order_a, order_b]))
                )
            ).scalar_one()

        # Rapid sequential updates via HTTP.
        assert (await db_client.post(f"/api/riders/{rider.id}/location", json={"lat": 17.3860, "lng": 78.4870}, headers=rider_headers)).status_code == 200
        assert (await db_client.post(f"/api/riders/{rider.id}/location", json={"lat": 17.3870, "lng": 78.4880}, headers=rider_headers)).status_code == 200

        # Out-of-order older timestamp directly at repo layer is rejected (returns False).
        older_stored = await loc_repo.update_location(
            rider_id=rider.id,
            lat=17.3000,
            lng=78.3000,
            recorded_at=now - timedelta(seconds=30),
            is_available=True,
            capacity=2,
        )
        assert older_stored is False

        ev_a1 = await sa.next_non_heartbeat()
        ev_a2 = await sa.next_non_heartbeat()
        ev_b1 = await sb.next_non_heartbeat()
        ev_b2 = await sb.next_non_heartbeat()
        assert [ev_a1.data["rider_location"], ev_a2.data["rider_location"]] == [
            {"lat": 17.386, "lng": 78.487},
            {"lat": 17.387, "lng": 78.488},
        ]
        assert [ev_b1.data["rider_location"], ev_b2.data["rider_location"]] == [
            {"lat": 17.386, "lng": 78.487},
            {"lat": 17.387, "lng": 78.488},
        ]

        # order_c must only receive heartbeats (zero cross-order event leakage).
        c_next = await sc.next_event(timeout=1.0)
        assert c_next.event_name == "heartbeat"

        async with db_session_factory() as session:
            after_ts = (
                await session.execute(
                    select(func.max(Order.updated_at)).where(Order.id.in_([order_a, order_b]))
                )
            ).scalar_one()
        assert after_ts == before_ts
    finally:
        await sa.close()
        await sb.close()
        await sc.close()


async def test_redis_tracking_interruption_resync_bounded_maxlen_and_nonblocking_gps(
    db_app: FastAPI,
    db_client: AsyncClient,
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify resync catch-up, bounded MAXLEN + TTL, and GPS update resilience to tracking failure."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="ri-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="ri-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    rider = await create_test_user(role=UserRole.RIDER, label="ri-d")
    cust_headers = auth_headers(customer.id, customer.role)
    order_id = await _create_order(
        db_client,
        customer_headers=cust_headers,
        restaurant_id=restaurant.id,
    )

    # 1. Bounded Redis Stream MAXLEN (~macro-node trimming in Redis 5.0) and TTL.
    small_repo = TrackingEventRepository(
        db_redis_client,
        key_prefix=db_settings.redis_key_prefix,
        stream_maxlen=10,
        stream_ttl_seconds=3600,
    )
    for idx in range(150):
        await small_repo.append_and_notify(
            order_id=order_id,
            event_name="order.status_updated",
            payload_json=json.dumps(
                {
                    "order_id": str(order_id),
                    "order_status": "ACCEPTED",
                    "tracking_status": "PREPARING",
                    "event_timestamp": datetime.now(tz=timezone.utc).isoformat(),
                    "seq": idx,
                }
            ),
        )
    stream_len = await db_redis_client.xlen(small_repo.order_stream_key(order_id))
    ttl = await db_redis_client.ttl(small_repo.order_stream_key(order_id))
    assert 10 <= stream_len < 150
    assert 0 < ttl <= 3600

    # 2. Resync catches up missed stream events after simulated Redis Pub/Sub interruption.
    order2_id = await _create_order(
        db_client,
        customer_headers=cust_headers,
        restaurant_id=restaurant.id,
    )
    stream = LiveAsgiSseClient(db_app, path=f"/api/orders/{order2_id}/track", headers=cust_headers)
    await stream.start()
    try:
        assert (await stream.next_event()).event_name == "snapshot"
        # Append directly to stream (simulating missed Pub/Sub notification during drop).
        tracking_repo = TrackingEventRepository(
            db_redis_client,
            key_prefix=db_settings.redis_key_prefix,
        )
        raw_payload = json.dumps(
            {
                "order_id": str(order2_id),
                "order_status": "ACCEPTED",
                "tracking_status": "PREPARING",
                "rider_location": None,
                "location_timestamp": None,
                "eta_minutes": None,
                "eta_basis": None,
                "event_timestamp": datetime.now(tz=timezone.utc).isoformat(),
            }
        )
        async with db_redis_client.pipeline(transaction=True) as pipe:
            pipe.xadd(
                tracking_repo.order_stream_key(order2_id),
                {"event": "order.status_updated", "data": raw_payload},
                maxlen=100,
                approximate=True,
            )
            pipe.expire(tracking_repo.order_stream_key(order2_id), 3600)
            await pipe.execute()

        hub: OrderTrackingHub = db_app.state.tracking_hub
        hub._broadcast_resync()
        caught_up = await stream.next_non_heartbeat()
        assert caught_up.event_name == "order.status_updated"
        assert caught_up.data["order_status"] == "ACCEPTED"
    finally:
        await stream.close()

    # 3. Tracking publish failure on an actively assigned order never fails POST /api/riders/{id}/location.
    from sqlalchemy import update
    from app.models.order import OrderStatus
    async with db_app.state.db_session_factory() as session:
        await session.execute(
            update(Order)
            .where(Order.id == order2_id)
            .values(status=OrderStatus.READY, assigned_rider_id=rider.id)
        )
        await session.commit()

    called = False

    async def _fail_append(self, **_kwargs):
        nonlocal called
        called = True
        raise RedisConnectionError("tracking stream down")

    monkeypatch.setattr(TrackingEventRepository, "append_and_notify", _fail_append)
    loc_res = await db_client.post(
        f"/api/riders/{rider.id}/location",
        json={"lat": 17.386, "lng": 78.487},
        headers=auth_headers(rider.id, rider.role),
    )
    assert loc_res.status_code == 200
    assert called is True


async def test_stale_rider_location_invalidation_and_newer_location_wins(
    db_app: FastAPI,
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Emit rider.location_stale once past freshness window, never invalidating a newer Redis point."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    short_settings = db_settings.model_copy(
        update={
            "rider_location_freshness_seconds": 2,
            "tracking_heartbeat_seconds": 0.6,
        }
    )
    db_app.state.settings = short_settings

    customer = await create_test_user(role=UserRole.CUSTOMER, label="st-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="st-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    rider = await create_test_user(role=UserRole.RIDER, label="st-d")
    cust_headers = auth_headers(customer.id, customer.role)
    rider_headers = auth_headers(rider.id, rider.role)

    order_id = await _create_order(
        db_client, customer_headers=cust_headers, restaurant_id=restaurant.id
    )
    await _pay_and_ready_order(
        db_client,
        order_id=order_id,
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )
    assert (
        await db_client.post(
            f"/api/riders/{rider.id}/location",
            json={"lat": 17.3855, "lng": 78.4865},
            headers=rider_headers,
        )
    ).status_code == 200
    await _dispatch_and_accept(
        db_client,
        db_session_factory=db_session_factory,
        redis_client=db_redis_client,
        settings=short_settings,
        order_id=order_id,
        rider_id=rider.id,
        rider_headers=rider_headers,
    )
    # Refresh rider GPS right before subscribing so initial snapshot is comfortably fresh.
    assert (
        await db_client.post(
            f"/api/riders/{rider.id}/location",
            json={"lat": 17.3856, "lng": 78.4866},
            headers=rider_headers,
        )
    ).status_code == 200

    stream = LiveAsgiSseClient(db_app, path=f"/api/orders/{order_id}/track", headers=cust_headers)
    await stream.start()
    try:
        snap = await stream.next_event()
        assert snap.event_name == "snapshot"
        assert snap.data["tracking_status"] == "EN_ROUTE_TO_PICKUP"
        assert snap.data["rider_location"] is not None
        assert snap.data["eta_minutes"] is not None

        # Wait past 2s freshness window without updates -> explicit rider.location_stale once.
        stale_ev = await stream.next_non_heartbeat(timeout=4.0)
        assert stale_ev.event_name == "rider.location_stale"
        assert stale_ev.event_id is None
        assert stale_ev.data["tracking_status"] == "RIDER_ASSIGNED"
        assert stale_ev.data["rider_location"] is None
        assert stale_ev.data["location_timestamp"] is None
        assert stale_ev.data["eta_minutes"] is None
        assert stale_ev.data["eta_basis"] is None

        # Does NOT spam duplicate stale events while still stale (next event is heartbeat).
        next_ev = await stream.next_event(timeout=2.0)
        assert next_ev.event_name == "heartbeat"

        # New GPS update restores live coords + ETA; bypass Pub/Sub with a newer Redis point
        # before expiry to confirm stale check emits snapshot instead of false invalidation.
        assert (
            await db_client.post(
                f"/api/riders/{rider.id}/location",
                json={"lat": 17.3860, "lng": 78.4870},
                headers=rider_headers,
            )
        ).status_code == 200
        live_ev = await stream.next_non_heartbeat(timeout=2.0)
        assert live_ev.event_name == "rider.location_updated"
        assert live_ev.data["tracking_status"] == "EN_ROUTE_TO_PICKUP"
        assert live_ev.data["eta_minutes"] is not None

        await asyncio.sleep(1.0)
        loc_repo = RiderLocationRepository(db_redis_client, key_prefix=db_settings.redis_key_prefix)
        await loc_repo.update_location(
            rider_id=rider.id,
            lat=17.3870,
            lng=78.4880,
            recorded_at=datetime.now(tz=timezone.utc),
            is_available=True,
            capacity=2,
        )
        refreshed = await stream.next_non_heartbeat(timeout=3.5)
        assert refreshed.event_name == "snapshot"
        assert refreshed.data["rider_location"] == {"lat": 17.387, "lng": 78.488}
        assert refreshed.data["eta_minutes"] is not None
    finally:
        await stream.close()


async def test_snapshot_subscription_race_never_loses_events(
    db_app: FastAPI,
    db_client: AsyncClient,
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    webhook_secret: str,
    test_event_prefix: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An event committed between anchor read and DB snapshot read is never silently lost."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    from app.services.tracking_service import OrderTrackingService

    customer = await create_test_user(role=UserRole.CUSTOMER, label="sr-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="sr-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    cust_headers = auth_headers(customer.id, customer.role)
    order_id = await _create_order(
        db_client, customer_headers=cust_headers, restaurant_id=restaurant.id
    )
    pay_body = json.dumps(
        {
            "id": f"{test_event_prefix}-{uuid4().hex[:10]}",
            "type": "payment.succeeded",
            "data": {"order_id": str(order_id), "amount": 250.0},
        },
        separators=(",", ":"),
    ).encode("utf-8")
    assert (
        await db_client.post(
            "/api/payments/webhook",
            content=pay_body,
            headers=_sign_webhook(pay_body, webhook_secret),
        )
    ).status_code == 200

    entered_snapshot = asyncio.Event()
    allow_snapshot = asyncio.Event()
    orig_load = OrderTrackingService._load_snapshot_payload

    async def _paused_load(self, oid: UUID):
        if oid == order_id and not entered_snapshot.is_set():
            entered_snapshot.set()
            await allow_snapshot.wait()
        return await orig_load(self, oid)

    monkeypatch.setattr(OrderTrackingService, "_load_snapshot_payload", _paused_load)

    stream = LiveAsgiSseClient(db_app, path=f"/api/orders/{order_id}/track", headers=cust_headers)
    start_task = asyncio.create_task(stream.start())
    await asyncio.wait_for(entered_snapshot.wait(), timeout=5.0)

    # Commit ACCEPTED while snapshot read is paused (after subscribe & anchor_id read).
    assert (
        await db_client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=auth_headers(restaurant.id, restaurant.role),
        )
    ).status_code == 200
    allow_snapshot.set()
    await start_task
    try:
        ev1 = await stream.next_non_heartbeat()
        ev2 = await stream.next_non_heartbeat()
        assert ev1.event_name == "snapshot"
        assert ev2.event_name == "order.status_updated"
        assert ev2.data["order_status"] == "ACCEPTED"
    finally:
        await stream.close()


async def test_last_event_id_validation_expired_stream_and_stale_replay_sanitization(
    db_app: FastAPI,
    db_client: AsyncClient,
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Block oversized cursors, resync expired stream keys, and strip stale replayed GPS/ETA."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="lv-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="lv-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    cust_headers = auth_headers(customer.id, customer.role)
    order_id = await _create_order(
        db_client, customer_headers=cust_headers, restaurant_id=restaurant.id
    )
    await _pay_and_ready_order(
        db_client,
        order_id=order_id,
        restaurant_headers=auth_headers(restaurant.id, restaurant.role),
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )

    # 1. Oversized numeric Last-Event-ID (>4300 digits) never causes 500; falls back to snapshot.
    huge_cursor = ("9" * 10_000) + "-0"
    s_huge = LiveAsgiSseClient(
        db_app,
        path=f"/api/orders/{order_id}/track",
        headers={**cust_headers, "Last-Event-ID": huge_cursor},
    )
    await s_huge.start()
    try:
        assert s_huge.status_code == 200
        ev = await s_huge.next_event()
        assert ev.event_name == "snapshot"
        assert ev.data["order_status"] == "READY"
    finally:
        await s_huge.close()

    # 2. Expired/deleted stream key forces fresh snapshot resync instead of silent empty replay.
    tracking_repo = TrackingEventRepository(
        db_redis_client, key_prefix=db_settings.redis_key_prefix
    )
    await db_redis_client.delete(tracking_repo.order_stream_key(order_id))
    s_exp = LiveAsgiSseClient(
        db_app,
        path=f"/api/orders/{order_id}/track",
        headers={**cust_headers, "Last-Event-ID": "1798000000000-0"},
    )
    await s_exp.start()
    try:
        ev = await s_exp.next_event()
        assert ev.event_name == "snapshot"
        assert ev.data["order_status"] == "READY"
    finally:
        await s_exp.close()

    # 3. Replaying an old rider.location_updated strips stale coords/ETA and downgrades status.
    anchor_id = await tracking_repo.append_and_notify(
        order_id=order_id,
        event_name="order.status_updated",
        payload_json=json.dumps(
            {
                "order_id": str(order_id),
                "order_status": "READY",
                "tracking_status": "PREPARING",
                "rider_location": None,
                "location_timestamp": None,
                "eta_minutes": None,
                "eta_basis": None,
                "event_timestamp": datetime.now(tz=timezone.utc).isoformat(),
            }
        ),
    )
    old_ts = (datetime.now(tz=timezone.utc) - timedelta(minutes=5)).isoformat()
    await tracking_repo.append_and_notify(
        order_id=order_id,
        event_name="rider.location_updated",
        payload_json=json.dumps(
            {
                "order_id": str(order_id),
                "order_status": "READY",
                "tracking_status": "EN_ROUTE_TO_PICKUP",
                "rider_location": {"lat": 17.386, "lng": 78.487},
                "location_timestamp": old_ts,
                "eta_minutes": 12.5,
                "eta_basis": "haversine_straight_line",
                "event_timestamp": old_ts,
            }
        ),
    )
    s_stale = LiveAsgiSseClient(
        db_app,
        path=f"/api/orders/{order_id}/track",
        headers={**cust_headers, "Last-Event-ID": anchor_id},
    )
    await s_stale.start()
    try:
        replayed = await s_stale.next_event()
        assert replayed.event_name == "rider.location_updated"
        assert replayed.data["tracking_status"] == "RIDER_ASSIGNED"
        assert replayed.data["rider_location"] is None
        assert replayed.data["location_timestamp"] is None
        assert replayed.data["eta_minutes"] is None
        assert replayed.data["eta_basis"] is None
    finally:
        await s_stale.close()


async def test_terminal_order_races_and_reconnect_never_expose_active_tracking(
    db_app: FastAPI,
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Post-terminal racing GPS events never surface active tracking/ETA on reconnect or live."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="tm-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="tm-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    rider = await create_test_user(role=UserRole.RIDER, label="tm-d", capacity=2)
    cust_headers = auth_headers(customer.id, customer.role)
    rest_headers = auth_headers(restaurant.id, restaurant.role)
    rider_headers = auth_headers(rider.id, rider.role)

    order_id = await _create_order(
        db_client, customer_headers=cust_headers, restaurant_id=restaurant.id
    )
    await _pay_and_ready_order(
        db_client,
        order_id=order_id,
        restaurant_headers=rest_headers,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )
    assert (
        await db_client.post(
            f"/api/riders/{rider.id}/location",
            json={"lat": 17.3855, "lng": 78.4865},
            headers=rider_headers,
        )
    ).status_code == 200
    await _dispatch_and_accept(
        db_client,
        db_session_factory=db_session_factory,
        redis_client=db_redis_client,
        settings=db_settings,
        order_id=order_id,
        rider_id=rider.id,
        rider_headers=rider_headers,
    )

    tracking_repo = TrackingEventRepository(
        db_redis_client, key_prefix=db_settings.redis_key_prefix
    )
    stream = LiveAsgiSseClient(db_app, path=f"/api/orders/{order_id}/track", headers=cust_headers)
    await stream.start()
    try:
        assert (await stream.next_event()).event_name == "snapshot"
        # Race GPS update concurrently with cancellation.
        await asyncio.gather(
            db_client.post(
                f"/api/riders/{rider.id}/location",
                json={"lat": 17.386, "lng": 78.487},
                headers=rider_headers,
            ),
            db_client.post(
                f"/api/orders/{order_id}/status",
                json={"status": "CANCELLED", "reason": "Race cancel"},
                headers=rest_headers,
            ),
        )
        # Drain until stream closes; final event must be CANCELLED with no GPS/ETA.
        seen = []
        while True:
            try:
                seen.append(await stream.next_non_heartbeat(timeout=2.0))
            except TimeoutError:
                break
        assert any(e.event_name == "order.cancelled" for e in seen)
        final_ev = next(e for e in seen if e.event_name == "order.cancelled")
        assert final_ev.data["eta_minutes"] is None
        assert final_ev.data["rider_location"] is None
        await stream.wait_closed()
    finally:
        await stream.close()

    # Inject a stray post-cancellation rider.location_updated event into Redis Stream.
    cancel_id = await tracking_repo.get_latest_event_id(order_id)
    assert cancel_id is not None
    await tracking_repo.append_and_notify(
        order_id=order_id,
        event_name="rider.location_updated",
        payload_json=json.dumps(
            {
                "order_id": str(order_id),
                "order_status": "READY",
                "tracking_status": "EN_ROUTE_TO_PICKUP",
                "rider_location": {"lat": 17.39, "lng": 78.49},
                "location_timestamp": datetime.now(tz=timezone.utc).isoformat(),
                "eta_minutes": 8.0,
                "eta_basis": "haversine_straight_line",
                "event_timestamp": datetime.now(tz=timezone.utc).isoformat(),
            }
        ),
    )

    # Reconnecting client MUST receive only CANCELLED terminal snapshot and close.
    s_re = LiveAsgiSseClient(
        db_app,
        path=f"/api/orders/{order_id}/track",
        headers={**cust_headers, "Last-Event-ID": cancel_id},
    )
    await s_re.start()
    try:
        ev = await s_re.next_event()
        assert ev.event_name == "snapshot"
        assert ev.data["order_status"] == "CANCELLED"
        assert ev.data["rider_location"] is None
        assert ev.data["eta_minutes"] is None
        await s_re.wait_closed()
    finally:
        await s_re.close()


async def test_multi_worker_two_hubs_initial_resync_and_capacity_limit(
    db_app: FastAPI,
    db_client: AsyncClient,
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify 2-process hub fan-out/isolation, first-connect failure resync, and 503 capacity cap."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    channel = f"{db_settings.redis_key_prefix}:tracking:events"
    hub1 = OrderTrackingHub(redis_client=db_redis_client, channel=channel, max_subscribers=5)
    hub2 = OrderTrackingHub(redis_client=db_redis_client, channel=channel, max_subscribers=5)
    order_a = uuid4()
    order_b = uuid4()

    qa1 = await hub1.subscribe(order_a)
    qb1 = await hub1.subscribe(order_b)
    qa2 = await hub2.subscribe(order_a)
    try:
        await asyncio.sleep(0.15)
        repo = TrackingEventRepository(db_redis_client, key_prefix=db_settings.redis_key_prefix)
        await repo.append_and_notify(
            order_id=order_a,
            event_name="order.status_updated",
            payload_json=json.dumps({"order_id": str(order_a), "order_status": "READY"}),
        )
        m1 = await asyncio.wait_for(qa1.get(), timeout=2.0)
        m2 = await asyncio.wait_for(qa2.get(), timeout=2.0)
        assert m1.kind == "event" and m1.event is not None and m1.event.order_id == order_a
        assert m2.kind == "event" and m2.event is not None and m2.event.order_id == order_a
        assert qb1.empty()

        # Shutting down worker 1 leaves worker 2 active and receiving events.
        await hub1.close()
        assert not hub1.has_active_listener
        assert hub2.has_active_listener
        await repo.append_and_notify(
            order_id=order_a,
            event_name="order.status_updated",
            payload_json=json.dumps({"order_id": str(order_a), "order_status": "PICKED_UP"}),
        )
        m2_next = await asyncio.wait_for(qa2.get(), timeout=2.0)
        assert m2_next.kind == "event" and m2_next.event is not None
        assert json.loads(m2_next.event.payload_json)["order_status"] == "PICKED_UP"
    finally:
        await hub1.close()
        await hub2.close()

    # Initial pubsub.subscribe failure followed by recovery must emit resync.
    hub_retry = OrderTrackingHub(redis_client=db_redis_client, channel=channel)
    real_pubsub_fn = db_redis_client.pubsub
    attempts = 0

    class _FailOncePubSub:
        def __init__(self) -> None:
            self._inner = real_pubsub_fn(ignore_subscribe_messages=True)

        async def subscribe(self, *args, **kwargs):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise RedisConnectionError("transient initial failure")
            return await self._inner.subscribe(*args, **kwargs)

        async def get_message(self, *args, **kwargs):
            return await self._inner.get_message(*args, **kwargs)

        async def unsubscribe(self, *args, **kwargs):
            return await self._inner.unsubscribe(*args, **kwargs)

        async def aclose(self):
            return await self._inner.aclose()

    monkeypatch.setattr(db_redis_client, "pubsub", lambda **_kw: _FailOncePubSub())
    qr = await hub_retry.subscribe(order_a)
    try:
        msg = await asyncio.wait_for(qr.get(), timeout=3.0)
        assert msg.kind == "resync"
        assert attempts >= 2
    finally:
        await hub_retry.close()
        monkeypatch.setattr(db_redis_client, "pubsub", real_pubsub_fn)

    # Subscriber capacity cap returns clean JSON 503 before SSE starts.
    capped_hub = OrderTrackingHub(
        redis_client=db_redis_client, channel=channel, max_subscribers=1
    )
    old_hub = db_app.state.tracking_hub
    db_app.state.tracking_hub = capped_hub
    try:
        customer = await create_test_user(role=UserRole.CUSTOMER, label="cap-c")
        restaurant = await create_test_user(
            role=UserRole.RESTAURANT,
            label="cap-r",
            pickup_latitude=Decimal("17.385000"),
            pickup_longitude=Decimal("78.486000"),
        )
        cust_headers = auth_headers(customer.id, customer.role)
        oid = await _create_order(
            db_client, customer_headers=cust_headers, restaurant_id=restaurant.id
        )
        first = LiveAsgiSseClient(db_app, path=f"/api/orders/{oid}/track", headers=cust_headers)
        await first.start()
        try:
            assert first.status_code == 200
            second_res = await db_client.get(
                f"/api/orders/{oid}/track", headers=cust_headers
            )
            assert second_res.status_code == 503
            assert second_res.json()["error"]["code"] == "TRACKING_CAPACITY_EXCEEDED"
        finally:
            await first.close()

        third = LiveAsgiSseClient(db_app, path=f"/api/orders/{oid}/track", headers=cust_headers)
        await third.start()
        try:
            assert third.status_code == 200
        finally:
            await third.close()
    finally:
        await capped_hub.close()
        db_app.state.tracking_hub = old_hub


async def test_jwt_expiry_closes_sse_stream_and_restaurant_move_updates_eta(
    db_app: FastAPI,
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Close long-lived SSE when Bearer JWT expires and reflect updated restaurant coords in ETA."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    customer = await create_test_user(role=UserRole.CUSTOMER, label="je-c")
    restaurant = await create_test_user(
        role=UserRole.RESTAURANT,
        label="je-r",
        pickup_latitude=Decimal("17.385000"),
        pickup_longitude=Decimal("78.486000"),
    )
    rider = await create_test_user(role=UserRole.RIDER, label="je-d")
    cust_headers = auth_headers(customer.id, customer.role)
    rest_headers = auth_headers(restaurant.id, restaurant.role)
    rider_headers = auth_headers(rider.id, rider.role)

    order_id = await _create_order(
        db_client,
        customer_headers=cust_headers,
        restaurant_id=restaurant.id,
        delivery_lat="17.420000",
        delivery_lng="78.520000",
    )
    await _pay_and_ready_order(
        db_client,
        order_id=order_id,
        restaurant_headers=rest_headers,
        webhook_secret=webhook_secret,
        event_prefix=test_event_prefix,
    )
    assert (
        await db_client.post(
            f"/api/riders/{rider.id}/location",
            json={"lat": 17.3855, "lng": 78.4865},
            headers=rider_headers,
        )
    ).status_code == 200
    await _dispatch_and_accept(
        db_client,
        db_session_factory=db_session_factory,
        redis_client=db_redis_client,
        settings=db_settings,
        order_id=order_id,
        rider_id=rider.id,
        rider_headers=rider_headers,
    )

    # Short-lived JWT closes SSE cleanly upon expiration.
    short_token, _ = create_access_token(
        subject=customer.id,
        role=customer.role.value,
        settings=db_settings,
        expires_delta=timedelta(seconds=2),
    )
    short_stream = LiveAsgiSseClient(
        db_app,
        path=f"/api/orders/{order_id}/track",
        headers={"Authorization": f"Bearer {short_token}"},
    )
    await short_stream.start()
    try:
        snap1 = await short_stream.next_event()
        assert snap1.event_name == "snapshot"
        eta_near_rest = float(snap1.data["eta_minutes"])  # type: ignore[arg-type]
        await short_stream.wait_closed(timeout=4.0)
    finally:
        await short_stream.close()

    # Move restaurant ~10 km farther away -> pre-pickup snapshot ETA increases.
    assert (
        await db_client.put(
            f"/api/restaurants/{restaurant.id}/location",
            json={"lat": 17.4800, "lng": 78.5800},
            headers=rest_headers,
        )
    ).status_code == 200
    moved_stream = LiveAsgiSseClient(
        db_app,
        path=f"/api/orders/{order_id}/track",
        headers=cust_headers,
    )
    await moved_stream.start()
    try:
        snap2 = await moved_stream.next_event()
        assert float(snap2.data["eta_minutes"]) > eta_near_rest  # type: ignore[arg-type]
    finally:
        await moved_stream.close()

    # After PICKED_UP, restaurant coordinate changes no longer affect ETA.
    assert (
        await db_client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "PICKED_UP"},
            headers=rider_headers,
        )
    ).status_code == 200
    pickup_stream = LiveAsgiSseClient(
        db_app, path=f"/api/orders/{order_id}/track", headers=cust_headers
    )
    await pickup_stream.start()
    try:
        snap_before = await pickup_stream.next_event()
        eta_before = snap_before.data["eta_minutes"]
    finally:
        await pickup_stream.close()

    assert (
        await db_client.put(
            f"/api/restaurants/{restaurant.id}/location",
            json={"lat": 18.0000, "lng": 79.0000},
            headers=rest_headers,
        )
    ).status_code == 200
    pickup_stream2 = LiveAsgiSseClient(
        db_app, path=f"/api/orders/{order_id}/track", headers=cust_headers
    )
    await pickup_stream2.start()
    try:
        snap_after = await pickup_stream2.next_event()
        assert snap_after.data["eta_minutes"] == eta_before
    finally:
        await pickup_stream2.close()
