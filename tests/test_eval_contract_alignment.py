"""Tests for official Round 2 evaluator contract alignment.

Covers:
- `POST /api/eval/actors` (flag disabled/enabled, exact JSON schema, bounds validation,
  token usability, nearby Redis GEO seeding, repeat calls, rollback safety, multi-actor dispatch)
- `GET /api/riders/{id}/offers` exact `{"offers": [...]}` wrapper contract
- `POST /api/support/ask` official endpoint + legacy `/api/support/chat` alias
- Order JSON `id`, `status`, `total` consistency across create, replay, get, and status update
- Payment webhook exact payload and `t=<unix>,v1=<hex>` signature format using synthetic secret
"""

import asyncio
from decimal import Decimal
import json
import time
from uuid import UUID, uuid4

from fastapi import FastAPI
from httpx import AsyncClient
import pytest
from redis.asyncio import Redis
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.deps import get_app_settings
from app.api.errors import ServiceUnavailableError
from app.core.config import Settings
from app.core.webhook_signature import compute_webhook_signature
from app.models.dispatch import DispatchJob, RiderOffer
from app.models.order import Order
from app.models.payment_webhook_event import PaymentWebhookEvent
from app.models.restaurant_profile import RestaurantProfile
from app.models.rider_profile import RiderProfile
from app.models.user import User, UserRole
from redis.exceptions import ConnectionError as RedisConnectionError, TimeoutError as RedisTimeoutError
from app.repositories.rider_location_repository import RiderLocationRepository
from app.services.eval_service import EvalService
from app.schemas.eval import EvalActorsRequest, EvalCoordinates
from app.workers.dispatch_worker import DispatchWorker


def _sign_official_webhook(raw_body: bytes, secret: str) -> dict[str, str]:
    ts = int(time.time())
    sig = compute_webhook_signature(timestamp=ts, raw_body=raw_body, secret=secret)
    return {"Content-Type": "application/json", "X-Signature": f"t={ts},v1={sig}"}


async def _cleanup_actors(
    session_factory: async_sessionmaker[AsyncSession],
    redis_client: Redis,
    key_prefix: str,
    *,
    user_ids: list[UUID],
    rider_ids: list[UUID],
    order_ids: list[UUID],
) -> None:
    if order_ids or user_ids:
        async with session_factory() as session:
            found_order_ids = list(order_ids)
            if user_ids:
                res = await session.execute(
                    select(Order.id).where(Order.customer_id.in_(user_ids))
                )
                for row_id in res.scalars().all():
                    if row_id not in found_order_ids:
                        found_order_ids.append(row_id)
            if found_order_ids:
                await session.execute(
                    delete(PaymentWebhookEvent).where(
                        PaymentWebhookEvent.order_id.in_(found_order_ids)
                    )
                )
                await session.execute(
                    delete(RiderOffer).where(RiderOffer.order_id.in_(found_order_ids))
                )
                await session.execute(
                    delete(DispatchJob).where(DispatchJob.order_id.in_(found_order_ids))
                )
                await session.execute(delete(Order).where(Order.id.in_(found_order_ids)))
            if user_ids:
                await session.execute(delete(User).where(User.id.in_(user_ids)))
            await session.commit()

    loc_repo = RiderLocationRepository(redis_client, key_prefix=key_prefix)
    for rid in rider_ids:
        await redis_client.zrem(loc_repo.locations_key, str(rid))
        await redis_client.zrem(loc_repo.last_seen_key, str(rid))
        await redis_client.delete(loc_repo.meta_key(rid))
    for oid in order_ids:
        await redis_client.delete(f"{key_prefix}:tracking:order:{oid}")


async def test_eval_actors_disabled_by_default_and_validation(
    db_app: FastAPI,
    db_client: AsyncClient,
    db_settings: Settings,
) -> None:
    """Reject disabled calls cleanly and validate counts, capacity, coordinates, and extra keys."""
    disabled_res = await db_client.post(
        "/api/eval/actors",
        json={
            "riders": 2,
            "restaurants": 1,
            "customers": 2,
            "near": {"lat": 17.4, "lng": 78.5},
            "rider_capacity": 2,
        },
    )
    assert disabled_res.status_code == 404
    assert disabled_res.json()["error"]["code"] == "EVAL_ACTORS_DISABLED"

    enabled_settings = db_settings.model_copy(update={"eval_actors_enabled": True})
    db_app.dependency_overrides[get_app_settings] = lambda: enabled_settings
    try:
        for bad_payload in (
            {"riders": -1, "restaurants": 1, "customers": 1, "near": {"lat": 17.4, "lng": 78.5}},
            {"riders": 501, "restaurants": 1, "customers": 1, "near": {"lat": 17.4, "lng": 78.5}},
            {"riders": 1, "restaurants": 101, "customers": 1, "near": {"lat": 17.4, "lng": 78.5}},
            {"riders": 1, "restaurants": 1, "customers": 1001, "near": {"lat": 17.4, "lng": 78.5}},
            {"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 91.0, "lng": 78.5}},
            {"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 17.4, "lng": 181.0}},
            {"riders": True, "restaurants": 1, "customers": 1, "near": {"lat": 17.4, "lng": 78.5}},
            {"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 17.4, "lng": 78.5}, "rider_capacity": 21},
            {"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 17.4, "lng": 78.5}, "extra": "x"},
        ):
            bad_res = await db_client.post("/api/eval/actors", json=bad_payload)
            assert bad_res.status_code == 422
    finally:
        db_app.dependency_overrides.clear()


async def test_eval_actors_rollback_on_db_failure(
    db_session_factory: async_sessionmaker[AsyncSession],
    db_redis_client: Redis | None,
    db_settings: Settings,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Confirm no partial actors or Redis entries remain when PostgreSQL commit fails."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    enabled_settings = db_settings.model_copy(update={"eval_actors_enabled": True})
    loc_repo = RiderLocationRepository(db_redis_client, key_prefix=db_settings.redis_key_prefix)
    before_count = await db_redis_client.zcard(loc_repo.locations_key)

    async with db_session_factory() as session:
        async def _boom() -> None:
            raise RuntimeError("simulated db commit failure")

        monkeypatch.setattr(session, "commit", _boom)
        svc = EvalService(session=session, locations=loc_repo, settings=enabled_settings)
        with pytest.raises(RuntimeError, match="simulated db commit failure"):
            await svc.provision_actors(
                EvalActorsRequest(
                    riders=2,
                    restaurants=1,
                    customers=2,
                    near=EvalCoordinates(lat=17.4, lng=78.5),
                    rider_capacity=2,
                )
            )

    assert await db_redis_client.zcard(loc_repo.locations_key) == before_count


async def test_eval_actors_tokens_dispatch_offers_wrapper_order_total_and_support_ask(
    db_app: FastAPI,
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    db_redis_client: Redis | None,
    db_settings: Settings,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Exercise official Round 2 evaluator contract end-to-end with generated actors."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    enabled_settings = db_settings.model_copy(update={"eval_actors_enabled": True})
    db_app.dependency_overrides[get_app_settings] = lambda: enabled_settings

    all_user_ids: list[UUID] = []
    all_rider_ids: list[UUID] = []
    all_order_ids: list[UUID] = []

    try:
        # 1. Provision actors matching official payload structure.
        res1 = await db_client.post(
            "/api/eval/actors",
            json={
                "riders": 6,
                "restaurants": 1,
                "customers": 4,
                "near": {"lat": 17.4, "lng": 78.5},
                "rider_capacity": 2,
            },
        )
        assert res1.status_code == 200
        body = res1.json()
        assert set(body.keys()) == {"riders", "restaurants", "customers"}
        assert len(body["riders"]) == 6
        assert len(body["restaurants"]) == 1
        assert len(body["customers"]) == 4

        for r in body["riders"]:
            assert set(r.keys()) == {"id", "token", "capacity"}
            assert r["capacity"] == 2
            all_rider_ids.append(UUID(r["id"]))
            all_user_ids.append(UUID(r["id"]))
        for rest in body["restaurants"]:
            assert set(rest.keys()) == {"id", "token"}
            all_user_ids.append(UUID(rest["id"]))
        for cust in body["customers"]:
            assert set(cust.keys()) == {"id", "token"}
            all_user_ids.append(UUID(cust["id"]))

        # Repeated calls are valid and create distinct actor batches (documented non-idempotent).
        # Place second batch outside the 5 km radius so dispatch for batch 1 selects batch 1 riders.
        res2 = await db_client.post(
            "/api/eval/actors",
            json={
                "riders": 1,
                "restaurants": 1,
                "customers": 1,
                "near": {"lat": 17.6, "lng": 78.7},
                "rider_capacity": 3,
            },
        )
        assert res2.status_code == 200
        body2 = res2.json()
        assert body2["riders"][0]["id"] not in {r["id"] for r in body["riders"]}
        assert body2["riders"][0]["capacity"] == 3
        for group_key in ("riders", "restaurants", "customers"):
            for entry in body2[group_key]:
                uid = UUID(entry["id"])
                all_user_ids.append(uid)
                if group_key == "riders":
                    all_rider_ids.append(uid)

        # 2. Verify returned JWT tokens authenticate against /api/auth/me.
        restaurant = body["restaurants"][0]
        rest_headers = {"Authorization": f"Bearer {restaurant['token']}"}
        me_rest = await db_client.get("/api/auth/me", headers=rest_headers)
        assert me_rest.status_code == 200 and me_rest.json()["role"] == "RESTAURANT"

        customer = body["customers"][0]
        cust_headers = {"Authorization": f"Bearer {customer['token']}"}
        rider0 = body["riders"][0]
        rider0_headers = {"Authorization": f"Bearer {rider0['token']}"}

        # 3. Verify order JSON (`id`, `status`, `total`) on create, replay, get, and status updates.
        idem_key = f"eval-ord-{uuid4().hex}"
        order_payload = {
            "restaurant_id": restaurant["id"],
            "total": "100.00",
            "currency": "INR",
            "delivery_address": "Evaluator Street 10",
            "delivery_latitude": "17.410000",
            "delivery_longitude": "78.510000",
        }
        c1 = await db_client.post("/api/orders", json=order_payload, headers={**cust_headers, "Idempotency-Key": idem_key})
        assert c1.status_code == 201
        c1_json = c1.json()
        assert c1_json["status"] == "PLACED"
        assert Decimal(str(c1_json["total"])) == Decimal("100.00")
        order_id = UUID(c1_json["id"])
        all_order_ids.append(order_id)

        c2 = await db_client.post("/api/orders", json=order_payload, headers={**cust_headers, "Idempotency-Key": idem_key})
        assert c2.status_code == 200
        assert c2.json()["id"] == str(order_id)
        assert Decimal(str(c2.json()["total"])) == Decimal("100.00")

        g1 = await db_client.get(f"/api/orders/{order_id}", headers=cust_headers)
        assert g1.status_code == 200
        assert Decimal(str(g1.json()["total"])) == Decimal("100.00")

        # 4. Official webhook payload + exact signature format (`t=<unix>,v1=<hex>`).
        raw_hook = json.dumps(
            {
                "id": f"{test_event_prefix}-eval-{uuid4().hex[:8]}",
                "type": "payment.succeeded",
                "data": {"order_id": str(order_id), "amount": 100},
            },
            separators=(",", ":"),
        ).encode("utf-8")
        wh_res = await db_client.post(
            "/api/payments/webhook",
            content=raw_hook,
            headers=_sign_official_webhook(raw_hook, webhook_secret),
        )
        assert wh_res.status_code == 200 and wh_res.json()["payment_status"] == "PAID"

        acc_res = await db_client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "ACCEPTED"},
            headers=rest_headers,
        )
        assert acc_res.status_code == 200
        assert Decimal(str(acc_res.json()["total"])) == Decimal("100.00")
        ready_res = await db_client.post(
            f"/api/orders/{order_id}/status",
            json={"status": "READY"},
            headers=rest_headers,
        )
        assert ready_res.status_code == 200
        assert ready_res.json()["status"] == "READY"
        assert Decimal(str(ready_res.json()["total"])) == Decimal("100.00")

        # 5. Dispatch finds one of the eval-seeded nearby riders automatically.
        worker = DispatchWorker(
            session_factory=db_session_factory,
            redis_client=db_redis_client,
            settings=enabled_settings,
        )
        await worker.run_once(block_ms=100)

        matched_rider = None
        matched_offer_id = None
        for r in body["riders"]:
            r_hdr = {"Authorization": f"Bearer {r['token']}"}
            o_res = await db_client.get(f"/api/riders/{r['id']}/offers", headers=r_hdr)
            assert o_res.status_code == 200
            o_json = o_res.json()
            assert isinstance(o_json, dict) and "offers" in o_json
            assert isinstance(o_json["offers"], list)
            if o_json["offers"]:
                matched_rider = r
                matched_offer_id = o_json["offers"][0]["offer_id"]
                assert set(o_json["offers"][0].keys()) == {"offer_id", "order_id"}
                assert o_json["offers"][0]["order_id"] == str(order_id)
                break

        assert matched_rider is not None and matched_offer_id is not None
        mr_hdr = {"Authorization": f"Bearer {matched_rider['token']}"}
        accept_res = await db_client.post(
            f"/api/riders/{matched_rider['id']}/offers/{matched_offer_id}/accept",
            headers=mr_hdr,
        )
        assert accept_res.status_code == 200
        assert accept_res.json()["assigned_rider_id"] == matched_rider["id"]
        assert accept_res.json()["order_status"] == "READY"

        # 6. Official POST /api/support/ask endpoint + RBAC + legacy alias /api/support/chat.
        assert (await db_client.post("/api/support/ask", json={"message": "Where is my order?"})).status_code == 401
        assert (await db_client.post("/api/support/ask", json={"message": "hi"}, headers=rider0_headers)).status_code == 403
        assert (await db_client.post("/api/support/ask", json={"message": "hi"}, headers=rest_headers)).status_code == 403

        ask_res = await db_client.post(
            "/api/support/ask",
            json={"message": f"Where is my order {order_id} and what is my payment status?"},
            headers=cust_headers,
        )
        assert ask_res.status_code == 200
        ask_body = ask_res.json()
        assert "READY" in ask_body["answer"]
        assert "PAID" in ask_body["answer"]
        assert matched_rider["id"] not in ask_body["answer"]

        chat_res = await db_client.post(
            "/api/support/chat",
            json={
                "message": f"Check order {order_id}",
                "conversation_id": ask_body["conversation_id"],
            },
            headers=cust_headers,
        )
        assert chat_res.status_code == 200
        assert "READY" in chat_res.json()["answer"]

        # Quick parallel multi-order creation check using eval customers.
        extra_orders = await asyncio.gather(
            *(
                db_client.post(
                    "/api/orders",
                    json={**order_payload, "total": "150.00"},
                    headers={
                        "Authorization": f"Bearer {cust['token']}",
                        "Idempotency-Key": f"eval-burst-{uuid4().hex}",
                    },
                )
                for cust in body["customers"][1:]
            )
        )
        for r in extra_orders:
            assert r.status_code == 201
            assert Decimal(str(r.json()["total"])) == Decimal("150.00")
            all_order_ids.append(UUID(r.json()["id"]))

        # Verify exact Round 2 evaluator batch size (100 riders, 1 restaurant, 200 customers).
        t0 = time.perf_counter()
        big_res = await db_client.post(
            "/api/eval/actors",
            json={
                "riders": 100,
                "restaurants": 1,
                "customers": 200,
                "near": {"lat": 17.4, "lng": 78.5},
                "rider_capacity": 2,
            },
        )
        big_ms = (time.perf_counter() - t0) * 1000.0
        assert big_res.status_code == 200
        big_body = big_res.json()
        assert len(big_body["riders"]) == 100
        assert len(big_body["restaurants"]) == 1
        assert len(big_body["customers"]) == 200
        for group_key in ("riders", "restaurants", "customers"):
            for entry in big_body[group_key]:
                uid = UUID(entry["id"])
                all_user_ids.append(uid)
                if group_key == "riders":
                    all_rider_ids.append(uid)
        print(f"EVAL_ACTORS_301_MS={big_ms:.2f}")
    finally:
        db_app.dependency_overrides.clear()
        await _cleanup_actors(
            db_session_factory,
            db_redis_client,
            db_settings.redis_key_prefix,
            user_ids=all_user_ids,
            rider_ids=all_rider_ids,
            order_ids=all_order_ids,
        )


async def test_eval_actors_redis_failures_before_during_and_after_seeding(
    db_session_factory: async_sessionmaker[AsyncSession],
    db_redis_client: Redis | None,
    db_settings: Settings,
    create_test_user,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ensure Redis failures before/during/after GEO seeding leave zero partial actors or keys."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    enabled_settings = db_settings.model_copy(update={"eval_actors_enabled": True})
    loc_repo = RiderLocationRepository(db_redis_client, key_prefix=db_settings.redis_key_prefix)

    # Pre-existing unrelated user and Redis rider entry must survive compensation untouched.
    sentinel_rider = await create_test_user(role=UserRole.RIDER, label="ev-sentinel")
    from datetime import datetime, timezone

    await loc_repo.update_location(
        rider_id=sentinel_rider.id,
        lat=17.405,
        lng=78.505,
        recorded_at=datetime.now(tz=timezone.utc),
        is_available=True,
        capacity=2,
    )

    async def _db_counts() -> tuple[int, int, int]:
        async with db_session_factory() as s:
            u = len((await s.execute(select(User.id))).scalars().all())
            rp = len((await s.execute(select(RiderProfile.user_id))).scalars().all())
            restp = len((await s.execute(select(RestaurantProfile.user_id))).scalars().all())
            return u, rp, restp

    base_counts = await _db_counts()
    base_geo_count = await db_redis_client.zcard(loc_repo.locations_key)
    base_ls_count = await db_redis_client.zcard(loc_repo.last_seen_key)
    req = EvalActorsRequest(
        riders=4,
        restaurants=1,
        customers=2,
        near=EvalCoordinates(lat=17.4, lng=78.5),
        rider_capacity=2,
    )

    # Case 1: Redis fails BEFORE GEO seeding (pre-flight ping fails -> zero DB writes).
    async def _ping_down() -> None:
        raise RedisConnectionError("simulated redis down")

    monkeypatch.setattr(loc_repo, "ping", _ping_down)
    async with db_session_factory() as session:
        svc = EvalService(session=session, locations=loc_repo, settings=enabled_settings)
        with pytest.raises(ServiceUnavailableError) as exc_info:
            await svc.provision_actors(req)
        assert exc_info.value.code == "LOCATION_STORE_UNAVAILABLE"
    assert await _db_counts() == base_counts
    assert await db_redis_client.zcard(loc_repo.locations_key) == base_geo_count

    # Restore ping, then fail DURING seeding (after 2 riders are written to Redis).
    monkeypatch.undo()
    orig_update = loc_repo.update_location
    seen_calls = 0

    async def _fail_mid_batch(**kwargs):
        nonlocal seen_calls
        seen_calls += 1
        if seen_calls == 3:
            raise RedisTimeoutError("simulated timeout mid-seeding")
        return await orig_update(**kwargs)

    monkeypatch.setattr(loc_repo, "update_location", _fail_mid_batch)
    async with db_session_factory() as session:
        svc = EvalService(session=session, locations=loc_repo, settings=enabled_settings)
        with pytest.raises(ServiceUnavailableError) as exc_info:
            await svc.provision_actors(req)
        assert exc_info.value.code == "LOCATION_STORE_UNAVAILABLE"
    assert await _db_counts() == base_counts
    assert await db_redis_client.zcard(loc_repo.locations_key) == base_geo_count
    assert await db_redis_client.zcard(loc_repo.last_seen_key) == base_ls_count
    assert await loc_repo.get_geo_position(sentinel_rider.id) is not None

    # Case 3: Failure AFTER all 4 riders are seeded in Redis (e.g., last write times out after commit).
    monkeypatch.undo()
    seen_after = 0

    async def _fail_after_last_write(**kwargs):
        nonlocal seen_after
        seen_after += 1
        res = await orig_update(**kwargs)
        if seen_after == 4:
            raise RedisTimeoutError("simulated timeout after final redis write")
        return res

    monkeypatch.setattr(loc_repo, "update_location", _fail_after_last_write)
    async with db_session_factory() as session:
        svc = EvalService(session=session, locations=loc_repo, settings=enabled_settings)
        with pytest.raises(ServiceUnavailableError) as exc_info:
            await svc.provision_actors(req)
        assert exc_info.value.code == "LOCATION_STORE_UNAVAILABLE"
    assert await _db_counts() == base_counts
    assert await db_redis_client.zcard(loc_repo.locations_key) == base_geo_count
    assert await db_redis_client.zcard(loc_repo.last_seen_key) == base_ls_count
    assert await loc_repo.get_geo_position(sentinel_rider.id) is not None
    # Sentinel cleanup happens via create_test_user fixture.
    await loc_repo.remove_rider_locations([sentinel_rider.id])
