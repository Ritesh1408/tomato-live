"""Unit and PostgreSQL+Redis integration tests for rider location and availability."""

import asyncio
from datetime import datetime, timedelta, timezone
import logging
from uuid import UUID, uuid4

from fastapi import FastAPI
from httpx import AsyncClient
import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.main import create_app, lifespan
from app.models.rider_profile import RiderProfile
from app.models.user import UserRole
from app.repositories.rider_location_repository import (
    REDIS_GEO_MAX_LATITUDE,
    RiderLocationRepository,
)
from app.repositories.rider_repository import RiderRepository
from app.services.rider_service import RiderService, evaluate_rider_online_status


def test_evaluate_rider_online_status_60s_boundary() -> None:
    """Enforce exact 60-second freshness boundary (`<= 60s` online, `> 60s` offline)."""
    now = 1_700_000_100.0
    assert evaluate_rider_online_status(
        is_available=True, last_seen_epoch=now, now_epoch=now, freshness_seconds=60
    ) is True
    assert evaluate_rider_online_status(
        is_available=True, last_seen_epoch=now - 59.999, now_epoch=now, freshness_seconds=60
    ) is True
    assert evaluate_rider_online_status(
        is_available=True, last_seen_epoch=now - 60.0, now_epoch=now, freshness_seconds=60
    ) is True
    assert evaluate_rider_online_status(
        is_available=True, last_seen_epoch=now - 60.001, now_epoch=now, freshness_seconds=60
    ) is False
    assert evaluate_rider_online_status(
        is_available=True, last_seen_epoch=None, now_epoch=now, freshness_seconds=60
    ) is False
    assert evaluate_rider_online_status(
        is_available=False, last_seen_epoch=now, now_epoch=now, freshness_seconds=60
    ) is False
    assert evaluate_rider_online_status(
        is_available=True, last_seen_epoch=now + 60.0, now_epoch=now, freshness_seconds=60
    ) is False


async def test_rider_registration_provisions_profile_with_capacity_2(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    test_email_prefix: str,
) -> None:
    """Registering a RIDER provisions a 1:1 RiderProfile with default capacity 2."""
    email = f"{test_email_prefix}-reg-rider@example.com"
    res = await db_client.post(
        "/api/auth/register",
        json={
            "email": email,
            "full_name": "Speedy Rider",
            "password": "StrongPassword!123",
            "role": "RIDER",
        },
    )
    assert res.status_code == 201
    rider_id = UUID(res.json()["id"])

    async with db_session_factory() as session:
        profile = (
            await session.execute(
                select(RiderProfile).where(RiderProfile.user_id == rider_id)
            )
        ).scalar_one()
        assert profile.is_available is True
        assert profile.capacity == 2

    login_res = await db_client.post(
        "/api/auth/login",
        json={"email": email, "password": "StrongPassword!123"},
    )
    assert login_res.status_code == 200
    token = login_res.json()["access_token"]

    loc_res = await db_client.post(
        f"/api/riders/{rider_id}/location",
        json={"lat": 17.385, "lng": 78.486},
        headers={"Authorization": f"Bearer {token}"},
    )
    assert loc_res.status_code == 200
    assert loc_res.json()["rider_id"] == str(rider_id)


async def test_rider_location_auth_rbac_and_validation(
    db_client: AsyncClient,
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
) -> None:
    """Enforce 401/403/404/422 authorization, cross-rider protection, and bounds checks."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    rider1 = await create_test_user(role=UserRole.RIDER, label="r1")
    rider2 = await create_test_user(role=UserRole.RIDER, label="r2")
    no_profile_rider = await create_test_user(
        role=UserRole.RIDER,
        label="noprof",
        create_rider_profile=False,
    )
    customer = await create_test_user(role=UserRole.CUSTOMER, label="c1")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="rest1")
    admin = await create_test_user(role=UserRole.ADMIN, label="adm1")

    unauth = await db_client.post(
        f"/api/riders/{rider1.id}/location",
        json={"lat": 17.385, "lng": 78.486},
    )
    assert unauth.status_code == 401
    assert unauth.json()["error"]["code"] == "MISSING_TOKEN"

    for actor in (customer, restaurant):
        forbidden = await db_client.post(
            f"/api/riders/{rider1.id}/location",
            json={"lat": 17.385, "lng": 78.486},
            headers=auth_headers(actor.id, actor.role),
        )
        assert forbidden.status_code == 403
        assert forbidden.json()["error"]["code"] == "INSUFFICIENT_ROLE"

    # Rider updating another rider's location -> 403 and no Redis write for victim.
    cross_rider = await db_client.post(
        f"/api/riders/{rider2.id}/location",
        json={"lat": 17.385, "lng": 78.486},
        headers=auth_headers(rider1.id, rider1.role),
    )
    assert cross_rider.status_code == 403
    assert cross_rider.json()["error"]["code"] == "RIDER_ACCESS_DENIED"
    geo_repo = RiderLocationRepository(
        db_redis_client, key_prefix=db_settings.redis_key_prefix
    )
    assert await geo_repo.get_geo_position(rider2.id) is None

    # Nonexistent rider ID, missing RiderProfile, and non-RIDER target -> 404.
    for target_id in (uuid4(), no_profile_rider.id, customer.id):
        missing = await db_client.post(
            f"/api/riders/{target_id}/location",
            json={"lat": 17.385, "lng": 78.486},
            headers=auth_headers(admin.id, admin.role),
        )
        assert missing.status_code == 404
        assert missing.json()["error"]["code"] == "RIDER_NOT_FOUND"

    admin_ok = await db_client.post(
        f"/api/riders/{rider2.id}/location",
        json={"lat": 17.401, "lng": 78.501, "accuracy": 8.5},
        headers=auth_headers(admin.id, admin.role),
    )
    assert admin_ok.status_code == 200
    assert admin_ok.json()["rider_id"] == str(rider2.id)
    assert admin_ok.json()["accuracy"] == 8.5

    # Invalid coordinates, booleans, negative accuracy, and malformed body -> 422.
    invalid_payloads = [
        {"lat": -90.001, "lng": 0.0},
        {"lat": 90.001, "lng": 0.0},
        {"lat": 0.0, "lng": -180.001},
        {"lat": 0.0, "lng": 180.001},
        {"lat": True, "lng": 78.486},
        {"lat": 17.385, "lng": False},
        {"lat": 17.385, "lng": 78.486, "accuracy": -1.0},
        {"lat": "not-a-number", "lng": 78.486},
        {"lat": 17.385},
    ]
    for bad in invalid_payloads:
        bad_res = await db_client.post(
            f"/api/riders/{rider1.id}/location",
            json=bad,
            headers=auth_headers(rider1.id, rider1.role),
        )
        assert bad_res.status_code == 422, f"Expected 422 for {bad}"

    malformed_json = await db_client.post(
        f"/api/riders/{rider1.id}/location",
        content=b"{bad json",
        headers={
            **auth_headers(rider1.id, rider1.role),
            "Content-Type": "application/json",
        },
    )
    assert malformed_json.status_code == 422


async def test_redis_geo_ordering_updates_boundaries_and_no_db_write(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
) -> None:
    """Verify GEOADD (lng, lat) ordering, server timestamps, replacement, and polar bounds."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    rider = await create_test_user(role=UserRole.RIDER, label="geo")
    geo_repo = RiderLocationRepository(
        db_redis_client, key_prefix=db_settings.redis_key_prefix
    )

    async with db_session_factory() as session:
        before_profile = (
            await session.execute(
                select(RiderProfile).where(RiderProfile.user_id == rider.id)
            )
        ).scalar_one()
        initial_updated_at = before_profile.updated_at

    # Send spoofed body rider_id and old client timestamp; server must ignore both.
    before_call = datetime.now(tz=timezone.utc).timestamp()
    first = await db_client.post(
        f"/api/riders/{rider.id}/location",
        json={
            "lat": 17.385,
            "lng": 78.486,
            "accuracy": 12.0,
            "rider_id": str(uuid4()),
            "timestamp": 1_000_000_000,
        },
        headers=auth_headers(rider.id, rider.role),
    )
    after_call = datetime.now(tz=timezone.utc).timestamp()
    assert first.status_code == 200
    body1 = first.json()
    assert body1["rider_id"] == str(rider.id)
    assert body1["is_available"] is True
    assert body1["is_online"] is True
    assert body1["freshness_seconds"] == 60

    recorded_dt = datetime.fromisoformat(body1["recorded_at"].replace("Z", "+00:00"))
    assert before_call - 1.0 <= recorded_dt.timestamp() <= after_call + 1.0

    # Verify exact Redis GEOADD (longitude first, latitude second).
    geo_pos = await geo_repo.get_geo_position(rider.id)
    assert geo_pos is not None
    stored_lng, stored_lat = geo_pos
    assert stored_lng == pytest.approx(78.486, abs=1e-4)
    assert stored_lat == pytest.approx(17.385, abs=1e-4)

    last_seen = await geo_repo.get_last_seen_epoch(rider.id)
    assert last_seen is not None
    snap = await geo_repo.get_location_snapshot(rider.id)
    assert snap is not None
    assert snap.last_seen_epoch == pytest.approx(last_seen, abs=1e-6)
    assert snap.accuracy == 12.0

    # Repeated update replaces coordinates and clears omitted optional accuracy.
    second = await db_client.post(
        f"/api/riders/{rider.id}/location",
        json={"lat": 12.9716, "lng": 77.5946},
        headers=auth_headers(rider.id, rider.role),
    )
    assert second.status_code == 200
    geo_pos2 = await geo_repo.get_geo_position(rider.id)
    assert geo_pos2 is not None
    assert geo_pos2[0] == pytest.approx(77.5946, abs=1e-4)
    assert geo_pos2[1] == pytest.approx(12.9716, abs=1e-4)
    last_seen2 = await geo_repo.get_last_seen_epoch(rider.id)
    assert last_seen2 is not None and last_seen2 >= last_seen
    snap2 = await geo_repo.get_location_snapshot(rider.id)
    assert snap2 is not None and snap2.accuracy is None

    # WGS-84 polar boundary coordinates (-90, -180) and (90, 180) succeed cleanly;
    # Redis GEO clamps only index latitude while meta hash preserves exact WGS-84 coords.
    for lat, lng, expected_geo_lat in (
        (-90.0, -180.0, -REDIS_GEO_MAX_LATITUDE),
        (90.0, 180.0, REDIS_GEO_MAX_LATITUDE),
    ):
        bnd_res = await db_client.post(
            f"/api/riders/{rider.id}/location",
            json={"lat": lat, "lng": lng},
            headers=auth_headers(rider.id, rider.role),
        )
        assert bnd_res.status_code == 200
        assert bnd_res.json()["lat"] == lat
        assert bnd_res.json()["lng"] == lng
        pos = await geo_repo.get_geo_position(rider.id)
        assert pos is not None
        assert pos[1] == pytest.approx(expected_geo_lat, abs=1e-4)
        snap_bnd = await geo_repo.get_location_snapshot(rider.id)
        assert snap_bnd is not None
        assert snap_bnd.lat == lat
        assert snap_bnd.lng == lng

    # High-frequency location updates must not mutate PostgreSQL rider_profiles.
    async with db_session_factory() as session:
        after_profile = (
            await session.execute(
                select(RiderProfile).where(RiderProfile.user_id == rider.id)
            )
        ).scalar_one()
        assert after_profile.updated_at == initial_updated_at


async def test_availability_semantics_staleness_and_isolation(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
) -> None:
    """Verify missing/fresh/60s-boundary/stale/unavailable rider semantics with real Redis."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    fresh_rider = await create_test_user(role=UserRole.RIDER, label="fresh")
    stale_rider = await create_test_user(role=UserRole.RIDER, label="stale")
    unavail_rider = await create_test_user(
        role=UserRole.RIDER, label="unavail", is_available=False
    )
    geo_repo = RiderLocationRepository(
        db_redis_client, key_prefix=db_settings.redis_key_prefix
    )

    async with db_session_factory() as session:
        svc = RiderService(
            riders=RiderRepository(session),
            locations=geo_repo,
            settings=db_settings,
        )
        missing_status = await svc.get_effective_availability(rider_id=fresh_rider.id)
        assert missing_status.has_location is False
        assert missing_status.is_online is False

    f_res = await db_client.post(
        f"/api/riders/{fresh_rider.id}/location",
        json={"lat": 17.385, "lng": 78.486},
        headers=auth_headers(fresh_rider.id, fresh_rider.role),
    )
    assert f_res.status_code == 200
    assert f_res.json()["is_online"] is True

    # Unavailable rider remains offline even with a fresh location update.
    u_res = await db_client.post(
        f"/api/riders/{unavail_rider.id}/location",
        json={"lat": 17.390, "lng": 78.490},
        headers=auth_headers(unavail_rider.id, unavail_rider.role),
    )
    assert u_res.status_code == 200
    assert u_res.json()["is_available"] is False
    assert u_res.json()["is_online"] is False

    # Record stale rider at t0, then query at t0+60s (online) and t0+60.1s (offline).
    t0 = datetime.now(tz=timezone.utc)
    await geo_repo.update_location(
        rider_id=stale_rider.id,
        lat=17.400,
        lng=78.500,
        recorded_at=t0 - timedelta(seconds=61),
        is_available=True,
        capacity=2,
    )
    async with db_session_factory() as session:
        svc = RiderService(
            riders=RiderRepository(session),
            locations=geo_repo,
            settings=db_settings,
        )
        fresh_status = await svc.get_effective_availability(rider_id=fresh_rider.id, now=t0)
        assert fresh_status.is_online is True

        exact_60 = await svc.get_effective_availability(
            rider_id=stale_rider.id,
            now=t0 - timedelta(seconds=1),
        )
        assert exact_60.is_online is True

        stale_status = await svc.get_effective_availability(rider_id=stale_rider.id, now=t0)
        assert stale_status.has_location is True
        assert stale_status.is_online is False

        unavail_status = await svc.get_effective_availability(rider_id=unavail_rider.id, now=t0)
        assert unavail_status.is_available is False
        assert unavail_status.is_online is False

    # Staleness of one rider never deletes another rider's GEO entry.
    assert await geo_repo.get_geo_position(fresh_rider.id) is not None
    assert await geo_repo.get_geo_position(stale_rider.id) is not None


async def test_redis_failure_and_unconfigured_return_503_without_leaking_secrets(
    db_app: FastAPI,
    db_client: AsyncClient,
    create_test_user,
    auth_headers,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Return 503 with safe messages and logs when Redis fails or is unconfigured."""
    rider = await create_test_user(role=UserRole.RIDER, label="redfail")
    fake_secret = "redis://:do-not-leak-password@internal-host:6379/0"
    original_redis = db_app.state.redis_client

    class _BrokenPipeline:
        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def watch(self, *args, **kwargs):
            return True

        async def unwatch(self):
            return True

        async def zscore(self, *args, **kwargs):
            return None

        def multi(self):
            return None

        def geoadd(self, *args, **kwargs):
            return self

        def zadd(self, *args, **kwargs):
            return self

        def hset(self, *args, **kwargs):
            return self

        def hdel(self, *args, **kwargs):
            return self

        async def execute(self):
            raise RedisConnectionError(f"Connection refused for {fake_secret}")

    class _BrokenRedis:
        def pipeline(self, transaction: bool = True):
            return _BrokenPipeline()

        async def ping(self):
            raise RedisConnectionError(f"Connection refused for {fake_secret}")

        async def evalsha(self, *args, **kwargs):
            raise RedisConnectionError(f"Connection refused for {fake_secret}")

        async def eval(self, *args, **kwargs):
            raise RedisConnectionError(f"Connection refused for {fake_secret}")

    try:
        db_app.state.redis_client = _BrokenRedis()
        with caplog.at_level(logging.DEBUG):
            res = await db_client.post(
                f"/api/riders/{rider.id}/location",
                json={"lat": 17.385, "lng": 78.486},
                headers=auth_headers(rider.id, rider.role),
            )
            ready = await db_client.get("/api/v1/health/ready")

        assert res.status_code == 503
        assert res.json()["error"]["code"] == "LOCATION_STORE_UNAVAILABLE"
        assert "do-not-leak" not in res.text
        assert "do-not-leak" not in caplog.text
        assert "17.385" not in caplog.text

        assert ready.status_code == 503
        assert ready.json()["checks"]["redis"]["status"] == "down"

        db_app.state.redis_client = None
        unconf_res = await db_client.post(
            f"/api/riders/{rider.id}/location",
            json={"lat": 17.385, "lng": 78.486},
            headers=auth_headers(rider.id, rider.role),
        )
        assert unconf_res.status_code == 503
        assert unconf_res.json()["error"]["code"] == "REDIS_UNCONFIGURED"
    finally:
        db_app.state.redis_client = original_redis


async def test_concurrent_same_rider_updates_monotonic_and_unauthorized_zero_redis(
    db_app: FastAPI,
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    db_redis_client: Redis | None,
    db_settings: Settings,
) -> None:
    """Verify concurrent updates stay consistent, older timestamps don't regress, and 401/403 skip Redis."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    rider = await create_test_user(role=UserRole.RIDER, label="conc-r")
    other_rider = await create_test_user(role=UserRole.RIDER, label="other-r")
    customer = await create_test_user(role=UserRole.CUSTOMER, label="zred-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="zred-rest")

    # 1. Confirm unauthorized requests never access Redis.
    original_redis = db_app.state.redis_client
    redis_calls = 0

    class _SpyRedis:
        def pipeline(self, *args, **kwargs):
            nonlocal redis_calls
            redis_calls += 1
            return original_redis.pipeline(*args, **kwargs)

    db_app.state.redis_client = _SpyRedis()
    try:
        assert (
            await db_client.post(
                f"/api/riders/{rider.id}/location", json={"lat": 17.385, "lng": 78.486}
            )
        ).status_code == 401
        for actor in (customer, restaurant, other_rider):
            assert (
                await db_client.post(
                    f"/api/riders/{rider.id}/location",
                    json={"lat": 17.385, "lng": 78.486},
                    headers=auth_headers(actor.id, actor.role),
                )
            ).status_code == 403
        assert redis_calls == 0
    finally:
        db_app.state.redis_client = original_redis

    # 2. Simultaneous location updates for the same rider remain mutually consistent.
    coords = [
        (17.385 + i * 0.001, 78.486 + i * 0.001, float(i + 1) if i % 2 == 0 else None)
        for i in range(6)
    ]
    responses = await asyncio.gather(
        *(
            db_client.post(
                f"/api/riders/{rider.id}/location",
                json={"lat": lat, "lng": lng, **({"accuracy": acc} if acc is not None else {})},
                headers=auth_headers(rider.id, rider.role),
            )
            for lat, lng, acc in coords
        )
    )
    assert all(r.status_code == 200 for r in responses)

    geo_repo = RiderLocationRepository(
        db_redis_client, key_prefix=db_settings.redis_key_prefix
    )
    geo_pos = await geo_repo.get_geo_position(rider.id)
    zset_score = await geo_repo.get_last_seen_epoch(rider.id)
    snap = await geo_repo.get_location_snapshot(rider.id)
    assert geo_pos is not None and zset_score is not None and snap is not None
    # GEO, last_seen ZSET, and meta hash all match the exact same winning update.
    assert geo_pos[0] == pytest.approx(snap.lng, abs=1e-4)
    assert geo_pos[1] == pytest.approx(snap.lat, abs=1e-4)
    assert snap.last_seen_epoch == pytest.approx(zset_score, abs=1e-6)
    assert (snap.lat, snap.lng) in {(lat, lng) for lat, lng, _ in coords}

    # 3. Older timestamp cannot overwrite a newer stored location.
    newer_ts = datetime.now(tz=timezone.utc) + timedelta(seconds=2)
    older_ts = newer_ts - timedelta(seconds=10)
    await geo_repo.update_location(
        rider_id=rider.id,
        lat=19.076,
        lng=72.8777,
        recorded_at=newer_ts,
        is_available=True,
        capacity=2,
        accuracy=5.0,
    )
    await geo_repo.update_location(
        rider_id=rider.id,
        lat=13.0827,
        lng=80.2707,
        recorded_at=older_ts,
        is_available=True,
        capacity=2,
        accuracy=99.0,
    )
    after_old = await geo_repo.get_location_snapshot(rider.id)
    assert after_old is not None
    assert after_old.lat == pytest.approx(19.076)
    assert after_old.lng == pytest.approx(72.8777)
    assert after_old.accuracy == 5.0

    # 4. Deleting ZSET last_seen makes rider effectively offline even if meta hash remains.
    await db_redis_client.zrem(geo_repo.last_seen_key, str(rider.id))
    assert await geo_repo.get_location_snapshot(rider.id) is None
    async with db_session_factory() as session:
        svc = RiderService(
            riders=RiderRepository(session),
            locations=geo_repo,
            settings=db_settings,
        )
        eff = await svc.get_effective_availability(rider_id=rider.id, now=newer_ts)
        assert eff.has_location is False
        assert eff.is_online is False

    # 5. Lifespan cleanly closes the Redis client and clears app.state.redis_client.
    fresh_app = create_app(db_settings)
    async with lifespan(fresh_app):
        assert fresh_app.state.redis_client is not None
    assert fresh_app.state.redis_client is None
