"""Integration and unit tests for distributed Redis 5.0 token-bucket rate limiting."""

import asyncio
import json
import time
from uuid import uuid4

from httpx import ASGITransport, AsyncClient
import pytest
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError

from app.api.errors import ServiceUnavailableError
from app.core.config import Settings
from app.core.rate_limiter import RateLimitPolicy, RedisRateLimiter
from app.core.webhook_signature import compute_webhook_signature
from app.main import create_app
from app.models.user import UserRole


def _sign_webhook(raw_body: bytes, secret: str) -> dict[str, str]:
    ts = int(time.time())
    sig = compute_webhook_signature(timestamp=ts, raw_body=raw_body, secret=secret)
    return {"Content-Type": "application/json", "X-Signature": f"t={ts},v1={sig}"}


async def test_token_bucket_exhaustion_refill_ttl_and_hashed_keys(
    db_redis_client: Redis | None,
    db_settings: Settings,
) -> None:
    """Verify burst exhaustion, refill over time, automatic TTL, and hashed Redis keys."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    limiter = RedisRateLimiter(
        db_redis_client,
        key_prefix=db_settings.redis_key_prefix,
        enabled=True,
        fail_mode="open",
    )
    policy = RateLimitPolicy(name="unit_bucket", requests_per_minute=120, burst=3)
    raw_subject = "alice.secret@example.com"

    r1 = await limiter.check(policy=policy, subject=raw_subject)
    r2 = await limiter.check(policy=policy, subject=raw_subject)
    r3 = await limiter.check(policy=policy, subject=raw_subject)
    r4 = await limiter.check(policy=policy, subject=raw_subject)

    assert (r1.allowed, r1.remaining) == (True, 2)
    assert (r2.allowed, r2.remaining) == (True, 1)
    assert (r3.allowed, r3.remaining) == (True, 0)
    assert r4.allowed is False
    assert r4.retry_after_seconds is not None and r4.retry_after_seconds >= 1

    key = limiter.key_for(policy.name, raw_subject)
    assert raw_subject not in key
    assert "alice" not in key
    ttl_ms = await db_redis_client.pttl(key)
    assert ttl_ms > 0

    await asyncio.sleep(0.6)
    r5 = await limiter.check(policy=policy, subject=raw_subject)
    assert r5.allowed is True
    assert r5.remaining == 0


async def test_token_bucket_concurrency_atomicity_and_noscript_recovery(
    db_redis_client: Redis | None,
    db_settings: Settings,
) -> None:
    """Verify Lua atomicity under concurrent bursts and transparent NOSCRIPT fallback."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    limiter = RedisRateLimiter(
        db_redis_client,
        key_prefix=db_settings.redis_key_prefix,
        enabled=True,
        fail_mode="closed",
    )
    policy = RateLimitPolicy(name="conc_bucket", requests_per_minute=60, burst=5)

    results = await asyncio.gather(
        *(limiter.check(policy=policy, subject="burst-user") for _ in range(20))
    )
    assert sum(1 for r in results if r.allowed) == 5
    assert sum(1 for r in results if not r.allowed) == 15

    # Flush Redis script cache to force NoScriptError on next EVALSHA and verify EVAL reload.
    await db_redis_client.script_flush()
    recovery_policy = RateLimitPolicy(name="noscript_bucket", requests_per_minute=60, burst=2)
    first = await limiter.check(policy=recovery_policy, subject="reload-user")
    second = await limiter.check(policy=recovery_policy, subject="reload-user")
    assert first.allowed is True and second.allowed is True


async def test_redis_outage_fail_open_and_fail_closed(
    db_settings: Settings,
) -> None:
    """Verify fail-open degrades gracefully while fail-closed raises 503."""

    class _DownRedis:
        async def evalsha(self, *_args, **_kwargs):
            raise RedisConnectionError("redis down")

        async def eval(self, *_args, **_kwargs):
            raise RedisConnectionError("redis down")

    policy = RateLimitPolicy(name="outage_policy", requests_per_minute=60, burst=2)

    open_limiter = RedisRateLimiter(
        _DownRedis(),  # type: ignore[arg-type]
        key_prefix=db_settings.redis_key_prefix,
        fail_mode="open",
    )
    open_res = await open_limiter.enforce(policy=policy, subject="u1")
    assert open_res.allowed is True and open_res.degraded is True
    assert open_res.headers() == {}

    closed_limiter = RedisRateLimiter(
        _DownRedis(),  # type: ignore[arg-type]
        key_prefix=db_settings.redis_key_prefix,
        fail_mode="closed",
    )
    with pytest.raises(ServiceUnavailableError) as exc_info:
        await closed_limiter.enforce(policy=policy, subject="u1")
    assert exc_info.value.status_code == 503
    assert exc_info.value.code == "RATE_LIMITER_UNAVAILABLE"


async def test_429_error_envelope_multi_instance_and_health_exemptions(
    db_settings: Settings,
    db_engine,
    db_session_factory,
    db_redis_client: Redis | None,
    test_email_prefix: str,
) -> None:
    """Verify exact 429 envelope across two app instances sharing Redis while probes stay exempt."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    tight = db_settings.model_copy(
        update={
            "rate_limit_auth_register_rpm": 1,
            "rate_limit_auth_register_burst": 4,
        }
    )
    app_a = create_app(tight)
    app_b = create_app(tight)
    for app_inst in (app_a, app_b):
        app_inst.state.db_engine = db_engine
        app_inst.state.db_session_factory = db_session_factory
        app_inst.state.redis_client = db_redis_client

    async with (
        AsyncClient(transport=ASGITransport(app=app_a), base_url="http://testserver") as client_a,
        AsyncClient(transport=ASGITransport(app=app_b), base_url="http://testserver") as client_b,
    ):
        for idx, client in enumerate((client_a, client_b, client_a, client_b)):
            res = await client.post(
                "/api/auth/register",
                json={
                    "email": f"{test_email_prefix}-rl-{idx}@example.com",
                    "full_name": f"RL User {idx}",
                    "password": "StrongPassword123!",
                    "role": "CUSTOMER",
                },
            )
            assert res.status_code == 201
            assert res.headers["X-RateLimit-Limit"] == "4"
            assert int(res.headers["X-RateLimit-Remaining"]) == 3 - idx
            assert int(res.headers["X-RateLimit-Reset"]) > 0

        limited = await client_a.post(
            "/api/auth/register",
            json={
                "email": f"{test_email_prefix}-rl-blocked@example.com",
                "full_name": "Blocked User",
                "password": "StrongPassword123!",
                "role": "CUSTOMER",
            },
        )
        assert limited.status_code == 429
        body = limited.json()
        assert body["error"]["code"] == "RATE_LIMITED"
        assert body["error"]["details"] == []
        assert body["error"]["request_id"] == limited.headers["X-Request-ID"]
        assert int(limited.headers["Retry-After"]) >= 1
        assert limited.headers["X-RateLimit-Limit"] == "4"
        assert limited.headers["X-RateLimit-Remaining"] == "0"
        assert int(limited.headers["X-RateLimit-Reset"]) > 0

        for path in ("/health", "/api/v1/health/live", "/api/v1/health/ready", "/docs", "/openapi.json"):
            probe = await client_a.get(path)
            assert probe.status_code == 200


async def test_spoofed_xff_ignored_and_trusted_proxy_rightmost_hop(
    db_settings: Settings,
    db_engine,
    db_session_factory,
    db_redis_client: Redis | None,
    test_email_prefix: str,
) -> None:
    """Ignore spoofed X-Forwarded-For unless trusted_proxy_count > 0, then use rightmost hop."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    untrusted_settings = db_settings.model_copy(
        update={
            "rate_limit_trusted_proxy_count": 0,
            "rate_limit_auth_register_rpm": 1,
            "rate_limit_auth_register_burst": 2,
        }
    )
    app_untrusted = create_app(untrusted_settings)
    app_untrusted.state.db_engine = db_engine
    app_untrusted.state.db_session_factory = db_session_factory
    app_untrusted.state.redis_client = db_redis_client

    async with AsyncClient(transport=ASGITransport(app=app_untrusted), base_url="http://testserver") as client:
        for i in range(2):
            res = await client.post(
                "/api/auth/register",
                json={
                    "email": f"{test_email_prefix}-xff0-{i}@example.com",
                    "full_name": "XFF Test",
                    "password": "StrongPassword123!",
                    "role": "CUSTOMER",
                },
                headers={"X-Forwarded-For": f"198.51.100.{i + 1}"},
            )
            assert res.status_code == 201
        blocked = await client.post(
            "/api/auth/register",
            json={
                "email": f"{test_email_prefix}-xff0-2@example.com",
                "full_name": "XFF Blocked",
                "password": "StrongPassword123!",
                "role": "CUSTOMER",
            },
            headers={"X-Forwarded-For": "203.0.113.99"},
        )
        assert blocked.status_code == 429

    trusted_settings = db_settings.model_copy(
        update={
            "redis_key_prefix": f"{db_settings.redis_key_prefix}:proxy",
            "rate_limit_trusted_proxy_count": 1,
            "rate_limit_auth_register_rpm": 1,
            "rate_limit_auth_register_burst": 2,
        }
    )
    app_trusted = create_app(trusted_settings)
    app_trusted.state.db_engine = db_engine
    app_trusted.state.db_session_factory = db_session_factory
    app_trusted.state.redis_client = db_redis_client

    async with AsyncClient(transport=ASGITransport(app=app_trusted), base_url="http://testserver") as client:
        for i in range(2):
            res = await client.post(
                "/api/auth/register",
                json={
                    "email": f"{test_email_prefix}-xff1-{i}@example.com",
                    "full_name": "Proxy Test",
                    "password": "StrongPassword123!",
                    "role": "CUSTOMER",
                },
                headers={"X-Forwarded-For": f"10.0.0.{i + 1}, 198.51.100.10"},
            )
            assert res.status_code == 201

        spoof_blocked = await client.post(
            "/api/auth/register",
            json={
                "email": f"{test_email_prefix}-xff1-blk@example.com",
                "full_name": "Spoof Blocked",
                "password": "StrongPassword123!",
                "role": "CUSTOMER",
            },
            headers={"X-Forwarded-For": "10.9.9.9, 198.51.100.10"},
        )
        assert spoof_blocked.status_code == 429

        other_ip_ok = await client.post(
            "/api/auth/register",
            json={
                "email": f"{test_email_prefix}-xff1-ok@example.com",
                "full_name": "Other IP",
                "password": "StrongPassword123!",
                "role": "CUSTOMER",
            },
            headers={"X-Forwarded-For": "198.51.100.20"},
        )
        assert other_ip_ok.status_code == 201


async def test_five_second_rider_pings_allowed_and_webhook_bad_sig_isolated(
    db_app,
    db_client: AsyncClient,
    db_redis_client: Redis | None,
    db_settings: Settings,
    create_test_user,
    auth_headers,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Preserve legitimate 5s rider GPS pings and isolate invalid webhook sig floods."""
    if db_redis_client is None:
        pytest.skip("REDIS_URL is not configured.")

    rider = await create_test_user(role=UserRole.RIDER, label="rl-rider")
    rider_h = auth_headers(rider.id, rider.role)
    limiter = RedisRateLimiter(db_redis_client, key_prefix=db_settings.redis_key_prefix)
    rider_key = limiter.key_for("rider_location", f"user:{rider.id}")

    for i in range(15):
        res = await db_client.post(
            f"/api/riders/{rider.id}/location",
            json={"lat": 17.385 + (i * 0.0001), "lng": 78.486},
            headers=rider_h,
        )
        assert res.status_code == 200
        # Advance the stored bucket timestamp back by 5s to simulate sustained 5s pings.
        prev_ts = await db_redis_client.hget(rider_key, "ts")
        assert prev_ts is not None
        await db_redis_client.hset(rider_key, "ts", str(int(prev_ts) - 5000))

    # Tight invalid-signature bucket must throttle bad signatures without blocking valid ones.
    db_app.state.settings = db_settings.model_copy(
        update={
            "rate_limit_payment_webhook_invalid_rpm": 1,
            "rate_limit_payment_webhook_invalid_burst": 2,
            "rate_limit_payment_webhook_rpm": 60,
            "rate_limit_payment_webhook_burst": 5,
        }
    )
    bad_body = b'{"id":"evt_bad","type":"payment.succeeded","data":{}}'
    for _ in range(2):
        r_bad = await db_client.post(
            "/api/payments/webhook",
            content=bad_body,
            headers={"Content-Type": "application/json", "X-Signature": "t=1,v1=bad"},
        )
        assert r_bad.status_code == 401
    r_bad_limited = await db_client.post(
        "/api/payments/webhook",
        content=bad_body,
        headers={"Content-Type": "application/json", "X-Signature": "t=1,v1=bad"},
    )
    assert r_bad_limited.status_code == 429
    assert r_bad_limited.json()["error"]["code"] == "RATE_LIMITED"

    valid_body = json.dumps(
        {
            "id": f"{test_event_prefix}-rl-valid",
            "type": "payment.refunded",
            "data": {"order_id": str(uuid4()), "amount": 10.0},
        },
        separators=(",", ":"),
    ).encode("utf-8")
    r_valid = await db_client.post(
        "/api/payments/webhook",
        content=valid_body,
        headers=_sign_webhook(valid_body, webhook_secret),
    )
    assert r_valid.status_code == 200
    assert r_valid.headers["X-RateLimit-Limit"] == "5"
