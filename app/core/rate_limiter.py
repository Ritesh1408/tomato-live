"""Redis 5.0-compatible distributed token-bucket rate limiter."""

from dataclasses import dataclass
import hashlib
import ipaddress
import logging
import math
from typing import Literal

from fastapi import Request
from redis.asyncio import Redis
from redis.exceptions import NoScriptError, RedisError

from app.api.errors import ServiceUnavailableError, TooManyRequestsError

logger = logging.getLogger(__name__)

# redis.replicate_commands() is required in Redis 3.2-5.0 before TIME + writes.
_TOKEN_BUCKET_LUA = """
redis.replicate_commands()
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_per_sec = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local time_res = redis.call('TIME')
local now_ms = tonumber(time_res[1]) * 1000 + math.floor(tonumber(time_res[2]) / 1000)

local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local last_ms = tonumber(data[2])

if tokens == nil or last_ms == nil then
  tokens = capacity
  last_ms = now_ms
else
  local elapsed_ms = now_ms - last_ms
  if elapsed_ms > 0 then
    tokens = math.min(capacity, tokens + (elapsed_ms / 1000.0) * refill_per_sec)
    last_ms = now_ms
  end
end

local allowed = 0
local retry_after_ms = 0
if tokens >= cost then
  allowed = 1
  tokens = tokens - cost
else
  local deficit = cost - tokens
  retry_after_ms = math.ceil((deficit / refill_per_sec) * 1000.0)
end

local full_refill_ms = math.ceil((capacity / refill_per_sec) * 1000.0)
local ttl_ms = math.max(1000, full_refill_ms * 2)
local reset_after_ms = math.ceil(((capacity - tokens) / refill_per_sec) * 1000.0)

redis.call('HMSET', key, 'tokens', string.format('%.6f', tokens), 'ts', tostring(last_ms))
redis.call('PEXPIRE', key, ttl_ms)

return { allowed, math.floor(tokens), retry_after_ms, reset_after_ms, math.floor(now_ms / 1000) }
""".strip()

_TOKEN_BUCKET_SHA = hashlib.sha1(_TOKEN_BUCKET_LUA.encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class RateLimitPolicy:
    """Token-bucket rate limit policy expressed in requests per minute and burst."""

    name: str
    requests_per_minute: int
    burst: int

    @property
    def refill_per_sec(self) -> float:
        """Sustained token refill rate per second."""
        return self.requests_per_minute / 60.0


@dataclass(frozen=True, slots=True)
class RateLimitResult:
    """Outcome of a single distributed token-bucket evaluation."""

    allowed: bool
    limit: int
    remaining: int | None
    retry_after_seconds: int | None
    reset_epoch: int | None
    degraded: bool = False

    def headers(self) -> dict[str, str]:
        """Return standard rate-limit response headers when Redis evaluated the request."""
        if self.degraded or self.remaining is None or self.reset_epoch is None:
            return {}
        out = {
            "X-RateLimit-Limit": str(self.limit),
            "X-RateLimit-Remaining": str(max(0, self.remaining)),
            "X-RateLimit-Reset": str(self.reset_epoch),
        }
        if not self.allowed and self.retry_after_seconds is not None:
            out["Retry-After"] = str(max(1, self.retry_after_seconds))
        return out


def hash_rate_limit_subject(raw_subject: str) -> str:
    """Hash a subject identifier so raw emails, IPs, or IDs never appear in Redis keys."""
    normalized = raw_subject.strip().lower().encode("utf-8")
    return hashlib.sha256(normalized).hexdigest()[:24]


def extract_client_ip(request: Request, *, trusted_proxy_count: int) -> str:
    """Return client IP ignoring X-Forwarded-For unless trusted proxies are configured."""
    direct_host = request.client.host if request.client is not None else "unknown"
    if trusted_proxy_count <= 0:
        return direct_host

    raw_headers = request.headers.getlist("x-forwarded-for")
    if not raw_headers:
        return direct_host

    chain = [
        part.strip()
        for header in raw_headers
        for part in header.split(",")
        if part.strip()
    ]
    if len(chain) < trusted_proxy_count:
        return direct_host

    candidate = chain[-trusted_proxy_count]
    try:
        return str(ipaddress.ip_address(candidate))
    except ValueError:
        return direct_host


class RedisRateLimiter:
    """Distributed token-bucket limiter backed by an atomic Redis 5.0 Lua script."""

    def __init__(
        self,
        redis_client: Redis | None,
        *,
        key_prefix: str = "tomato",
        enabled: bool = True,
        fail_mode: Literal["open", "closed"] = "open",
    ) -> None:
        self._redis = redis_client
        self._prefix = key_prefix.strip().rstrip(":")
        self._enabled = enabled
        self._fail_mode = fail_mode

    def key_for(self, policy_name: str, raw_subject: str) -> str:
        """Build the namespaced Redis key using a SHA-256 subject digest."""
        return f"{self._prefix}:rl:{policy_name}:{hash_rate_limit_subject(raw_subject)}"

    async def check(
        self,
        *,
        policy: RateLimitPolicy,
        subject: str,
        cost: int = 1,
    ) -> RateLimitResult:
        """Evaluate and consume tokens atomically via EVALSHA with NOSCRIPT fallback."""
        if not self._enabled:
            return RateLimitResult(
                allowed=True,
                limit=policy.burst,
                remaining=None,
                retry_after_seconds=None,
                reset_epoch=None,
                degraded=True,
            )

        if self._redis is None:
            return self._handle_unavailable(policy=policy, error_type="RedisUnconfigured")

        key = self.key_for(policy.name, subject)
        args = (
            1,
            key,
            str(float(policy.burst)),
            f"{policy.refill_per_sec:.8f}",
            str(float(cost)),
        )
        try:
            try:
                raw = await self._redis.evalsha(_TOKEN_BUCKET_SHA, *args)
            except NoScriptError:
                raw = await self._redis.eval(_TOKEN_BUCKET_LUA, *args)
        except (RedisError, OSError, TimeoutError) as exc:
            return self._handle_unavailable(policy=policy, error_type=type(exc).__name__)

        allowed_flag = int(raw[0])
        remaining = int(raw[1])
        retry_after_ms = int(raw[2])
        reset_after_ms = int(raw[3])
        now_sec = int(raw[4])

        allowed = allowed_flag == 1
        retry_after_s = None if allowed else max(1, math.ceil(retry_after_ms / 1000.0))
        reset_epoch = now_sec + max(0, math.ceil(reset_after_ms / 1000.0))
        return RateLimitResult(
            allowed=allowed,
            limit=policy.burst,
            remaining=remaining,
            retry_after_seconds=retry_after_s,
            reset_epoch=reset_epoch,
        )

    async def enforce(
        self,
        *,
        policy: RateLimitPolicy,
        subject: str,
        cost: int = 1,
    ) -> RateLimitResult:
        """Check policy and raise `TooManyRequestsError` with headers when exhausted."""
        result = await self.check(policy=policy, subject=subject, cost=cost)
        if not result.allowed:
            retry_after = result.retry_after_seconds or 1
            logger.warning(
                "rate_limit_exceeded policy=%s retry_after_s=%s",
                policy.name,
                retry_after,
            )
            raise TooManyRequestsError(
                message=f"Rate limit exceeded. Retry after {retry_after} seconds.",
                headers=result.headers(),
            )
        return result

    def _handle_unavailable(
        self,
        *,
        policy: RateLimitPolicy,
        error_type: str,
    ) -> RateLimitResult:
        logger.warning(
            "rate_limiter_unavailable policy=%s fail_mode=%s error_type=%s",
            policy.name,
            self._fail_mode,
            error_type,
        )
        if self._fail_mode == "closed":
            raise ServiceUnavailableError(
                message="Rate limiting service is temporarily unavailable.",
                code="RATE_LIMITER_UNAVAILABLE",
            )
        return RateLimitResult(
            allowed=True,
            limit=policy.burst,
            remaining=None,
            retry_after_seconds=None,
            reset_epoch=None,
            degraded=True,
        )
