"""Async Redis client factory and connectivity helpers."""

import asyncio

from redis.asyncio import Redis, from_url

from app.core.config import Settings


def create_redis_client(settings: Settings) -> Redis:
    """Create an async Redis client configured with connection pooling and timeouts."""
    return from_url(
        settings.require_redis_url(),
        encoding="utf-8",
        decode_responses=True,
        max_connections=settings.redis_max_connections,
        socket_timeout=settings.redis_socket_timeout_seconds,
        socket_connect_timeout=settings.redis_socket_timeout_seconds,
        health_check_interval=30,
    )


async def close_redis_client(client: Redis) -> None:
    """Close the Redis client and release pooled connections."""
    await client.aclose()


async def ping_redis(client: Redis, timeout_seconds: float) -> None:
    """Verify Redis connectivity via `PING` within the given timeout."""
    pong = await asyncio.wait_for(client.ping(), timeout=timeout_seconds)
    if not pong:
        raise RuntimeError("Redis PING returned a falsy response.")
