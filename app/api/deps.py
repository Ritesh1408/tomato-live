"""Reusable async FastAPI dependency providers."""

from collections.abc import AsyncIterator

from fastapi import Request
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.api.errors import ServiceUnavailableError
from app.core.config import Settings
from app.services.health_service import HealthService


def get_app_settings(request: Request) -> Settings:
    """Return the Settings instance attached to the application state."""
    return request.app.state.settings


async def get_db_session(request: Request) -> AsyncIterator[AsyncSession]:
    """Yield a scoped async SQLAlchemy session and roll back on unhandled errors."""
    session_factory: async_sessionmaker[AsyncSession] | None = (
        request.app.state.db_session_factory
    )
    if session_factory is None:
        raise ServiceUnavailableError(
            message="Database is not configured.",
            code="DATABASE_UNCONFIGURED",
        )

    async with session_factory() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise


def get_redis_client(request: Request) -> Redis:
    """Return the shared async Redis client from the application state."""
    client: Redis | None = request.app.state.redis_client
    if client is None:
        raise ServiceUnavailableError(
            message="Redis is not configured.",
            code="REDIS_UNCONFIGURED",
        )
    return client


def get_health_service(request: Request) -> HealthService:
    """Construct a HealthService bound to the current application resources."""
    settings: Settings = request.app.state.settings
    db_engine: AsyncEngine | None = request.app.state.db_engine
    redis_client: Redis | None = request.app.state.redis_client
    return HealthService(
        settings=settings,
        db_engine=db_engine,
        redis_client=redis_client,
    )
