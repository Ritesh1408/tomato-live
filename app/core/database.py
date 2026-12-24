"""Async SQLAlchemy 2.x engine and session factory helpers for PostgreSQL."""

import asyncio

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.core.config import Settings


def create_db_engine(settings: Settings) -> AsyncEngine:
    """Create an async SQLAlchemy engine configured for PostgreSQL via asyncpg."""
    return create_async_engine(
        settings.require_database_url(),
        echo=settings.db_echo,
        pool_pre_ping=True,
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_max_overflow,
        pool_recycle=settings.db_pool_recycle_seconds,
        connect_args={"timeout": settings.db_connect_timeout_seconds},
    )


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Create an async session factory bound to the given engine."""
    return async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        autoflush=False,
        expire_on_commit=False,
    )


async def dispose_db_engine(engine: AsyncEngine) -> None:
    """Cleanly dispose of all pooled database connections."""
    await engine.dispose()


async def ping_database(engine: AsyncEngine, timeout_seconds: float) -> None:
    """Execute a lightweight connectivity check (`SELECT 1`) with a timeout."""

    async def _probe() -> None:
        async with engine.connect() as connection:
            await connection.execute(text("SELECT 1"))

    await asyncio.wait_for(_probe(), timeout=timeout_seconds)
