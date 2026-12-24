"""Shared pytest fixtures for unit and PostgreSQL-backed integration tests."""

from collections.abc import AsyncIterator
import secrets
from uuid import UUID, uuid4

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
import pytest
from sqlalchemy import delete, or_, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.core.config import Settings, get_settings
from app.core.database import create_session_factory
from app.core.security import create_access_token, hash_password_async
from app.main import create_app
from app.models.order import Order
from app.models.user import User, UserRole


@pytest.fixture
def test_settings() -> Settings:
    """Provide isolated test settings without reading a local `.env` file."""
    return Settings(
        _env_file=None,
        app_env="test",
        debug=False,
        log_level="INFO",
        log_format="text",
        jwt_secret_key=secrets.token_urlsafe(48),
        jwt_access_token_expire_minutes=60,
        jwt_issuer="tomato-live-test",
    )


@pytest.fixture
def app(test_settings: Settings) -> FastAPI:
    """Create a fresh FastAPI application instance per test."""
    return create_app(test_settings)


@pytest.fixture
async def async_client(app: FastAPI) -> AsyncIterator[AsyncClient]:
    """Provide an async HTTPX client wired directly to the ASGI app."""
    transport = ASGITransport(app=app, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client


@pytest.fixture
def test_email_prefix() -> str:
    """Return a unique email prefix used to isolate and clean up DB integration test rows."""
    return f"tl-test-{uuid4().hex[:12]}"


@pytest.fixture
def db_settings() -> Settings:
    """Build isolated Settings backed by the configured local PostgreSQL URL."""
    base = get_settings()
    if base.database_url is None:
        pytest.skip("DATABASE_URL is not configured for PostgreSQL integration tests.")
    return Settings(
        _env_file=None,
        app_env="test",
        debug=False,
        log_level="INFO",
        log_format="text",
        database_url=base.database_url,
        jwt_secret_key=secrets.token_urlsafe(48),
        jwt_access_token_expire_minutes=60,
        jwt_issuer="tomato-live-test",
    )


@pytest.fixture
async def db_engine(
    db_settings: Settings,
    test_email_prefix: str,
) -> AsyncIterator[AsyncEngine]:
    """Create a NullPool async engine per test and clean up test-created rows on teardown."""
    engine = create_async_engine(
        db_settings.require_database_url(),
        poolclass=NullPool,
    )
    try:
        yield engine
    finally:
        session_factory = create_session_factory(engine)
        async with session_factory() as session:
            user_ids_stmt = select(User.id).where(User.email.like(f"{test_email_prefix}%"))
            user_ids = list((await session.execute(user_ids_stmt)).scalars().all())
            if user_ids:
                await session.execute(
                    delete(Order).where(
                        or_(
                            Order.customer_id.in_(user_ids),
                            Order.restaurant_id.in_(user_ids),
                        )
                    )
                )
                await session.execute(delete(User).where(User.id.in_(user_ids)))
                await session.commit()
        await engine.dispose()


@pytest.fixture
def db_session_factory(db_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Provide an async session factory bound to the per-test NullPool engine."""
    return create_session_factory(db_engine)


@pytest.fixture
def db_app(
    db_settings: Settings,
    db_engine: AsyncEngine,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> FastAPI:
    """Create a FastAPI app attached directly to the per-test PostgreSQL engine."""
    application = create_app(db_settings)
    application.state.db_engine = db_engine
    application.state.db_session_factory = db_session_factory
    return application


@pytest.fixture
async def db_client(db_app: FastAPI) -> AsyncIterator[AsyncClient]:
    """Provide an async HTTPX client wired to the PostgreSQL-backed FastAPI app."""
    transport = ASGITransport(app=db_app, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        yield client


@pytest.fixture
def create_test_user(
    db_session_factory: async_sessionmaker[AsyncSession],
    test_email_prefix: str,
):
    """Factory fixture to insert users directly (including ADMIN) with Argon2 hashes."""

    async def _factory(
        *,
        role: UserRole = UserRole.CUSTOMER,
        label: str = "user",
        password: str = "StrongPass!123",
        is_active: bool = True,
    ) -> User:
        email = f"{test_email_prefix}-{label}-{uuid4().hex[:6]}@example.com"
        password_hash = await hash_password_async(password)
        user = User(
            email=email,
            full_name=f"Test {role.value.title()} {label}",
            password_hash=password_hash,
            role=role,
            is_active=is_active,
        )
        async with db_session_factory() as session:
            session.add(user)
            await session.commit()
            await session.refresh(user)
            return user

    return _factory


@pytest.fixture
def auth_headers(db_settings: Settings):
    """Build Authorization Bearer headers for a given user."""

    def _builder(user_id: UUID, role: UserRole) -> dict[str, str]:
        token, _ = create_access_token(
            subject=user_id,
            role=role.value,
            settings=db_settings,
        )
        return {"Authorization": f"Bearer {token}"}

    return _builder
