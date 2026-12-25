"""Shared pytest fixtures for unit and PostgreSQL-backed integration tests."""

from collections.abc import AsyncIterator
from decimal import Decimal
import secrets
from uuid import UUID, uuid4

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
import pytest
from sqlalchemy import delete, or_, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from redis.asyncio import Redis

from app.core.config import Settings, get_settings
from app.core.database import create_session_factory
from app.core.redis import close_redis_client, create_redis_client
from app.core.security import create_access_token, hash_password_async
from app.main import create_app
from app.models.dispatch import DispatchJob, RiderOffer
from app.models.order import Order
from app.models.payment_webhook_event import PaymentWebhookEvent
from app.models.restaurant_profile import RestaurantProfile
from app.models.rider_profile import RiderProfile
from app.models.route import DeliveryRoute, RouteStop
from app.models.user import User, UserRole
from app.services.tracking_hub import OrderTrackingHub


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
def test_event_prefix() -> str:
    """Return a unique provider event ID prefix used to clean up webhook test rows."""
    return f"tl-evt-{uuid4().hex[:12]}"


@pytest.fixture
def webhook_secret() -> str:
    """Generate an ephemeral per-test webhook signing secret (never hardcoded)."""
    return f"whsec_test_{secrets.token_urlsafe(24)}"


@pytest.fixture
def test_redis_prefix() -> str:
    """Return an isolated Redis key prefix deleted cleanly after each test."""
    return f"tomato:test:{uuid4().hex[:12]}"


@pytest.fixture
def db_settings(webhook_secret: str, test_redis_prefix: str) -> Settings:
    """Build isolated Settings backed by the configured local PostgreSQL and Redis URLs."""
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
        redis_url=base.redis_url,
        redis_key_prefix=test_redis_prefix,
        jwt_secret_key=secrets.token_urlsafe(48),
        jwt_access_token_expire_minutes=60,
        jwt_issuer="tomato-live-test",
        payment_webhook_secret=webhook_secret,
        payment_webhook_tolerance_seconds=300,
    )


@pytest.fixture
async def db_redis_client(
    db_settings: Settings,
    test_redis_prefix: str,
) -> AsyncIterator[Redis | None]:
    """Provide a per-test async Redis client that cleans up only its isolated prefix keys."""
    if db_settings.redis_url is None:
        yield None
        return
    client = create_redis_client(db_settings)
    try:
        yield client
    finally:
        try:
            keys_to_delete: list[str] = []
            async for key in client.scan_iter(match=f"{test_redis_prefix}:*"):
                keys_to_delete.append(key)
            if keys_to_delete:
                await client.delete(*keys_to_delete)
        finally:
            await close_redis_client(client)


@pytest.fixture
async def db_engine(
    db_settings: Settings,
    test_email_prefix: str,
    test_event_prefix: str,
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
            order_ids: list[UUID] = []
            if user_ids:
                order_ids_stmt = select(Order.id).where(
                    or_(
                        Order.customer_id.in_(user_ids),
                        Order.restaurant_id.in_(user_ids),
                    )
                )
                order_ids = list((await session.execute(order_ids_stmt)).scalars().all())

            if order_ids:
                await session.execute(
                    delete(RouteStop).where(RouteStop.order_id.in_(order_ids))
                )
                await session.execute(
                    delete(RiderOffer).where(RiderOffer.order_id.in_(order_ids))
                )
                await session.execute(
                    delete(DispatchJob).where(DispatchJob.order_id.in_(order_ids))
                )
                await session.execute(
                    delete(PaymentWebhookEvent).where(
                        or_(
                            PaymentWebhookEvent.order_id.in_(order_ids),
                            PaymentWebhookEvent.provider_event_id.like(f"{test_event_prefix}%"),
                        )
                    )
                )
                await session.execute(delete(Order).where(Order.id.in_(order_ids)))
            else:
                await session.execute(
                    delete(PaymentWebhookEvent).where(
                        PaymentWebhookEvent.provider_event_id.like(f"{test_event_prefix}%")
                    )
                )

            if user_ids:
                await session.execute(
                    delete(DeliveryRoute).where(DeliveryRoute.rider_id.in_(user_ids))
                )
                await session.execute(delete(User).where(User.id.in_(user_ids)))
            await session.commit()
        await engine.dispose()


@pytest.fixture
def db_session_factory(db_engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Provide an async session factory bound to the per-test NullPool engine."""
    return create_session_factory(db_engine)


@pytest.fixture
async def db_app(
    db_settings: Settings,
    db_engine: AsyncEngine,
    db_session_factory: async_sessionmaker[AsyncSession],
    db_redis_client: Redis | None,
) -> AsyncIterator[FastAPI]:
    """Create a FastAPI app attached directly to the per-test PostgreSQL and Redis instances."""
    application = create_app(db_settings)
    application.state.db_engine = db_engine
    application.state.db_session_factory = db_session_factory
    application.state.redis_client = db_redis_client
    hub = (
        OrderTrackingHub(
            redis_client=db_redis_client,
            channel=f"{db_settings.redis_key_prefix}:tracking:events",
            subscriber_queue_size=db_settings.tracking_subscriber_queue_size,
            max_subscribers=db_settings.tracking_max_subscribers,
        )
        if db_redis_client is not None
        else None
    )
    application.state.tracking_hub = hub
    try:
        yield application
    finally:
        if application.state.tracking_hub is not None:
            await application.state.tracking_hub.close()
            application.state.tracking_hub = None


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
        is_available: bool = True,
        capacity: int = 2,
        create_rider_profile: bool = True,
        create_restaurant_profile: bool = True,
        pickup_latitude: Decimal | None = None,
        pickup_longitude: Decimal | None = None,
        pickup_address: str | None = None,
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
            await session.flush()
            if role == UserRole.RIDER and create_rider_profile:
                session.add(
                    RiderProfile(
                        user_id=user.id,
                        is_available=is_available,
                        capacity=capacity,
                    )
                )
            elif role == UserRole.RESTAURANT and create_restaurant_profile:
                session.add(
                    RestaurantProfile(
                        user_id=user.id,
                        pickup_latitude=pickup_latitude,
                        pickup_longitude=pickup_longitude,
                        pickup_address=pickup_address,
                    )
                )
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
