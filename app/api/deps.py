"""Reusable async FastAPI dependency providers for DB, Redis, auth, and services."""

from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Annotated

from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.api.errors import ForbiddenError, ServiceUnavailableError, UnauthorizedError
from app.core.config import Settings
from app.models.user import User, UserRole
from app.repositories.order_repository import OrderRepository
from app.repositories.payment_webhook_event_repository import (
    PaymentWebhookEventRepository,
)
from app.repositories.rider_location_repository import RiderLocationRepository
from app.repositories.rider_repository import RiderRepository
from app.repositories.user_repository import UserRepository
from app.services.auth_service import AuthService
from app.services.health_service import HealthService
from app.services.order_service import OrderService
from app.services.payment_service import PaymentService
from app.services.rider_service import RiderService

bearer_scheme = HTTPBearer(auto_error=False)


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


def get_user_repository(
    session: Annotated[AsyncSession, Depends(get_db_session)],
) -> UserRepository:
    """Provide a request-scoped UserRepository."""
    return UserRepository(session)


def get_order_repository(
    session: Annotated[AsyncSession, Depends(get_db_session)],
) -> OrderRepository:
    """Provide a request-scoped OrderRepository."""
    return OrderRepository(session)


def get_rider_repository(
    session: Annotated[AsyncSession, Depends(get_db_session)],
) -> RiderRepository:
    """Provide a request-scoped RiderRepository."""
    return RiderRepository(session)


def get_rider_location_repository(
    request: Request,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> RiderLocationRepository:
    """Provide a RiderLocationRepository bound to the shared app Redis client."""
    client: Redis | None = request.app.state.redis_client
    return RiderLocationRepository(client, key_prefix=settings.redis_key_prefix)


def get_auth_service(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    users: Annotated[UserRepository, Depends(get_user_repository)],
    riders: Annotated[RiderRepository, Depends(get_rider_repository)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> AuthService:
    """Provide a request-scoped AuthService."""
    return AuthService(
        session=session,
        users=users,
        riders=riders,
        settings=settings,
    )


def get_order_service(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    orders: Annotated[OrderRepository, Depends(get_order_repository)],
    users: Annotated[UserRepository, Depends(get_user_repository)],
) -> OrderService:
    """Provide a request-scoped OrderService."""
    return OrderService(session=session, orders=orders, users=users)


def get_payment_webhook_event_repository(
    session: Annotated[AsyncSession, Depends(get_db_session)],
) -> PaymentWebhookEventRepository:
    """Provide a request-scoped PaymentWebhookEventRepository."""
    return PaymentWebhookEventRepository(session)


def get_payment_service(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    orders: Annotated[OrderRepository, Depends(get_order_repository)],
    events: Annotated[
        PaymentWebhookEventRepository,
        Depends(get_payment_webhook_event_repository),
    ],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> PaymentService:
    """Provide a request-scoped PaymentService."""
    return PaymentService(
        session=session,
        orders=orders,
        events=events,
        settings=settings,
    )


def get_rider_service(
    riders: Annotated[RiderRepository, Depends(get_rider_repository)],
    locations: Annotated[RiderLocationRepository, Depends(get_rider_location_repository)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> RiderService:
    """Provide a request-scoped RiderService."""
    return RiderService(
        riders=riders,
        locations=locations,
        settings=settings,
    )


async def get_current_user(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer_scheme)],
    auth_service: Annotated[AuthService, Depends(get_auth_service)],
) -> User:
    """Extract and validate the Bearer JWT token and return the active user."""
    if (
        credentials is None
        or credentials.scheme.lower() != "bearer"
        or not credentials.credentials
    ):
        raise UnauthorizedError(
            message="Bearer access token is required.",
            code="MISSING_TOKEN",
        )
    return await auth_service.authenticate_token(credentials.credentials)


def require_roles(*allowed_roles: UserRole) -> Callable[..., Awaitable[User]]:
    """Build a dependency that enforces membership in the allowed user roles."""
    allowed = frozenset(allowed_roles)

    async def _dependency(
        current_user: Annotated[User, Depends(get_current_user)],
    ) -> User:
        if current_user.role not in allowed:
            raise ForbiddenError(
                message="You do not have permission to access this resource.",
                code="INSUFFICIENT_ROLE",
            )
        return current_user

    return _dependency
