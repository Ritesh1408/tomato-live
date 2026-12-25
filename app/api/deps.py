"""Reusable async FastAPI dependency providers for DB, Redis, auth, and services."""

from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import Depends, Request, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from app.api.errors import (
    ForbiddenError,
    NotFoundError,
    ServiceUnavailableError,
    UnauthorizedError,
)
from app.core.config import Settings
from app.core.rate_limiter import (
    RateLimitPolicy,
    RedisRateLimiter,
    extract_client_ip,
)
from app.integrations.llm_provider import LLMProvider, create_llm_provider
from app.models.user import User, UserRole
from app.repositories.conversation_repository import ConversationRepository
from app.repositories.dispatch_queue import DispatchQueue
from app.repositories.dispatch_repository import DispatchRepository, OfferRepository
from app.repositories.order_repository import OrderRepository
from app.repositories.payment_webhook_event_repository import (
    PaymentWebhookEventRepository,
)
from app.repositories.restaurant_repository import RestaurantRepository
from app.repositories.rider_location_repository import RiderLocationRepository
from app.repositories.rider_repository import RiderRepository
from app.repositories.route_repository import RouteRepository
from app.repositories.tracking_repository import TrackingEventRepository
from app.repositories.user_repository import UserRepository
from app.services.auth_service import AuthService
from app.services.delay_classifier import DelayClassifier, DelayClassifierConfig
from app.services.dispatch_service import DispatchService
from app.services.eta_service import EtaService
from app.services.eval_service import EvalService
from app.services.health_service import HealthService
from app.services.order_service import OrderService
from app.services.payment_service import PaymentService
from app.services.restaurant_service import RestaurantService
from app.services.rider_service import RiderService
from app.services.support_service import SupportService
from app.services.support_tools import SupportToolExecutor
from app.services.surge_service import SurgeService
from app.services.tracking_hub import OrderTrackingHub
from app.services.tracking_service import OrderTrackingPublisher, OrderTrackingService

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


def get_restaurant_repository(
    session: Annotated[AsyncSession, Depends(get_db_session)],
) -> RestaurantRepository:
    """Provide a request-scoped RestaurantRepository."""
    return RestaurantRepository(session)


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
    restaurants: Annotated[RestaurantRepository, Depends(get_restaurant_repository)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> AuthService:
    """Provide a request-scoped AuthService."""
    return AuthService(
        session=session,
        users=users,
        riders=riders,
        restaurants=restaurants,
        settings=settings,
    )


def get_dispatch_repository(
    session: Annotated[AsyncSession, Depends(get_db_session)],
) -> DispatchRepository:
    """Provide a request-scoped DispatchRepository."""
    return DispatchRepository(session)


def get_offer_repository(
    session: Annotated[AsyncSession, Depends(get_db_session)],
) -> OfferRepository:
    """Provide a request-scoped OfferRepository."""
    return OfferRepository(session)


def get_dispatch_queue(
    request: Request,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> DispatchQueue:
    """Provide a DispatchQueue bound to the shared app Redis client."""
    client: Redis | None = request.app.state.redis_client
    return DispatchQueue(
        client,
        key_prefix=settings.redis_key_prefix,
        stream_maxlen=settings.dispatch_stream_maxlen,
    )


def get_eta_service(
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> EtaService:
    """Provide the configured straight-line Haversine EtaService."""
    return EtaService(
        avg_speed_kmh=settings.eta_avg_speed_kmh,
        prep_buffer_minutes=settings.eta_prep_buffer_minutes,
        freshness_seconds=settings.rider_location_freshness_seconds,
    )


def get_tracking_repository(
    request: Request,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> TrackingEventRepository:
    """Provide a TrackingEventRepository bound to the shared app Redis client."""
    client: Redis | None = request.app.state.redis_client
    return TrackingEventRepository(
        client,
        key_prefix=settings.redis_key_prefix,
        stream_maxlen=settings.tracking_stream_maxlen,
        stream_ttl_seconds=settings.tracking_stream_ttl_seconds,
    )


def get_tracking_publisher(
    tracking_repo: Annotated[TrackingEventRepository, Depends(get_tracking_repository)],
    eta_service: Annotated[EtaService, Depends(get_eta_service)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> OrderTrackingPublisher:
    """Provide a best-effort OrderTrackingPublisher."""
    return OrderTrackingPublisher(
        tracking_repo=tracking_repo,
        eta_service=eta_service,
        freshness_seconds=settings.rider_location_freshness_seconds,
    )


def get_tracking_hub(
    request: Request,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> OrderTrackingHub:
    """Return the shared per-process OrderTrackingHub (creating lazily if needed)."""
    hub: OrderTrackingHub | None = getattr(request.app.state, "tracking_hub", None)
    if hub is None:
        hub = OrderTrackingHub(
            redis_client=request.app.state.redis_client,
            channel=f"{settings.redis_key_prefix}:tracking:events",
            subscriber_queue_size=settings.tracking_subscriber_queue_size,
            max_subscribers=settings.tracking_max_subscribers,
        )
        request.app.state.tracking_hub = hub
    return hub


def get_tracking_service(
    request: Request,
    locations: Annotated[RiderLocationRepository, Depends(get_rider_location_repository)],
    tracking_repo: Annotated[TrackingEventRepository, Depends(get_tracking_repository)],
    tracking_hub: Annotated[OrderTrackingHub, Depends(get_tracking_hub)],
    eta_service: Annotated[EtaService, Depends(get_eta_service)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> OrderTrackingService:
    """Provide an OrderTrackingService without holding a DB session across SSE streams."""
    session_factory: async_sessionmaker[AsyncSession] | None = (
        request.app.state.db_session_factory
    )
    if session_factory is None:
        raise ServiceUnavailableError(
            message="Database is not configured.",
            code="DATABASE_UNCONFIGURED",
        )
    return OrderTrackingService(
        session_factory=session_factory,
        locations=locations,
        tracking_repo=tracking_repo,
        tracking_hub=tracking_hub,
        eta_service=eta_service,
        settings=settings,
    )


def get_route_repository(
    session: Annotated[AsyncSession, Depends(get_db_session)],
) -> RouteRepository:
    """Provide a request-scoped RouteRepository."""
    return RouteRepository(session)


def get_order_service(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    orders: Annotated[OrderRepository, Depends(get_order_repository)],
    users: Annotated[UserRepository, Depends(get_user_repository)],
    restaurants: Annotated[RestaurantRepository, Depends(get_restaurant_repository)],
    locations: Annotated[RiderLocationRepository, Depends(get_rider_location_repository)],
    dispatch_jobs: Annotated[DispatchRepository, Depends(get_dispatch_repository)],
    offers: Annotated[OfferRepository, Depends(get_offer_repository)],
    routes: Annotated[RouteRepository, Depends(get_route_repository)],
    dispatch_queue: Annotated[DispatchQueue, Depends(get_dispatch_queue)],
    tracking_publisher: Annotated[OrderTrackingPublisher, Depends(get_tracking_publisher)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> OrderService:
    """Provide a request-scoped OrderService."""
    return OrderService(
        session=session,
        orders=orders,
        users=users,
        dispatch_jobs=dispatch_jobs,
        offers=offers,
        dispatch_queue=dispatch_queue,
        dispatch_max_attempts=settings.dispatch_max_attempts,
        restaurants=restaurants,
        locations=locations,
        tracking_publisher=tracking_publisher,
        routes=routes,
        route_intermediate_dwell_minutes=settings.route_intermediate_dwell_minutes,
    )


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
    orders: Annotated[OrderRepository, Depends(get_order_repository)],
    restaurants: Annotated[RestaurantRepository, Depends(get_restaurant_repository)],
    routes: Annotated[RouteRepository, Depends(get_route_repository)],
    tracking_publisher: Annotated[OrderTrackingPublisher, Depends(get_tracking_publisher)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> RiderService:
    """Provide a request-scoped RiderService."""
    return RiderService(
        riders=riders,
        locations=locations,
        settings=settings,
        orders=orders,
        restaurants=restaurants,
        tracking_publisher=tracking_publisher,
        routes=routes,
    )


def get_restaurant_service(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    restaurants: Annotated[RestaurantRepository, Depends(get_restaurant_repository)],
    orders: Annotated[OrderRepository, Depends(get_order_repository)],
    dispatch_jobs: Annotated[DispatchRepository, Depends(get_dispatch_repository)],
    dispatch_queue: Annotated[DispatchQueue, Depends(get_dispatch_queue)],
) -> RestaurantService:
    """Provide a request-scoped RestaurantService."""
    return RestaurantService(
        session=session,
        restaurants=restaurants,
        orders=orders,
        dispatch_jobs=dispatch_jobs,
        dispatch_queue=dispatch_queue,
    )


def get_surge_service(
    request: Request,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> SurgeService:
    """Provide a SurgeService bound to the shared app Redis client."""
    return SurgeService(
        redis_client=request.app.state.redis_client,
        settings=settings,
    )


def get_dispatch_service(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    orders: Annotated[OrderRepository, Depends(get_order_repository)],
    riders: Annotated[RiderRepository, Depends(get_rider_repository)],
    restaurants: Annotated[RestaurantRepository, Depends(get_restaurant_repository)],
    locations: Annotated[RiderLocationRepository, Depends(get_rider_location_repository)],
    dispatch_jobs: Annotated[DispatchRepository, Depends(get_dispatch_repository)],
    offers: Annotated[OfferRepository, Depends(get_offer_repository)],
    routes: Annotated[RouteRepository, Depends(get_route_repository)],
    queue: Annotated[DispatchQueue, Depends(get_dispatch_queue)],
    tracking_publisher: Annotated[OrderTrackingPublisher, Depends(get_tracking_publisher)],
    surge_service: Annotated[SurgeService, Depends(get_surge_service)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> DispatchService:
    """Provide a request-scoped DispatchService."""
    return DispatchService(
        session=session,
        orders=orders,
        riders=riders,
        restaurants=restaurants,
        locations=locations,
        dispatch_jobs=dispatch_jobs,
        offers=offers,
        queue=queue,
        settings=settings,
        tracking_publisher=tracking_publisher,
        surge_service=surge_service,
        routes=routes,
    )


def get_conversation_repository(
    request: Request,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> ConversationRepository:
    """Provide a bounded Redis-backed ConversationRepository."""
    return ConversationRepository(
        request.app.state.redis_client,
        key_prefix=settings.redis_key_prefix,
        max_history_messages=settings.support_max_history_messages,
        ttl_seconds=settings.support_conversation_ttl_seconds,
    )


def get_llm_provider(
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> LLMProvider:
    """Provide the configured provider-independent LLM client."""
    return create_llm_provider(settings)


def get_delay_classifier(
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> DelayClassifier:
    """Provide the deterministic DelayClassifier with configured thresholds."""
    return DelayClassifier(
        DelayClassifierConfig(
            acceptance_threshold_seconds=settings.delay_acceptance_threshold_seconds,
            prep_threshold_seconds=settings.delay_prep_threshold_seconds,
            assignment_threshold_seconds=settings.delay_assignment_threshold_seconds,
            freshness_seconds=settings.rider_location_freshness_seconds,
            stationary_window_seconds=settings.delay_stationary_window_seconds,
            stationary_distance_meters=settings.delay_stationary_distance_meters,
            eta_grace_minutes=settings.delay_eta_grace_minutes,
        )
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


def get_support_service(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    current_user: Annotated[User, Depends(get_current_user)],
    orders: Annotated[OrderRepository, Depends(get_order_repository)],
    users: Annotated[UserRepository, Depends(get_user_repository)],
    restaurants: Annotated[RestaurantRepository, Depends(get_restaurant_repository)],
    dispatch_jobs: Annotated[DispatchRepository, Depends(get_dispatch_repository)],
    locations: Annotated[RiderLocationRepository, Depends(get_rider_location_repository)],
    tracking_repo: Annotated[TrackingEventRepository, Depends(get_tracking_repository)],
    conversations: Annotated[ConversationRepository, Depends(get_conversation_repository)],
    eta_service: Annotated[EtaService, Depends(get_eta_service)],
    delay_classifier: Annotated[DelayClassifier, Depends(get_delay_classifier)],
    provider: Annotated[LLMProvider, Depends(get_llm_provider)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> SupportService:
    """Provide a request-scoped SupportService bound strictly to the authenticated caller."""
    executor = SupportToolExecutor(
        actor=current_user,
        session=session,
        orders=orders,
        users=users,
        restaurants=restaurants,
        dispatch_jobs=dispatch_jobs,
        locations=locations,
        tracking_repo=tracking_repo,
        eta_service=eta_service,
        delay_classifier=delay_classifier,
        settings=settings,
    )
    return SupportService(
        settings=settings,
        provider=provider,
        conversations=conversations,
        tool_executor=executor,
    )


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


@dataclass(frozen=True, slots=True)
class StreamAuthContext:
    """Validated user and token expiration timestamp for long-lived SSE connections."""

    user: User
    expires_at: datetime


async def get_stream_auth_for_roles(
    request: Request,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer_scheme)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> StreamAuthContext:
    """Authenticate a Bearer JWT using a short-lived DB session and return user + expiry."""
    if (
        credentials is None
        or credentials.scheme.lower() != "bearer"
        or not credentials.credentials
    ):
        raise UnauthorizedError(
            message="Bearer access token is required.",
            code="MISSING_TOKEN",
        )
    session_factory: async_sessionmaker[AsyncSession] | None = (
        request.app.state.db_session_factory
    )
    if session_factory is None:
        raise ServiceUnavailableError(
            message="Database is not configured.",
            code="DATABASE_UNCONFIGURED",
        )
    async with session_factory() as session:
        auth_service = AuthService(
            session=session,
            users=UserRepository(session),
            settings=settings,
        )
        user, expires_at = await auth_service.authenticate_token_with_expiry(
            credentials.credentials
        )
        return StreamAuthContext(user=user, expires_at=expires_at)


def require_eval_actors_enabled(
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> None:
    """Reject `/api/eval/actors` before acquiring a DB session when disabled."""
    if not settings.eval_actors_enabled:
        raise NotFoundError(
            message="Evaluator actor provisioning is disabled.",
            code="EVAL_ACTORS_DISABLED",
        )


def get_eval_service(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    locations: Annotated[RiderLocationRepository, Depends(get_rider_location_repository)],
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> EvalService:
    """Provide a request-scoped EvalService."""
    return EvalService(
        session=session,
        locations=locations,
        settings=settings,
    )


def require_stream_auth_roles(*allowed_roles: UserRole) -> Callable[..., Awaitable[StreamAuthContext]]:
    """Build an SSE auth+role dependency returning `StreamAuthContext` (DB session closed)."""
    allowed = frozenset(allowed_roles)

    async def _dependency(
        auth_ctx: Annotated[StreamAuthContext, Depends(get_stream_auth_for_roles)],
    ) -> StreamAuthContext:
        if auth_ctx.user.role not in allowed:
            raise ForbiddenError(
                message="You do not have permission to access this resource.",
                code="INSUFFICIENT_ROLE",
            )
        return auth_ctx

    return _dependency


def get_rate_limiter(
    request: Request,
    settings: Annotated[Settings, Depends(get_app_settings)],
) -> RedisRateLimiter:
    """Provide a distributed RedisRateLimiter bound to the shared app Redis client."""
    return RedisRateLimiter(
        request.app.state.redis_client,
        key_prefix=settings.redis_key_prefix,
        enabled=settings.rate_limit_enabled,
        fail_mode=settings.rate_limit_fail_mode,
    )


def resolve_rate_limit_policy(settings: Settings, policy_name: str) -> RateLimitPolicy:
    """Resolve a named rate-limit policy from current application settings."""
    policies = {
        "auth_login_ip": RateLimitPolicy(
            name="auth_login_ip",
            requests_per_minute=settings.rate_limit_auth_login_ip_rpm,
            burst=settings.rate_limit_auth_login_ip_burst,
        ),
        "auth_login_email": RateLimitPolicy(
            name="auth_login_email",
            requests_per_minute=settings.rate_limit_auth_login_email_rpm,
            burst=settings.rate_limit_auth_login_email_burst,
        ),
        "auth_register": RateLimitPolicy(
            name="auth_register",
            requests_per_minute=settings.rate_limit_auth_register_rpm,
            burst=settings.rate_limit_auth_register_burst,
        ),
        "support": RateLimitPolicy(
            name="support",
            requests_per_minute=settings.rate_limit_support_rpm,
            burst=settings.rate_limit_support_burst,
        ),
        "rider_location": RateLimitPolicy(
            name="rider_location",
            requests_per_minute=settings.rate_limit_rider_location_rpm,
            burst=settings.rate_limit_rider_location_burst,
        ),
        "orders_create": RateLimitPolicy(
            name="orders_create",
            requests_per_minute=settings.rate_limit_orders_create_rpm,
            burst=settings.rate_limit_orders_create_burst,
        ),
        "orders_status": RateLimitPolicy(
            name="orders_status",
            requests_per_minute=settings.rate_limit_orders_status_rpm,
            burst=settings.rate_limit_orders_status_burst,
        ),
        "rider_offers_list": RateLimitPolicy(
            name="rider_offers_list",
            requests_per_minute=settings.rate_limit_rider_offers_list_rpm,
            burst=settings.rate_limit_rider_offers_list_burst,
        ),
        "rider_offer_accept": RateLimitPolicy(
            name="rider_offer_accept",
            requests_per_minute=settings.rate_limit_rider_offer_accept_rpm,
            burst=settings.rate_limit_rider_offer_accept_burst,
        ),
        "order_track": RateLimitPolicy(
            name="order_track",
            requests_per_minute=settings.rate_limit_order_track_rpm,
            burst=settings.rate_limit_order_track_burst,
        ),
        "payment_webhook": RateLimitPolicy(
            name="payment_webhook",
            requests_per_minute=settings.rate_limit_payment_webhook_rpm,
            burst=settings.rate_limit_payment_webhook_burst,
        ),
        "payment_webhook_invalid": RateLimitPolicy(
            name="payment_webhook_invalid",
            requests_per_minute=settings.rate_limit_payment_webhook_invalid_rpm,
            burst=settings.rate_limit_payment_webhook_invalid_burst,
        ),
        "eval_actors": RateLimitPolicy(
            name="eval_actors",
            requests_per_minute=settings.rate_limit_eval_actors_rpm,
            burst=settings.rate_limit_eval_actors_burst,
        ),
    }
    return policies[policy_name]


def _apply_rate_limit_headers(response: Response, headers: dict[str, str]) -> None:
    if headers:
        response.headers.update(headers)


def rate_limit_ip(policy_name: str) -> Callable[..., Awaitable[None]]:
    """Build an unauthenticated IP-based rate-limit dependency."""

    async def _dependency(
        request: Request,
        response: Response,
        settings: Annotated[Settings, Depends(get_app_settings)],
        limiter: Annotated[RedisRateLimiter, Depends(get_rate_limiter)],
    ) -> None:
        client_ip = extract_client_ip(
            request,
            trusted_proxy_count=settings.rate_limit_trusted_proxy_count,
        )
        policy = resolve_rate_limit_policy(settings, policy_name)
        result = await limiter.enforce(policy=policy, subject=f"ip:{client_ip}")
        _apply_rate_limit_headers(response, result.headers())

    return _dependency


def rate_limit_user(policy_name: str) -> Callable[..., Awaitable[User]]:
    """Authenticate any user and enforce a per-user distributed rate limit."""

    async def _dependency(
        response: Response,
        current_user: Annotated[User, Depends(get_current_user)],
        settings: Annotated[Settings, Depends(get_app_settings)],
        limiter: Annotated[RedisRateLimiter, Depends(get_rate_limiter)],
    ) -> User:
        policy = resolve_rate_limit_policy(settings, policy_name)
        result = await limiter.enforce(policy=policy, subject=f"user:{current_user.id}")
        _apply_rate_limit_headers(response, result.headers())
        return current_user

    return _dependency


def require_roles_with_rate_limit(
    policy_name: str,
    *allowed_roles: UserRole,
) -> Callable[..., Awaitable[User]]:
    """Enforce role authorization before touching Redis for per-user rate limiting."""
    role_dep = require_roles(*allowed_roles)

    async def _dependency(
        response: Response,
        current_user: Annotated[User, Depends(role_dep)],
        settings: Annotated[Settings, Depends(get_app_settings)],
        limiter: Annotated[RedisRateLimiter, Depends(get_rate_limiter)],
    ) -> User:
        policy = resolve_rate_limit_policy(settings, policy_name)
        result = await limiter.enforce(policy=policy, subject=f"user:{current_user.id}")
        _apply_rate_limit_headers(response, result.headers())
        return current_user

    return _dependency


def require_rider_self_or_admin_with_rate_limit(
    policy_name: str,
    *,
    allow_admin: bool = True,
    denied_message: str = "You cannot access another rider's resource.",
) -> Callable[..., Awaitable[User]]:
    """Enforce role and rider self-ownership before touching Redis for rate limiting."""
    allowed_roles = (UserRole.RIDER, UserRole.ADMIN) if allow_admin else (UserRole.RIDER,)
    role_dep = require_roles(*allowed_roles)

    async def _dependency(
        id: UUID,
        response: Response,
        current_user: Annotated[User, Depends(role_dep)],
        settings: Annotated[Settings, Depends(get_app_settings)],
        limiter: Annotated[RedisRateLimiter, Depends(get_rate_limiter)],
    ) -> User:
        if current_user.role == UserRole.RIDER and current_user.id != id:
            raise ForbiddenError(
                message=denied_message,
                code="RIDER_ACCESS_DENIED",
            )
        policy = resolve_rate_limit_policy(settings, policy_name)
        result = await limiter.enforce(policy=policy, subject=f"user:{current_user.id}")
        _apply_rate_limit_headers(response, result.headers())
        return current_user

    return _dependency


def require_stream_auth_roles_with_rate_limit(
    policy_name: str,
    *allowed_roles: UserRole,
) -> Callable[..., Awaitable[StreamAuthContext]]:
    """Authenticate SSE caller (closing DB session), check role, then enforce rate limit."""
    stream_role_dep = require_stream_auth_roles(*allowed_roles)

    async def _dependency(
        request: Request,
        auth_ctx: Annotated[StreamAuthContext, Depends(stream_role_dep)],
        settings: Annotated[Settings, Depends(get_app_settings)],
        limiter: Annotated[RedisRateLimiter, Depends(get_rate_limiter)],
    ) -> StreamAuthContext:
        policy = resolve_rate_limit_policy(settings, policy_name)
        result = await limiter.enforce(policy=policy, subject=f"user:{auth_ctx.user.id}")
        request.state.rate_limit_headers = result.headers()
        return auth_ctx

    return _dependency
