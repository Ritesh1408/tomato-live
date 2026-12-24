"""FastAPI application entry point and ASGI middleware wiring."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
import logging
import re
import time
from uuid import uuid4

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.api.errors import register_exception_handlers
from app.api.router import build_api_router
from app.core.config import Settings, get_settings
from app.core.database import create_db_engine, create_session_factory, dispose_db_engine
from app.core.logging import configure_logging, request_id_var
from app.core.redis import close_redis_client, create_redis_client
from app.core.security import warm_password_hasher
from app.services.tracking_hub import OrderTrackingHub
from app.workers.dispatch_worker import DispatchWorker

logger = logging.getLogger(__name__)
access_logger = logging.getLogger("app.access")

_REQUEST_ID_HEADER = b"x-request-id"
_SAFE_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")


class RequestContextMiddleware:
    """Pure ASGI middleware that attaches `X-Request-ID` and logs request latency."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Assign a correlation ID per HTTP request and emit an access log entry."""
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return

        request_id = _resolve_request_id(scope.get("headers", ()))
        scope.setdefault("state", {})["request_id"] = request_id
        token = request_id_var.set(request_id)
        started = time.perf_counter()
        status_code = 500

        async def send_with_request_id(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = int(message["status"])
                headers = MutableHeaders(scope=message)
                headers["X-Request-ID"] = request_id
            await send(message)

        try:
            await self._app(scope, receive, send_with_request_id)
        finally:
            duration_ms = (time.perf_counter() - started) * 1000
            access_logger.info(
                "%s %s -> %s (%.2fms)",
                _sanitize_log_value(str(scope.get("method", "-"))),
                _sanitize_log_value(str(scope.get("path", "-"))),
                status_code,
                duration_ms,
            )
            request_id_var.reset(token)


def _sanitize_log_value(value: str) -> str:
    """Replace ASCII control characters (including CR/LF) to prevent log forging."""
    return _CONTROL_CHAR_RE.sub("?", value)


def _resolve_request_id(headers: list[tuple[bytes, bytes]] | tuple[tuple[bytes, bytes], ...]) -> str:
    """Reuse a validated incoming `X-Request-ID` header or generate a new UUID hex."""
    for key, value in headers:
        if key.lower() == _REQUEST_ID_HEADER:
            candidate = value.decode("latin-1").strip()
            if _SAFE_REQUEST_ID_RE.match(candidate):
                return candidate
            break
    return uuid4().hex


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Initialize and cleanly tear down async PostgreSQL and Redis resources."""
    settings: Settings = app.state.settings
    configure_logging(log_level=settings.log_level, log_format=settings.log_format)
    warm_password_hasher()

    if settings.database_url is not None:
        engine = create_db_engine(settings)
        app.state.db_engine = engine
        app.state.db_session_factory = create_session_factory(engine)
        logger.info("Initialized async PostgreSQL engine.")
    else:
        logger.warning("DATABASE_URL is not configured; database readiness will report unconfigured.")

    if settings.redis_url is not None:
        app.state.redis_client = create_redis_client(settings)
        app.state.tracking_hub = OrderTrackingHub(
            redis_client=app.state.redis_client,
            channel=f"{settings.redis_key_prefix}:tracking:events",
            subscriber_queue_size=settings.tracking_subscriber_queue_size,
            max_subscribers=settings.tracking_max_subscribers,
        )
        logger.info("Initialized async Redis client.")
    else:
        logger.warning("REDIS_URL is not configured; Redis readiness will report unconfigured.")

    worker_stop_event: asyncio.Event | None = None
    worker_task: asyncio.Task[None] | None = None
    if (
        settings.dispatch_worker_enabled
        and app.state.db_session_factory is not None
        and app.state.redis_client is not None
        and app.state.dispatch_worker_task is None
    ):
        worker_stop_event = asyncio.Event()
        worker = DispatchWorker(
            session_factory=app.state.db_session_factory,
            redis_client=app.state.redis_client,
            settings=settings,
        )
        worker_task = asyncio.create_task(
            worker.run_forever(worker_stop_event),
            name="dispatch-worker",
        )
        app.state.dispatch_worker_task = worker_task
    elif settings.dispatch_worker_enabled:
        logger.warning(
            "DISPATCH_WORKER_ENABLED is true, but PostgreSQL or Redis is unconfigured; worker not started."
        )

    logger.info(
        "Started %s v%s (env=%s)",
        settings.app_name,
        settings.app_version,
        settings.app_env,
    )

    try:
        yield
    finally:
        if worker_stop_event is not None and worker_task is not None:
            worker_stop_event.set()
            try:
                await asyncio.wait_for(worker_task, timeout=5.0)
            except TimeoutError:
                worker_task.cancel()
                with suppress(asyncio.CancelledError):
                    await worker_task
            app.state.dispatch_worker_task = None

        tracking_hub: OrderTrackingHub | None = app.state.tracking_hub
        redis_client = app.state.redis_client
        db_engine = app.state.db_engine
        app.state.tracking_hub = None
        app.state.redis_client = None
        app.state.db_engine = None
        app.state.db_session_factory = None

        try:
            if tracking_hub is not None:
                await tracking_hub.close()
            if redis_client is not None:
                await close_redis_client(redis_client)
                logger.info("Closed async Redis client.")
        finally:
            if db_engine is not None:
                await dispose_db_engine(db_engine)
                logger.info("Disposed async PostgreSQL engine.")


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure the Tomato Live FastAPI application instance."""
    resolved_settings = settings or get_settings()
    configure_logging(
        log_level=resolved_settings.log_level,
        log_format=resolved_settings.log_format,
    )

    application = FastAPI(
        title=resolved_settings.app_name,
        version=resolved_settings.app_version,
        debug=resolved_settings.debug,
        lifespan=lifespan,
    )

    application.state.settings = resolved_settings
    application.state.db_engine = None
    application.state.db_session_factory = None
    application.state.redis_client = None
    application.state.tracking_hub = None
    application.state.dispatch_worker_task = None

    register_exception_handlers(application)

    if resolved_settings.cors_origins:
        application.add_middleware(
            CORSMiddleware,
            allow_origins=resolved_settings.cors_origins,
            allow_credentials="*" not in resolved_settings.cors_origins,
            allow_methods=["*"],
            allow_headers=["*"],
        )

    # Added last so it runs outermost and attaches X-Request-ID to all HTTP responses.
    application.add_middleware(RequestContextMiddleware)

    application.include_router(build_api_router(resolved_settings.api_v1_prefix))
    return application


app = create_app()
