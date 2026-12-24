"""Health-check service encapsulating liveness and dependency readiness probes."""

import asyncio
from collections.abc import Awaitable, Callable
import logging
import time

from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine

from app.core.config import Settings
from app.core.database import ping_database
from app.core.redis import ping_redis
from app.schemas.health import DependencyHealth, LivenessResponse, ReadinessResponse

logger = logging.getLogger(__name__)


class HealthService:
    """Evaluates process liveness and backing dependency readiness."""

    def __init__(
        self,
        settings: Settings,
        db_engine: AsyncEngine | None,
        redis_client: Redis | None,
    ) -> None:
        self._settings = settings
        self._db_engine = db_engine
        self._redis_client = redis_client

    def get_liveness(self) -> LivenessResponse:
        """Return lightweight liveness status without performing external I/O."""
        return LivenessResponse(
            status="ok",
            service=self._settings.app_name,
            version=self._settings.app_version,
            environment=self._settings.app_env,
        )

    async def check_readiness(self) -> tuple[ReadinessResponse, bool]:
        """Probe PostgreSQL and Redis concurrently and return readiness status."""
        timeout = self._settings.health_check_timeout_seconds

        db_check, redis_check = await asyncio.gather(
            self._probe(
                name="database",
                configured=self._db_engine is not None,
                probe=lambda: ping_database(self._db_engine, timeout),  # type: ignore[arg-type]
            ),
            self._probe(
                name="redis",
                configured=self._redis_client is not None,
                probe=lambda: ping_redis(self._redis_client, timeout),  # type: ignore[arg-type]
            ),
        )

        checks = {
            "database": db_check,
            "redis": redis_check,
        }
        is_ready = all(check.status == "up" for check in checks.values())
        response = ReadinessResponse(
            status="ok" if is_ready else "degraded",
            service=self._settings.app_name,
            version=self._settings.app_version,
            environment=self._settings.app_env,
            checks=checks,
        )
        return response, is_ready

    @staticmethod
    async def _probe(
        *,
        name: str,
        configured: bool,
        probe: Callable[[], Awaitable[None]],
    ) -> DependencyHealth:
        """Run a single dependency probe with latency tracking and safe error reporting."""
        if not configured:
            return DependencyHealth(status="unconfigured", error="Not configured.")

        started = time.perf_counter()
        try:
            await probe()
        except TimeoutError:
            elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
            logger.warning("Readiness probe timed out for dependency '%s'.", name)
            return DependencyHealth(
                status="down",
                latency_ms=elapsed_ms,
                error="Connection timed out.",
            )
        except Exception as exc:  # noqa: BLE001
            elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
            # Log only exception type to avoid leaking credentials from driver errors.
            logger.warning(
                "Readiness probe failed for dependency '%s' (%s).",
                name,
                type(exc).__name__,
            )
            return DependencyHealth(
                status="down",
                latency_ms=elapsed_ms,
                error="Dependency check failed.",
            )

        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)
        return DependencyHealth(status="up", latency_ms=elapsed_ms)
