"""Async dispatch worker consuming Redis Streams with durable outbox relay and expiry sweeps.

Run standalone on Windows PowerShell:
    .\\.venv\\Scripts\\python.exe -m app.workers.dispatch_worker
"""

import asyncio
import logging
import os
import signal
import time
from uuid import UUID, uuid4

from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings, get_settings
from app.core.database import create_db_engine, create_session_factory, dispose_db_engine
from app.core.logging import configure_logging
from app.core.redis import close_redis_client, create_redis_client
from app.repositories.dispatch_queue import DispatchQueue, DispatchQueueMessage
from app.repositories.dispatch_repository import DispatchRepository, OfferRepository
from app.repositories.order_repository import OrderRepository
from app.repositories.restaurant_repository import RestaurantRepository
from app.repositories.rider_location_repository import RiderLocationRepository
from app.repositories.rider_repository import RiderRepository
from app.repositories.route_repository import RouteRepository
from app.services.dispatch_service import DispatchService
from app.services.surge_service import SurgeService

logger = logging.getLogger(__name__)


class DispatchWorker:
    """Processes durable dispatch outbox jobs, offer expirations, and Redis Stream messages."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        redis_client: Redis,
        settings: Settings,
        consumer_name: str | None = None,
        scoped_order_ids: set[UUID] | frozenset[UUID] | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._redis = redis_client
        self._settings = settings
        self._consumer_name = consumer_name or f"worker-{os.getpid()}-{uuid4().hex[:8]}"
        # Optional test-only order allowlist; production always passes None (global polling).
        self._scoped_order_ids = (
            frozenset(scoped_order_ids) if scoped_order_ids is not None else None
        )
        self._queue = DispatchQueue(
            redis_client,
            key_prefix=settings.redis_key_prefix,
            stream_maxlen=settings.dispatch_stream_maxlen,
        )
        self._locations = RiderLocationRepository(
            redis_client,
            key_prefix=settings.redis_key_prefix,
        )
        self._surge = SurgeService(redis_client=redis_client, settings=settings)
        self._next_surge_refresh_monotonic = 0.0

    def _build_service(self, session: AsyncSession) -> DispatchService:
        return DispatchService(
            session=session,
            orders=OrderRepository(session),
            riders=RiderRepository(session),
            restaurants=RestaurantRepository(session),
            locations=self._locations,
            dispatch_jobs=DispatchRepository(session),
            offers=OfferRepository(session),
            queue=self._queue,
            settings=self._settings,
            surge_service=self._surge,
            routes=RouteRepository(session),
        )

    async def refresh_surge_once(self) -> int:
        """Compute and write spatial surge snapshots using one short-lived DB session."""
        if not self._surge.is_enabled:
            return 0
        async with self._session_factory() as session:
            count = await self._surge.refresh_snapshots(
                dispatch_jobs=DispatchRepository(session),
                orders=OrderRepository(session),
                riders=RiderRepository(session),
                locations=self._locations,
            )
            await session.commit()
            return count

    async def run_once(self, *, block_ms: int = 100) -> dict[str, int]:
        """Execute one sweep -> relay -> reclaim -> consume cycle (useful for tests/CLI)."""
        await self._queue.ensure_group()

        if self._surge.is_enabled and time.monotonic() >= self._next_surge_refresh_monotonic:
            await self.refresh_surge_once()
            self._next_surge_refresh_monotonic = (
                time.monotonic() + self._settings.surge_refresh_interval_seconds
            )

        async with self._session_factory() as session:
            expired = await self._build_service(session).sweep_expired_offers(
                order_ids=self._scoped_order_ids
            )

        async with self._session_factory() as session:
            relayed = await self._build_service(session).relay_pending_jobs(
                order_ids=self._scoped_order_ids
            )

        reclaimed_msgs = await self._queue.reclaim_idle_messages(
            consumer_name=self._consumer_name,
            min_idle_ms=self._settings.dispatch_stream_claim_idle_ms,
        )
        new_msgs = await self._queue.read_batch(
            consumer_name=self._consumer_name,
            count=10,
            block_ms=block_ms,
        )

        processed = 0
        for message in (*reclaimed_msgs, *new_msgs):
            if await self._handle_message(message):
                processed += 1

        return {
            "expired": expired,
            "relayed": relayed,
            "reclaimed": len(reclaimed_msgs),
            "processed": processed,
        }

    async def _handle_message(self, message: DispatchQueueMessage) -> bool:
        if (
            self._scoped_order_ids is not None
            and message.order_id not in self._scoped_order_ids
        ):
            return False
        try:
            async with self._session_factory() as session:
                service = self._build_service(session)
                outcome = await service.process_dispatch_job(order_id=message.order_id)
            await self._queue.ack(message.message_id)
            logger.info(
                "dispatch_message_handled message_id=%s order_id=%s result=%s",
                message.message_id,
                message.order_id,
                outcome.result,
            )
            return True
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "dispatch_message_transient_error message_id=%s order_id=%s error_type=%s",
                message.message_id,
                message.order_id,
                type(exc).__name__,
            )
            return False
        except Exception as exc:  # noqa: BLE001
            logger.exception(
                "dispatch_message_failed message_id=%s order_id=%s error_type=%s",
                message.message_id,
                message.order_id,
                type(exc).__name__,
            )
            return False

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        """Run the dispatch worker loop until `stop_event` is set."""
        logger.info(
            "dispatch_worker_started consumer=%s stream=%s group=%s",
            self._consumer_name,
            self._queue.stream_key,
            self._queue.group_name,
        )
        block_ms = max(100, int(self._settings.dispatch_poll_interval_seconds * 1000))
        try:
            while not stop_event.is_set():
                try:
                    await self.run_once(block_ms=block_ms)
                except asyncio.CancelledError:
                    raise
                except (RedisError, OSError, TimeoutError) as exc:
                    logger.warning(
                        "dispatch_worker_cycle_error error_type=%s",
                        type(exc).__name__,
                    )
                    try:
                        await asyncio.wait_for(
                            stop_event.wait(),
                            timeout=self._settings.dispatch_poll_interval_seconds,
                        )
                    except TimeoutError:
                        pass
                except Exception as exc:  # noqa: BLE001
                    logger.exception(
                        "dispatch_worker_unexpected_error error_type=%s",
                        type(exc).__name__,
                    )
                    try:
                        await asyncio.wait_for(
                            stop_event.wait(),
                            timeout=self._settings.dispatch_poll_interval_seconds,
                        )
                    except TimeoutError:
                        pass
        finally:
            logger.info("dispatch_worker_stopped consumer=%s", self._consumer_name)


async def _run_standalone() -> None:
    settings = get_settings()
    configure_logging(log_level=settings.log_level, log_format=settings.log_format)

    engine = create_db_engine(settings)
    session_factory = create_session_factory(engine)
    redis_client = create_redis_client(settings)
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            # Windows ProactorEventLoop does not support loop.add_signal_handler.
            def _request_stop(_signum: int, _frame: object) -> None:
                if not loop.is_closed():
                    loop.call_soon_threadsafe(stop_event.set)

            signal.signal(sig, _request_stop)

    worker = DispatchWorker(
        session_factory=session_factory,
        redis_client=redis_client,
        settings=settings,
    )
    try:
        await worker.run_forever(stop_event)
    finally:
        try:
            await close_redis_client(redis_client)
        finally:
            await dispose_db_engine(engine)


if __name__ == "__main__":
    try:
        asyncio.run(_run_standalone())
    except KeyboardInterrupt:
        pass
