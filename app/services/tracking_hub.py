"""Multiplexed in-process Redis Pub/Sub fan-out hub for SSE tracking connections."""

import asyncio
from contextlib import suppress
from dataclasses import dataclass
import json
import logging
from typing import Literal
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.api.errors import ServiceUnavailableError
from app.repositories.tracking_repository import StoredTrackingEvent

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class HubMessage:
    """Message delivered to an order's local SSE subscriber queues."""

    kind: Literal["event", "resync"]
    event: StoredTrackingEvent | None = None


class OrderTrackingHub:
    """Maintains at most ONE Redis Pub/Sub listener task per process for all SSE clients.

    Routes order events strictly to queues registered for that `order_id` so unrelated
    orders never receive each other's updates. Uses bounded queues per subscriber to
    prevent unbounded memory growth from slow clients; on overflow, older entries are
    dropped and replaced with a `resync` marker triggering Redis Stream catch-up.
    """

    def __init__(
        self,
        *,
        redis_client: Redis | None,
        channel: str,
        subscriber_queue_size: int = 64,
        max_subscribers: int = 500,
    ) -> None:
        self._redis = redis_client
        self._channel = channel
        self._queue_size = max(4, subscriber_queue_size)
        self._max_subscribers = max(1, max_subscribers)
        self._subscribers: dict[UUID, set[asyncio.Queue[HubMessage]]] = {}
        self._listener_task: asyncio.Task[None] | None = None
        self._stop_event: asyncio.Event | None = None
        self._lock = asyncio.Lock()

    @property
    def is_configured(self) -> bool:
        """Return True when a Redis client is attached."""
        return self._redis is not None

    @property
    def subscriber_count(self) -> int:
        """Return total active local SSE subscriber queues across all orders."""
        return sum(len(queues) for queues in self._subscribers.values())

    @property
    def has_active_listener(self) -> bool:
        """Return True while the single shared Redis Pub/Sub listener task is running."""
        return self._listener_task is not None and not self._listener_task.done()

    async def subscribe(self, order_id: UUID) -> asyncio.Queue[HubMessage]:
        """Register a bounded queue for `order_id` and ensure the shared listener runs."""
        queue: asyncio.Queue[HubMessage] = asyncio.Queue(maxsize=self._queue_size)
        async with self._lock:
            if self.subscriber_count >= self._max_subscribers:
                raise ServiceUnavailableError(
                    message="Tracking stream capacity reached; please retry shortly.",
                    code="TRACKING_CAPACITY_EXCEEDED",
                )
            self._subscribers.setdefault(order_id, set()).add(queue)
            if self._redis is not None and (
                self._listener_task is None or self._listener_task.done()
            ):
                self._stop_event = asyncio.Event()
                self._listener_task = asyncio.create_task(
                    self._run_listener(self._stop_event),
                    name="order-tracking-hub-listener",
                )
        return queue

    async def unsubscribe(self, order_id: UUID, queue: asyncio.Queue[HubMessage]) -> None:
        """Unregister a subscriber queue and stop the listener when no subscribers remain."""
        task_to_stop: asyncio.Task[None] | None = None
        stop_event: asyncio.Event | None = None
        async with self._lock:
            queues = self._subscribers.get(order_id)
            if queues is not None:
                queues.discard(queue)
                if not queues:
                    del self._subscribers[order_id]
            if not self._subscribers and self._listener_task is not None:
                task_to_stop = self._listener_task
                stop_event = self._stop_event
                self._listener_task = None
                self._stop_event = None

        if stop_event is not None and task_to_stop is not None:
            stop_event.set()
            try:
                await asyncio.wait_for(task_to_stop, timeout=3.0)
            except (TimeoutError, asyncio.CancelledError):
                task_to_stop.cancel()
                with suppress(asyncio.CancelledError):
                    await task_to_stop

    async def close(self) -> None:
        """Clear all subscribers and cleanly shut down the shared Pub/Sub listener task."""
        async with self._lock:
            self._subscribers.clear()
            task_to_stop = self._listener_task
            stop_event = self._stop_event
            self._listener_task = None
            self._stop_event = None

        if stop_event is not None and task_to_stop is not None:
            stop_event.set()
            try:
                await asyncio.wait_for(task_to_stop, timeout=3.0)
            except TimeoutError:
                task_to_stop.cancel()
                with suppress(asyncio.CancelledError):
                    await task_to_stop

    def _enqueue_safely(self, queue: asyncio.Queue[HubMessage], message: HubMessage) -> None:
        try:
            queue.put_nowait(message)
        except asyncio.QueueFull:
            # Drop stale buffered updates and request a bounded stream resync.
            with suppress(asyncio.QueueEmpty):
                queue.get_nowait()
            with suppress(asyncio.QueueFull):
                queue.put_nowait(HubMessage(kind="resync"))

    def _dispatch_notification(self, raw_data: str) -> None:
        try:
            parsed = json.loads(raw_data)
            order_id = UUID(str(parsed["order_id"]))
            event = StoredTrackingEvent(
                event_id=str(parsed["event_id"]),
                order_id=order_id,
                event_name=str(parsed["event"]),
                payload_json=str(parsed["data"]),
            )
        except (ValueError, KeyError, TypeError):
            logger.warning("tracking_hub_malformed_notification")
            return

        queues = list(self._subscribers.get(order_id, ()))
        if not queues:
            return
        message = HubMessage(kind="event", event=event)
        for queue in queues:
            self._enqueue_safely(queue, message)

    def _broadcast_resync(self) -> None:
        resync = HubMessage(kind="resync")
        for queues in list(self._subscribers.values()):
            for queue in list(queues):
                self._enqueue_safely(queue, resync)

    async def _run_listener(self, stop_event: asyncio.Event) -> None:
        assert self._redis is not None
        backoff_seconds = 0.2
        should_resync = False

        logger.info("tracking_hub_listener_started channel=%s", self._channel)
        try:
            while not stop_event.is_set():
                pubsub = self._redis.pubsub(ignore_subscribe_messages=True)
                try:
                    await pubsub.subscribe(self._channel)
                    if should_resync:
                        # Catch up subscribers after any initial failure or Redis interruption.
                        self._broadcast_resync()
                    should_resync = False
                    backoff_seconds = 0.2

                    while not stop_event.is_set():
                        raw_msg = await pubsub.get_message(
                            ignore_subscribe_messages=True,
                            timeout=0.5,
                        )
                        if raw_msg is None:
                            continue
                        data = raw_msg.get("data")
                        if isinstance(data, str):
                            self._dispatch_notification(data)
                except asyncio.CancelledError:
                    raise
                except (RedisError, OSError, TimeoutError) as exc:
                    should_resync = True
                    logger.warning(
                        "tracking_hub_listener_error error_type=%s backoff_s=%s",
                        type(exc).__name__,
                        backoff_seconds,
                    )
                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=backoff_seconds)
                    except TimeoutError:
                        pass
                    backoff_seconds = min(backoff_seconds * 2.0, 2.0)
                finally:
                    with suppress(Exception):
                        await pubsub.unsubscribe(self._channel)
                    with suppress(Exception):
                        await pubsub.aclose()
        finally:
            logger.info("tracking_hub_listener_stopped channel=%s", self._channel)
