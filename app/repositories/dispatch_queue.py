"""Redis 5.0-compatible Streams queue for asynchronous order dispatch messages."""

from dataclasses import dataclass
import logging
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import ResponseError

logger = logging.getLogger(__name__)

_DEFAULT_GROUP = "dispatch-workers"
_DEFAULT_STREAM_MAXLEN = 50_000


@dataclass(frozen=True, slots=True)
class DispatchQueueMessage:
    """Single Redis Stream dispatch message."""

    message_id: str
    order_id: UUID
    dispatch_job_id: UUID | None


class DispatchQueue:
    """Manages Redis Streams dispatch publishing, consumer-group reads, and recovery."""

    def __init__(
        self,
        redis_client: Redis | None,
        *,
        key_prefix: str = "tomato",
        group_name: str = _DEFAULT_GROUP,
        stream_maxlen: int = _DEFAULT_STREAM_MAXLEN,
    ) -> None:
        self._redis = redis_client
        self._prefix = key_prefix.strip().rstrip(":")
        self._group_name = group_name
        self._stream_maxlen = max(100, stream_maxlen)

    @property
    def stream_key(self) -> str:
        """Return the namespaced Redis Stream key for dispatch jobs."""
        return f"{self._prefix}:dispatch:stream"

    @property
    def group_name(self) -> str:
        """Return the Redis Streams consumer group name."""
        return self._group_name

    @property
    def is_configured(self) -> bool:
        """Return True when a Redis client is attached."""
        return self._redis is not None

    async def ensure_group(self) -> None:
        """Idempotently create the dispatch consumer group and stream."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        try:
            await self._redis.xgroup_create(
                name=self.stream_key,
                groupname=self._group_name,
                id="0",
                mkstream=True,
            )
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def publish(self, *, dispatch_job_id: UUID, order_id: UUID) -> str:
        """Append a dispatch notification message to the bounded Redis Stream."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        message_id = await self._redis.xadd(
            self.stream_key,
            {
                "dispatch_job_id": str(dispatch_job_id),
                "order_id": str(order_id),
            },
            maxlen=self._stream_maxlen,
            approximate=True,
        )
        return str(message_id)

    async def read_batch(
        self,
        *,
        consumer_name: str,
        count: int = 10,
        block_ms: int = 1000,
    ) -> list[DispatchQueueMessage]:
        """Read new dispatch messages for a consumer group member."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        raw = await self._redis.xreadgroup(
            groupname=self._group_name,
            consumername=consumer_name,
            streams={self.stream_key: ">"},
            count=count,
            block=block_ms,
        )
        return _parse_stream_response(raw)

    async def reclaim_idle_messages(
        self,
        *,
        consumer_name: str,
        min_idle_ms: int = 30_000,
        count: int = 10,
    ) -> list[DispatchQueueMessage]:
        """Reclaim stalled pending messages using Redis 5.0-compatible `XPENDING` + `XCLAIM`."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        scan_count = max(count * 5, 50)
        pending_entries = await self._redis.xpending_range(
            name=self.stream_key,
            groupname=self._group_name,
            min="-",
            max="+",
            count=scan_count,
        )
        idle_ids = [
            str(entry["message_id"])
            for entry in pending_entries
            if int(entry.get("time_since_delivered", 0)) >= min_idle_ms
        ][:count]
        if not idle_ids:
            return []

        claimed = await self._redis.xclaim(
            name=self.stream_key,
            groupname=self._group_name,
            consumername=consumer_name,
            min_idle_time=min_idle_ms,
            message_ids=idle_ids,
        )
        return _parse_entries(claimed)

    async def ack(self, message_id: str) -> None:
        """Acknowledge a processed message in the consumer group."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        await self._redis.xack(self.stream_key, self._group_name, message_id)


def _parse_stream_response(raw: object) -> list[DispatchQueueMessage]:
    messages: list[DispatchQueueMessage] = []
    if not isinstance(raw, list):
        return messages
    for _stream_name, entries in raw:
        messages.extend(_parse_entries(entries))
    return messages


def _parse_entries(entries: object) -> list[DispatchQueueMessage]:
    messages: list[DispatchQueueMessage] = []
    if not isinstance(entries, list):
        return messages
    for entry in entries:
        if not isinstance(entry, (tuple, list)) or len(entry) != 2:
            continue
        message_id, fields = entry
        if not isinstance(fields, dict) or "order_id" not in fields:
            continue
        try:
            order_id = UUID(str(fields["order_id"]))
            raw_job_id = fields.get("dispatch_job_id")
            job_id = UUID(str(raw_job_id)) if raw_job_id else None
        except ValueError:
            logger.warning("Skipping malformed dispatch stream message id=%s", message_id)
            continue
        messages.append(
            DispatchQueueMessage(
                message_id=str(message_id),
                order_id=order_id,
                dispatch_job_id=job_id,
            )
        )
    return messages
