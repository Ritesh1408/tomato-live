"""Redis 5.0-compatible bounded Streams and Pub/Sub repository for order tracking events."""

from dataclasses import dataclass
import json
import logging
import re
from uuid import UUID

from redis.asyncio import Redis

logger = logging.getLogger(__name__)

_MAX_STREAM_ID_LENGTH = 32
_STREAM_ID_RE = re.compile(r"^(\d{1,16})-(\d{1,12})$")


def parse_stream_id(raw_id: str | None) -> tuple[int, int] | None:
    """Parse a bounded Redis Stream ID (`<ms>-<seq>`) into a comparable integer tuple."""
    if not raw_id:
        return None
    cleaned = raw_id.strip()
    if len(cleaned) > _MAX_STREAM_ID_LENGTH:
        return None
    match = _STREAM_ID_RE.match(cleaned)
    if match is None:
        return None
    return int(match.group(1)), int(match.group(2))


@dataclass(frozen=True, slots=True)
class StoredTrackingEvent:
    """Single tracking event stored in a per-order bounded Redis Stream."""

    event_id: str
    order_id: UUID
    event_name: str
    payload_json: str


class TrackingEventRepository:
    """Persists bounded per-order tracking history in Redis Streams and notifies Pub/Sub.

    Key layout (namespaced by `key_prefix`, default `tomato`):
    - `{prefix}:tracking:order:{order_id}` (STREAM, `MAXLEN ~`, TTL): durable bounded replay
    - `{prefix}:tracking:events` (PUB/SUB channel): single multiplexed wakeup channel
    """

    def __init__(
        self,
        redis_client: Redis | None,
        *,
        key_prefix: str = "tomato",
        stream_maxlen: int = 100,
        stream_ttl_seconds: int = 86_400,
    ) -> None:
        self._redis = redis_client
        self._prefix = key_prefix.strip().rstrip(":")
        self._stream_maxlen = stream_maxlen
        self._stream_ttl_seconds = stream_ttl_seconds

    @property
    def is_configured(self) -> bool:
        """Return True when a Redis client is attached."""
        return self._redis is not None

    @property
    def pubsub_channel(self) -> str:
        """Return the shared Redis Pub/Sub channel notifying all local tracking hubs."""
        return f"{self._prefix}:tracking:events"

    def order_stream_key(self, order_id: UUID) -> str:
        """Return the bounded Redis Stream key holding events for one order."""
        return f"{self._prefix}:tracking:order:{order_id}"

    async def append_and_notify(
        self,
        *,
        order_id: UUID,
        event_name: str,
        payload_json: str,
    ) -> str:
        """Append event to bounded order stream (`MAXLEN ~`) and notify shared Pub/Sub channel."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")

        stream_key = self.order_stream_key(order_id)
        async with self._redis.pipeline(transaction=True) as pipe:
            pipe.xadd(
                stream_key,
                {"event": event_name, "data": payload_json},
                maxlen=self._stream_maxlen,
                approximate=True,
            )
            pipe.expire(stream_key, self._stream_ttl_seconds)
            results = await pipe.execute()

        event_id = str(results[0])
        notification = json.dumps(
            {
                "event_id": event_id,
                "order_id": str(order_id),
                "event": event_name,
                "data": payload_json,
            },
            separators=(",", ":"),
        )
        await self._redis.publish(self.pubsub_channel, notification)
        return event_id

    async def get_latest_event_id(self, order_id: UUID) -> str | None:
        """Return the newest Redis Stream ID for `order_id`, or None if stream is empty."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        entries = await self._redis.xrevrange(
            self.order_stream_key(order_id),
            max="+",
            min="-",
            count=1,
        )
        if not entries:
            return None
        return str(entries[0][0])

    async def read_events_after(
        self,
        *,
        order_id: UUID,
        last_event_id: str,
        limit: int = 100,
    ) -> tuple[list[StoredTrackingEvent], bool]:
        """Replay events strictly after `last_event_id` using Redis 5.0 `XRANGE`.

        Returns `(events, cursor_found)`. When `cursor_found` is False and the stream
        has newer entries whose IDs are strictly greater than `last_event_id` (meaning
        the caller's cursor was trimmed/evicted), the caller should send a fresh snapshot.
        """
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        parsed_cursor = parse_stream_id(last_event_id)
        if parsed_cursor is None:
            return [], False

        stream_key = self.order_stream_key(order_id)
        # Redis 5.0 XRANGE lacks exclusive `(` prefix, so include cursor and filter it out.
        raw_entries = await self._redis.xrange(
            stream_key,
            min=last_event_id,
            max="+",
            count=limit + 1,
        )
        if not raw_entries:
            latest_id = await self.get_latest_event_id(order_id)
            if latest_id is None:
                # If a real cursor now points to an expired/missing stream key, request snapshot resync.
                return [], parsed_cursor == (0, 0)
            latest_parsed = parse_stream_id(latest_id)
            return [], latest_parsed is None or latest_parsed <= parsed_cursor

        cursor_found = False
        events: list[StoredTrackingEvent] = []
        for entry_id, fields in raw_entries:
            entry_id_str = str(entry_id)
            if entry_id_str == last_event_id:
                cursor_found = True
                continue
            parsed_entry = parse_stream_id(entry_id_str)
            if parsed_entry is None or parsed_entry <= parsed_cursor:
                continue
            if not isinstance(fields, dict) or "event" not in fields or "data" not in fields:
                continue
            events.append(
                StoredTrackingEvent(
                    event_id=entry_id_str,
                    order_id=order_id,
                    event_name=str(fields["event"]),
                    payload_json=str(fields["data"]),
                )
            )
            if len(events) >= limit:
                break

        if not cursor_found:
            # Verify whether the cursor predates the oldest retained stream entry.
            oldest = await self._redis.xrange(stream_key, min="-", max="+", count=1)
            if oldest:
                oldest_parsed = parse_stream_id(str(oldest[0][0]))
                if oldest_parsed is not None and parsed_cursor < oldest_parsed:
                    return events, False
            return events, True

        return events, True

    async def read_recent_events(
        self,
        *,
        order_id: UUID,
        count: int = 50,
    ) -> list[StoredTrackingEvent]:
        """Return up to `count` recent tracking events in chronological order (oldest first)."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        raw_entries = await self._redis.xrevrange(
            self.order_stream_key(order_id),
            max="+",
            min="-",
            count=max(1, count),
        )
        events: list[StoredTrackingEvent] = []
        for entry_id, fields in reversed(raw_entries):
            if not isinstance(fields, dict) or "event" not in fields or "data" not in fields:
                continue
            events.append(
                StoredTrackingEvent(
                    event_id=str(entry_id),
                    order_id=order_id,
                    event_name=str(fields["event"]),
                    payload_json=str(fields["data"]),
                )
            )
        return events
