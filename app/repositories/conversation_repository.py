"""Redis 5.0-compatible bounded conversation store with ownership checks and WATCH safety."""

from dataclasses import dataclass
from datetime import datetime, timezone
import json
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import WatchError


@dataclass(frozen=True, slots=True)
class StoredChatTurn:
    """Single safe user/assistant text turn stored in bounded conversation history."""

    role: str
    content: str
    timestamp: str


@dataclass(frozen=True, slots=True)
class SupportConversation:
    """Conversation record bound to one authenticated owner user ID."""

    conversation_id: UUID
    owner_id: UUID
    messages: list[StoredChatTurn]


class ConversationOwnershipError(Exception):
    """Raised when a conversation ID belongs to a different user."""


class ConversationRepository:
    """Stores bounded support conversations in Redis with TTL retention.

    Key layout: `{prefix}:support:conv:{conversation_id}` (JSON string + TTL).
    Uses `WATCH` / `MULTI` / `EXEC` so concurrent turns to the same conversation
    cannot lose messages or overwrite ownership. Never stores secrets, JWTs,
    webhook signatures, or raw internal tool payloads.
    """

    def __init__(
        self,
        redis_client: Redis | None,
        *,
        key_prefix: str = "tomato",
        max_history_messages: int = 20,
        ttl_seconds: int = 86_400,
    ) -> None:
        self._redis = redis_client
        self._prefix = key_prefix.strip().rstrip(":")
        self._max_history = max(2, max_history_messages)
        self._ttl_seconds = max(60, ttl_seconds)

    @property
    def is_configured(self) -> bool:
        """Return True when a Redis client is attached."""
        return self._redis is not None

    def key_for(self, conversation_id: UUID) -> str:
        """Return the namespaced Redis key holding one conversation."""
        return f"{self._prefix}:support:conv:{conversation_id}"

    async def load_for_owner(
        self,
        *,
        conversation_id: UUID,
        owner_id: UUID,
    ) -> SupportConversation | None:
        """Fetch an existing conversation verifying strict owner equality."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        raw = await self._redis.get(self.key_for(conversation_id))
        if raw is None:
            return None
        parsed = _parse_conversation(conversation_id, raw)
        if parsed.owner_id != owner_id:
            raise ConversationOwnershipError("Conversation belongs to a different user.")
        return parsed

    async def append_turn(
        self,
        *,
        conversation_id: UUID,
        owner_id: UUID,
        user_message: str,
        assistant_message: str,
        now: datetime | None = None,
    ) -> None:
        """Atomically append one user+assistant turn pair with bounded history and TTL."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        key = self.key_for(conversation_id)
        ts_iso = (now or datetime.now(tz=timezone.utc)).astimezone(timezone.utc).isoformat()
        new_turns = [
            {"role": "user", "content": user_message, "timestamp": ts_iso},
            {"role": "assistant", "content": assistant_message, "timestamp": ts_iso},
        ]

        async with self._redis.pipeline(transaction=True) as pipe:
            for _attempt in range(5):
                try:
                    await pipe.watch(key)
                    existing_raw = await pipe.get(key)
                    if existing_raw is None:
                        stored_messages = new_turns[-self._max_history :]
                        payload = {
                            "owner_id": str(owner_id),
                            "messages": stored_messages,
                        }
                    else:
                        parsed = json.loads(existing_raw)
                        if UUID(str(parsed["owner_id"])) != owner_id:
                            await pipe.unwatch()
                            raise ConversationOwnershipError(
                                "Conversation belongs to a different user."
                            )
                        prev = parsed.get("messages", [])
                        if not isinstance(prev, list):
                            prev = []
                        stored_messages = (prev + new_turns)[-self._max_history :]
                        payload = {
                            "owner_id": str(owner_id),
                            "messages": stored_messages,
                        }

                    pipe.multi()
                    pipe.set(
                        key,
                        json.dumps(payload, separators=(",", ":")),
                        ex=self._ttl_seconds,
                    )
                    await pipe.execute()
                    return
                except WatchError:
                    continue
        raise RuntimeError("Exceeded retry limit updating support conversation concurrently.")


def _parse_conversation(conversation_id: UUID, raw: str) -> SupportConversation:
    data = json.loads(raw)
    owner_id = UUID(str(data["owner_id"]))
    turns: list[StoredChatTurn] = []
    for item in data.get("messages", []):
        if (
            isinstance(item, dict)
            and item.get("role") in {"user", "assistant"}
            and isinstance(item.get("content"), str)
        ):
            turns.append(
                StoredChatTurn(
                    role=str(item["role"]),
                    content=str(item["content"]),
                    timestamp=str(item.get("timestamp", "")),
                )
            )
    return SupportConversation(
        conversation_id=conversation_id,
        owner_id=owner_id,
        messages=turns,
    )
