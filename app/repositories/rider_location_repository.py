"""Async Redis GEO, last-seen ZSET, and metadata repository for rider locations."""

from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import WatchError

# Redis GEOADD uses Web Mercator (EPSG:900913) and rejects latitudes outside +-85.05112878.
REDIS_GEO_MAX_LATITUDE = 85.05112878


@dataclass(frozen=True, slots=True)
class StoredRiderLocation:
    """Snapshot of a rider's latest location and metadata read from Redis."""

    rider_id: UUID
    lat: float
    lng: float
    last_seen_epoch: float
    recorded_at_iso: str
    is_available_cached: bool | None
    capacity_cached: int | None
    accuracy: float | None


def clamp_latitude_for_redis_geo(lat: float) -> float:
    """Clamp polar WGS-84 latitudes to Redis GEOADD's Web Mercator bounds."""
    if lat > REDIS_GEO_MAX_LATITUDE:
        return REDIS_GEO_MAX_LATITUDE
    if lat < -REDIS_GEO_MAX_LATITUDE:
        return -REDIS_GEO_MAX_LATITUDE
    return lat


class RiderLocationRepository:
    """Stores high-frequency rider coordinates and last-seen metadata in Redis.

    Key layout (namespaced by `key_prefix`, default `tomato`):
    - `{prefix}:riders:locations` (GEO / ZSET): member=`<rider_id>`, `(lng, lat)`
    - `{prefix}:riders:last_seen` (ZSET): member=`<rider_id>`, score=server UTC epoch float
    - `{prefix}:riders:meta:{rider_id}` (HASH): exact WGS-84 `lat`, `lng`, `last_seen`,
      `recorded_at`, `is_available`, `capacity`, and optional `accuracy`
    """

    def __init__(self, redis_client: Redis | None, *, key_prefix: str = "tomato") -> None:
        self._redis = redis_client
        self._prefix = key_prefix.strip().rstrip(":")

    @property
    def is_configured(self) -> bool:
        """Return True when a Redis client is attached."""
        return self._redis is not None

    @property
    def locations_key(self) -> str:
        """Return the Redis GEO sorted-set key holding rider coordinates."""
        return f"{self._prefix}:riders:locations"

    @property
    def last_seen_key(self) -> str:
        """Return the Redis sorted-set key tracking server UTC last-seen timestamps."""
        return f"{self._prefix}:riders:last_seen"

    def meta_key(self, rider_id: UUID) -> str:
        """Return the Redis hash key holding metadata for one rider."""
        return f"{self._prefix}:riders:meta:{rider_id}"

    async def update_location(
        self,
        *,
        rider_id: UUID,
        lat: float,
        lng: float,
        recorded_at: datetime,
        is_available: bool,
        capacity: int,
        accuracy: float | None = None,
    ) -> None:
        """Atomically update GEO coordinate, last-seen ZSET score, and rider metadata hash."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")

        member = str(rider_id)
        epoch = recorded_at.timestamp()
        geo_lat = clamp_latitude_for_redis_geo(lat)
        meta_key = self.meta_key(rider_id)

        meta_mapping: dict[str, str] = {
            "lat": repr(lat),
            "lng": repr(lng),
            "last_seen": repr(epoch),
            "recorded_at": recorded_at.isoformat(),
            "is_available": "1" if is_available else "0",
            "capacity": str(capacity),
        }
        if accuracy is not None:
            meta_mapping["accuracy"] = repr(accuracy)

        # WATCH meta_key + MULTI/EXEC keeps all three keys atomic and prevents
        # an older concurrent update from overwriting a strictly newer timestamp.
        async with self._redis.pipeline(transaction=True) as pipe:
            for _attempt in range(5):
                try:
                    await pipe.watch(meta_key)
                    existing_score = await pipe.zscore(self.last_seen_key, member)
                    if existing_score is not None and float(existing_score) > epoch:
                        await pipe.unwatch()
                        return

                    pipe.multi()
                    # Redis GEOADD requires longitude FIRST, latitude SECOND.
                    pipe.geoadd(self.locations_key, (lng, geo_lat, member))
                    pipe.zadd(self.last_seen_key, {member: epoch})
                    pipe.hset(meta_key, mapping=meta_mapping)
                    if accuracy is None:
                        pipe.hdel(meta_key, "accuracy")
                    await pipe.execute()
                    return
                except WatchError:
                    continue
            raise RuntimeError("Exceeded retry limit updating rider location concurrently.")

    async def get_last_seen_epoch(self, rider_id: UUID) -> float | None:
        """Fetch the rider's server-recorded UTC last-seen epoch timestamp, if present."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        score = await self._redis.zscore(self.last_seen_key, str(rider_id))
        return float(score) if score is not None else None

    async def get_location_snapshot(self, rider_id: UUID) -> StoredRiderLocation | None:
        """Read a rider's consistent location snapshot across meta, last_seen, and GEO."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        member = str(rider_id)
        async with self._redis.pipeline(transaction=False) as pipe:
            pipe.hgetall(self.meta_key(rider_id))
            pipe.zscore(self.last_seen_key, member)
            pipe.geopos(self.locations_key, member)
            data, zset_score, geo_positions = await pipe.execute()

        if (
            not data
            or zset_score is None
            or not geo_positions
            or geo_positions[0] is None
            or "lat" not in data
            or "lng" not in data
        ):
            return None

        raw_available = data.get("is_available")
        is_available_cached: bool | None = (
            raw_available == "1" if raw_available in {"0", "1"} else None
        )
        raw_capacity = data.get("capacity")
        capacity_cached = int(raw_capacity) if raw_capacity and raw_capacity.isdigit() else None
        raw_accuracy = data.get("accuracy")
        accuracy = float(raw_accuracy) if raw_accuracy is not None else None

        return StoredRiderLocation(
            rider_id=rider_id,
            lat=float(data["lat"]),
            lng=float(data["lng"]),
            last_seen_epoch=float(zset_score),
            recorded_at_iso=data.get("recorded_at", ""),
            is_available_cached=is_available_cached,
            capacity_cached=capacity_cached,
            accuracy=accuracy,
        )

    async def get_geo_position(self, rider_id: UUID) -> tuple[float, float] | None:
        """Return `(lng, lat)` from the Redis GEO index for inspection/verification."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        positions = await self._redis.geopos(self.locations_key, str(rider_id))
        if not positions or positions[0] is None:
            return None
        lng, lat = positions[0]
        return float(lng), float(lat)
