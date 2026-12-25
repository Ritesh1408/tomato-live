"""Async Redis GEO, last-seen ZSET, and metadata repository for rider locations."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
import logging
import math
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import WatchError

logger = logging.getLogger(__name__)

# Redis GEOADD uses Web Mercator (EPSG:900913) and rejects latitudes outside +-85.05112878.
REDIS_GEO_MAX_LATITUDE = 85.05112878
_EARTH_RADIUS_KM = 6371.0088
DEFAULT_DISPATCH_INITIAL_BATCH = 50
DEFAULT_DISPATCH_MAX_TOTAL_CANDIDATES = 5000


@dataclass(frozen=True, slots=True)
class NearbyRiderCandidate:
    """Candidate rider returned from Redis GEO with verified last-seen freshness."""

    rider_id: UUID
    distance_km: float
    last_seen_epoch: float
    lat: float
    lng: float


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Compute great-circle distance in kilometers between two WGS-84 points."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)
    a = (
        math.sin(d_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2.0) ** 2
    )
    return 2.0 * _EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(a)))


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

    async def ping(self) -> None:
        """Verify Redis connectivity before committing dependent provisioning work."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        await self._redis.ping()

    async def remove_rider_locations(self, rider_ids: list[UUID]) -> None:
        """Remove GEO, last-seen, and metadata keys strictly for the given `rider_ids`."""
        if self._redis is None or not rider_ids:
            return
        async with self._redis.pipeline(transaction=False) as pipe:
            for rider_id in rider_ids:
                member = str(rider_id)
                pipe.zrem(self.locations_key, member)
                pipe.zrem(self.last_seen_key, member)
                pipe.delete(self.meta_key(rider_id))
            await pipe.execute()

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
    ) -> bool:
        """Atomically update GEO coordinate, last-seen ZSET score, and rider metadata hash.

        Returns `True` when stored, or `False` when ignored as strictly older than the
        rider's currently recorded timestamp.
        """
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

        # WATCH/MULTI keeps all three keys atomic and rejects strictly older updates.
        async with self._redis.pipeline(transaction=True) as pipe:
            for _attempt in range(5):
                try:
                    await pipe.watch(meta_key)
                    existing_score = await pipe.zscore(self.last_seen_key, member)
                    if existing_score is not None and float(existing_score) > epoch:
                        await pipe.unwatch()
                        return False

                    pipe.multi()
                    # Redis GEOADD requires longitude FIRST, latitude SECOND.
                    pipe.geoadd(self.locations_key, (lng, geo_lat, member))
                    pipe.zadd(self.last_seen_key, {member: epoch})
                    pipe.hset(meta_key, mapping=meta_mapping)
                    if accuracy is None:
                        pipe.hdel(meta_key, "accuracy")
                    await pipe.execute()
                    return True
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

    async def iter_nearby_fresh_rider_batches(
        self,
        *,
        lat: float,
        lng: float,
        radius_km: float,
        now_epoch: float,
        freshness_seconds: int = 60,
        initial_batch_size: int = DEFAULT_DISPATCH_INITIAL_BATCH,
        growth_factor: int = 4,
        max_total_candidates: int = DEFAULT_DISPATCH_MAX_TOTAL_CANDIDATES,
    ) -> AsyncIterator[list[NearbyRiderCandidate]]:
        """Yield fresh nearby rider batches using Redis 5.0-compatible escalating `GEORADIUS`.

        Redis 5.0 `GEORADIUS` lacks an OFFSET clause, so this method expands `COUNT`
        iteratively (`50 -> 200 -> 800 -> 3200 -> cap`) while deduplicating previously
        inspected members so only newly discovered riders are pipelined per ring.
        Stops immediately once the caller breaks or the radius is exhausted, and bounds
        total memory via `max_total_candidates`.

        Does NOT trust cached `is_available` or `capacity` fields from Redis; callers
        must confirm eligibility and capacity against PostgreSQL.
        """
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")

        safe_max = max(1, max_total_candidates)
        current_count = max(1, min(initial_batch_size, safe_max))
        safe_growth = max(2, growth_factor)
        geo_lat = clamp_latitude_for_redis_geo(lat)
        is_polar_origin = abs(lat) > REDIS_GEO_MAX_LATITUDE
        seen_members: set[str] = set()

        while True:
            # Redis 5.0 supports GEORADIUS (GEOSEARCH requires Redis 6.2+).
            raw_results = await self._redis.georadius(
                self.locations_key,
                lng,
                geo_lat,
                radius_km,
                unit="km",
                withdist=True,
                sort="ASC",
                count=current_count,
            )
            if not raw_results:
                return

            new_members: list[tuple[UUID, str, float]] = []
            for entry in raw_results:
                raw_member, raw_dist = entry
                member_str = str(raw_member)
                if member_str in seen_members:
                    continue
                seen_members.add(member_str)
                try:
                    rider_id = UUID(member_str)
                    distance_km = float(raw_dist)
                except (TypeError, ValueError):
                    continue
                new_members.append((rider_id, member_str, distance_km))

            if new_members:
                async with self._redis.pipeline(transaction=False) as pipe:
                    for rider_id, member, _dist in new_members:
                        pipe.zscore(self.last_seen_key, member)
                        pipe.hgetall(self.meta_key(rider_id))
                    pipe_results = await pipe.execute()

                batch: list[NearbyRiderCandidate] = []
                for idx, (rider_id, _member, geo_dist_km) in enumerate(new_members):
                    zset_score = pipe_results[idx * 2]
                    meta = pipe_results[idx * 2 + 1]
                    if (
                        zset_score is None
                        or not meta
                        or "lat" not in meta
                        or "lng" not in meta
                    ):
                        continue

                    try:
                        last_seen_epoch = float(zset_score)
                        meta_lat = float(meta["lat"])
                        meta_lng = float(meta["lng"])
                    except (TypeError, ValueError):
                        continue

                    age_seconds = now_epoch - last_seen_epoch
                    if age_seconds < -5.0 or age_seconds > float(freshness_seconds):
                        continue

                    distance_km = (
                        haversine_km(lat, lng, meta_lat, meta_lng)
                        if (is_polar_origin or abs(meta_lat) > REDIS_GEO_MAX_LATITUDE)
                        else geo_dist_km
                    )
                    if distance_km > radius_km:
                        continue

                    batch.append(
                        NearbyRiderCandidate(
                            rider_id=rider_id,
                            distance_km=round(distance_km, 3),
                            last_seen_epoch=last_seen_epoch,
                            lat=meta_lat,
                            lng=meta_lng,
                        )
                    )

                if batch:
                    batch.sort(key=lambda item: (item.distance_km, str(item.rider_id)))
                    yield batch

            if len(raw_results) < current_count:
                return
            if current_count >= safe_max:
                logger.warning(
                    "dispatch_geo_candidate_cap_reached radius_km=%s cap=%s",
                    radius_km,
                    safe_max,
                )
                return
            current_count = min(current_count * safe_growth, safe_max)

    async def find_nearby_fresh_riders(
        self,
        *,
        lat: float,
        lng: float,
        radius_km: float,
        now_epoch: float,
        freshness_seconds: int = 60,
        max_candidates: int = DEFAULT_DISPATCH_MAX_TOTAL_CANDIDATES,
    ) -> list[NearbyRiderCandidate]:
        """Return fresh nearby riders up to `max_candidates` using escalating `GEORADIUS`."""
        candidates: list[NearbyRiderCandidate] = []
        async for batch in self.iter_nearby_fresh_rider_batches(
            lat=lat,
            lng=lng,
            radius_km=radius_km,
            now_epoch=now_epoch,
            freshness_seconds=freshness_seconds,
            initial_batch_size=min(DEFAULT_DISPATCH_INITIAL_BATCH, max_candidates),
            max_total_candidates=max_candidates,
        ):
            candidates.extend(batch)
        candidates.sort(key=lambda item: (item.distance_km, str(item.rider_id)))
        return candidates

    async def list_fresh_rider_coordinates(
        self,
        *,
        now_epoch: float,
        freshness_seconds: int = 60,
        max_riders: int = DEFAULT_DISPATCH_MAX_TOTAL_CANDIDATES,
    ) -> list[tuple[UUID, float, float]]:
        """List fresh rider `(rider_id, lat, lng)` tuples via ZRANGEBYSCORE + one pipeline."""
        if self._redis is None:
            raise RuntimeError("Redis client is not configured.")
        min_score = now_epoch - float(freshness_seconds)
        max_score = now_epoch + 5.0
        members = await self._redis.zrangebyscore(
            self.last_seen_key,
            min=min_score,
            max=max_score,
            start=0,
            num=max(1, max_riders),
        )
        if not members:
            return []

        rider_ids: list[UUID] = []
        for raw_member in members:
            try:
                rider_ids.append(UUID(str(raw_member)))
            except (TypeError, ValueError):
                continue
        if not rider_ids:
            return []

        async with self._redis.pipeline(transaction=False) as pipe:
            for rider_id in rider_ids:
                pipe.hgetall(self.meta_key(rider_id))
            metas = await pipe.execute()

        coords: list[tuple[UUID, float, float]] = []
        for rider_id, meta in zip(rider_ids, metas, strict=True):
            if not meta or "lat" not in meta or "lng" not in meta:
                continue
            try:
                coords.append((rider_id, float(meta["lat"]), float(meta["lng"])))
            except (TypeError, ValueError):
                continue
        return coords
