"""Surge-aware spatial demand/supply snapshots, radius expansion, and fairness scoring."""

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from enum import StrEnum
import logging
import math
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError

from app.core.config import Settings
from app.repositories.dispatch_repository import DispatchRepository
from app.repositories.order_repository import OrderRepository
from app.repositories.rider_location_repository import RiderLocationRepository
from app.repositories.rider_repository import RiderRepository

logger = logging.getLogger(__name__)

_LAST_OFFERED_RETENTION_SECONDS = 86_400.0


class SurgeLevel(StrEnum):
    """Discrete surge tiers computed from local demand-to-supply ratio."""

    NORMAL = "NORMAL"
    ELEVATED = "ELEVATED"
    HIGH = "HIGH"


@dataclass(frozen=True, slots=True)
class SurgeSnapshot:
    """Cached spatial-cell demand/supply telemetry used during dispatch ranking."""

    cell_id: str
    demand: int
    supply: int
    ratio: float
    level: SurgeLevel
    multiplier: float
    effective_radius_km: float
    computed_at_epoch: float


@dataclass(frozen=True, slots=True)
class SurgeDecision:
    """Resolved surge state for a single dispatch attempt with fallback metadata."""

    cell_id: str
    level: SurgeLevel
    demand: int | None
    supply: int | None
    ratio: float | None
    multiplier: float
    effective_radius_km: float
    ranking_mode: str
    fallback_reason: str


def grid_cell_id(lat: float, lng: float, cell_size_deg: float = 0.02) -> str:
    """Map WGS-84 coordinates deterministically onto a rounded spatial grid bucket."""
    if not math.isfinite(cell_size_deg) or cell_size_deg <= 0.0:
        raise ValueError("cell_size_deg must be a positive finite number.")
    step = Decimal(str(cell_size_deg))
    row = math.floor(Decimal(str(lat)) / step)
    col = math.floor(Decimal(str(lng)) / step)
    return f"{row}:{col}"


def compute_surge_ratio(demand: int, supply: int) -> float:
    """Compute demand/supply ratio safely without division-by-zero."""
    safe_demand = max(0, demand)
    safe_supply = max(0, supply)
    if safe_demand == 0:
        return 0.0
    return safe_demand / max(safe_supply, 1)


def evaluate_surge_level(
    *,
    demand: int,
    supply: int,
    base_radius_km: float,
    max_radius_km: float,
    elevated_ratio_threshold: float = 1.0,
    high_ratio_threshold: float = 2.0,
    elevated_multiplier: float = 1.25,
    high_multiplier: float = 1.5,
) -> tuple[float, SurgeLevel, float, float]:
    """Return `(ratio, level, multiplier, effective_radius_km)` capped at `max_radius_km`."""
    ratio = compute_surge_ratio(demand, supply)
    if ratio >= high_ratio_threshold:
        level = SurgeLevel.HIGH
        multiplier = high_multiplier
    elif ratio >= elevated_ratio_threshold:
        level = SurgeLevel.ELEVATED
        multiplier = elevated_multiplier
    else:
        level = SurgeLevel.NORMAL
        multiplier = 1.0

    expanded = base_radius_km * multiplier
    effective_radius = round(min(max_radius_km, expanded), 3)
    return ratio, level, multiplier, effective_radius


def compute_fair_distance_km(
    *,
    distance_km: float,
    last_offered_epoch: float | None,
    now_epoch: float,
    bonus_km_per_min: float = 0.05,
    bonus_cap_km: float = 0.75,
) -> float:
    """Subtract a bounded idle-time fairness bonus without returning a negative distance."""
    if bonus_cap_km <= 0.0 or bonus_km_per_min <= 0.0:
        return max(0.0, distance_km)
    if last_offered_epoch is None:
        idle_bonus_km = bonus_cap_km
    else:
        idle_minutes = max(0.0, (now_epoch - last_offered_epoch) / 60.0)
        idle_bonus_km = min(bonus_cap_km, idle_minutes * bonus_km_per_min)
    return max(0.0, round(distance_km - idle_bonus_km, 6))


def compute_order_dispatch_priority(
    *,
    wait_seconds: float,
    surge_level: SurgeLevel,
    age_boost_per_min: float = 1.0,
    age_boost_cap: float = 5.0,
) -> float:
    """Compute bounded waiting-order priority so aged orders never starve behind surges."""
    age_boost = min(age_boost_cap, max(0.0, wait_seconds / 60.0) * age_boost_per_min)
    if surge_level == SurgeLevel.HIGH:
        surge_boost = 2.0
    elif surge_level == SurgeLevel.ELEVATED:
        surge_boost = 1.0
    else:
        surge_boost = 0.0
    return round(age_boost + surge_boost, 4)


class SurgeService:
    """Manages Redis-cached surge snapshots, rider fairness timestamps, and fallback rules.

    Key layout (namespaced by `redis_key_prefix`):
    - `{prefix}:surge:cell:{cell_id}` (HASH, TTL `surge_snapshot_ttl_seconds`)
    - `{prefix}:riders:last_offered` (ZSET, score = UTC epoch float)
    """

    def __init__(
        self,
        *,
        redis_client: Redis | None,
        settings: Settings,
    ) -> None:
        self._redis = redis_client
        self._prefix = settings.redis_key_prefix.strip().rstrip(":")
        self._settings = settings

    @property
    def is_enabled(self) -> bool:
        """Return True when surge-aware assignment is enabled via feature flag."""
        return self._settings.surge_dispatch_enabled

    @property
    def last_offered_key(self) -> str:
        """Return the Redis ZSET key storing rider last-offered UTC timestamps."""
        return f"{self._prefix}:riders:last_offered"

    def cell_key(self, cell_id: str) -> str:
        """Return the Redis hash key for a spatial surge cell snapshot."""
        return f"{self._prefix}:surge:cell:{cell_id}"

    def baseline_decision(self, *, lat: float, lng: float, reason: str) -> SurgeDecision:
        """Construct a baseline non-surge dispatch decision for fallback or disabled mode."""
        cell = grid_cell_id(lat, lng, self._settings.surge_cell_size_deg)
        return SurgeDecision(
            cell_id=cell,
            level=SurgeLevel.NORMAL,
            demand=None,
            supply=None,
            ratio=None,
            multiplier=1.0,
            effective_radius_km=self._settings.dispatch_radius_km,
            ranking_mode="baseline",
            fallback_reason=reason,
        )

    async def resolve_decision(
        self,
        *,
        lat: float,
        lng: float,
        now_epoch: float,
    ) -> SurgeDecision:
        """Resolve surge radius/ranking decision from Redis snapshot with safe fallback."""
        if not self._settings.surge_dispatch_enabled:
            return self.baseline_decision(lat=lat, lng=lng, reason="flag_disabled")

        cell = grid_cell_id(lat, lng, self._settings.surge_cell_size_deg)
        if self._redis is None:
            return self.baseline_decision(lat=lat, lng=lng, reason="redis_unconfigured")

        try:
            raw = await self._redis.hgetall(self.cell_key(cell))
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "surge_snapshot_read_failed cell=%s error_type=%s",
                cell,
                type(exc).__name__,
            )
            return self.baseline_decision(lat=lat, lng=lng, reason="redis_error")

        if not raw:
            return self.baseline_decision(lat=lat, lng=lng, reason="missing_snapshot")

        snapshot = self._parse_snapshot(cell=cell, raw=raw)
        if snapshot is None:
            return self.baseline_decision(lat=lat, lng=lng, reason="malformed_snapshot")

        age_seconds = now_epoch - snapshot.computed_at_epoch
        if age_seconds < -5.0 or age_seconds > float(self._settings.surge_snapshot_ttl_seconds):
            return self.baseline_decision(lat=lat, lng=lng, reason="stale_snapshot")

        return SurgeDecision(
            cell_id=cell,
            level=snapshot.level,
            demand=snapshot.demand,
            supply=snapshot.supply,
            ratio=snapshot.ratio,
            multiplier=snapshot.multiplier,
            effective_radius_km=snapshot.effective_radius_km,
            ranking_mode="surge_fair",
            fallback_reason="none",
        )

    async def get_cell_levels(self, cell_ids: set[str], *, now_epoch: float) -> dict[str, SurgeLevel]:
        """Batch-fetch valid surge levels for relay prioritization; missing cells default NORMAL."""
        if not cell_ids or not self._settings.surge_dispatch_enabled or self._redis is None:
            return {}
        ordered_cells = list(cell_ids)
        try:
            async with self._redis.pipeline(transaction=False) as pipe:
                for cell in ordered_cells:
                    pipe.hgetall(self.cell_key(cell))
                results = await pipe.execute()
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("surge_levels_batch_read_failed error_type=%s", type(exc).__name__)
            return {}

        levels: dict[str, SurgeLevel] = {}
        ttl = float(self._settings.surge_snapshot_ttl_seconds)
        for cell, raw in zip(ordered_cells, results, strict=True):
            if not raw:
                continue
            snap = self._parse_snapshot(cell=cell, raw=raw)
            if snap is None:
                continue
            age = now_epoch - snap.computed_at_epoch
            if -5.0 <= age <= ttl:
                levels[cell] = snap.level
        return levels

    async def get_last_offered_epochs(self, rider_ids: list[UUID]) -> dict[UUID, float]:
        """Batch-fetch rider last-offered UTC timestamps via one Redis pipeline."""
        if not rider_ids or self._redis is None:
            return {}
        try:
            async with self._redis.pipeline(transaction=False) as pipe:
                for rider_id in rider_ids:
                    pipe.zscore(self.last_offered_key, str(rider_id))
                scores = await pipe.execute()
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("surge_last_offered_read_failed error_type=%s", type(exc).__name__)
            return {}

        out: dict[UUID, float] = {}
        for rider_id, raw_score in zip(rider_ids, scores, strict=True):
            if raw_score is None:
                continue
            try:
                out[rider_id] = float(raw_score)
            except (TypeError, ValueError):
                continue
        return out

    async def record_rider_offered(self, *, rider_id: UUID, offered_at: datetime) -> None:
        """Best-effort update of a rider's last-offered timestamp after offer commit."""
        if self._redis is None or not self._settings.surge_dispatch_enabled:
            return
        try:
            await self._redis.zadd(
                self.last_offered_key,
                {str(rider_id): offered_at.astimezone(timezone.utc).timestamp()},
            )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "surge_last_offered_write_failed rider_id=%s error_type=%s",
                rider_id,
                type(exc).__name__,
            )

    async def refresh_snapshots(
        self,
        *,
        dispatch_jobs: DispatchRepository,
        orders: OrderRepository,
        riders: RiderRepository,
        locations: RiderLocationRepository,
        now: datetime | None = None,
    ) -> int:
        """Compute demand/supply per spatial cell and write 30s-TTL snapshots in one pipeline."""
        if not self._settings.surge_dispatch_enabled or self._redis is None:
            return 0

        now_utc = now.astimezone(timezone.utc) if now is not None else datetime.now(tz=timezone.utc)
        now_epoch = now_utc.timestamp()
        cell_size = self._settings.surge_cell_size_deg

        demand_rows = await dispatch_jobs.count_ready_unassigned_by_restaurant_coords()
        demand_by_cell: dict[str, int] = {}
        for lat, lng, count in demand_rows:
            cell = grid_cell_id(lat, lng, cell_size)
            demand_by_cell[cell] = demand_by_cell.get(cell, 0) + count

        supply_by_cell: dict[str, int] = {}
        try:
            fresh_riders = await locations.list_fresh_rider_coordinates(
                now_epoch=now_epoch,
                freshness_seconds=self._settings.rider_location_freshness_seconds,
            )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("surge_supply_read_failed error_type=%s", type(exc).__name__)
            return 0

        if fresh_riders:
            fresh_ids = [item[0] for item in fresh_riders]
            profiles = await riders.get_available_active_profiles(fresh_ids)
            if profiles:
                profile_ids = list(profiles.keys())
                active_counts = await orders.count_active_assignments_by_riders(profile_ids)
                for rider_id, lat, lng in fresh_riders:
                    profile = profiles.get(rider_id)
                    if profile is None:
                        continue
                    if active_counts.get(rider_id, 0) >= profile.capacity:
                        continue
                    cell = grid_cell_id(lat, lng, cell_size)
                    supply_by_cell[cell] = supply_by_cell.get(cell, 0) + 1

        all_cells = set(demand_by_cell) | set(supply_by_cell)
        ttl_seconds = self._settings.surge_snapshot_ttl_seconds
        try:
            async with self._redis.pipeline(transaction=False) as pipe:
                for cell in all_cells:
                    demand = demand_by_cell.get(cell, 0)
                    supply = supply_by_cell.get(cell, 0)
                    ratio, level, multiplier, effective_radius = evaluate_surge_level(
                        demand=demand,
                        supply=supply,
                        base_radius_km=self._settings.dispatch_radius_km,
                        max_radius_km=self._settings.surge_max_radius_km,
                        elevated_ratio_threshold=self._settings.surge_elevated_ratio_threshold,
                        high_ratio_threshold=self._settings.surge_high_ratio_threshold,
                        elevated_multiplier=self._settings.surge_elevated_multiplier,
                        high_multiplier=self._settings.surge_high_multiplier,
                    )
                    key = self.cell_key(cell)
                    pipe.hset(
                        key,
                        mapping={
                            "demand": str(demand),
                            "supply": str(supply),
                            "ratio": f"{ratio:.4f}",
                            "level": level.value,
                            "multiplier": f"{multiplier:.4f}",
                            "effective_radius_km": f"{effective_radius:.3f}",
                            "computed_at": repr(now_epoch),
                        },
                    )
                    pipe.expire(key, ttl_seconds)
                pipe.zremrangebyscore(
                    self.last_offered_key,
                    "-inf",
                    now_epoch - _LAST_OFFERED_RETENTION_SECONDS,
                )
                await pipe.execute()
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning("surge_snapshot_write_failed error_type=%s", type(exc).__name__)
            return 0

        return len(all_cells)

    def _parse_snapshot(self, *, cell: str, raw: dict[str, str]) -> SurgeSnapshot | None:
        try:
            demand = int(raw["demand"])
            supply = int(raw["supply"])
            ratio = float(raw["ratio"])
            level = SurgeLevel(raw["level"])
            multiplier = float(raw["multiplier"])
            effective_radius = float(raw["effective_radius_km"])
            computed_at = float(raw["computed_at"])
        except (KeyError, TypeError, ValueError):
            return None
        if (
            demand < 0
            or supply < 0
            or not all(
                math.isfinite(val) for val in (ratio, multiplier, effective_radius, computed_at)
            )
            or ratio < 0.0
            or multiplier < 1.0
            or effective_radius <= 0.0
            or effective_radius > self._settings.surge_max_radius_km
        ):
            return None
        return SurgeSnapshot(
            cell_id=cell,
            demand=demand,
            supply=supply,
            ratio=ratio,
            level=level,
            multiplier=multiplier,
            effective_radius_km=effective_radius,
            computed_at_epoch=computed_at,
        )
