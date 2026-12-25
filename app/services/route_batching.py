"""Pure route-batching compatibility checks and stop-permutation optimizer."""

from dataclasses import dataclass
from datetime import datetime
from itertools import permutations
from uuid import UUID

from app.models.order import OrderStatus, PaymentStatus
from app.models.route import RouteOriginMode, StopType
from app.repositories.rider_location_repository import haversine_km
from app.services.eta_service import _is_valid_lat_lng


@dataclass(frozen=True, slots=True)
class BatchOrderCandidate:
    """Order coordinates and eligibility attributes used in batch simulation."""

    order_id: UUID
    restaurant_id: UUID
    status: OrderStatus
    payment_status: PaymentStatus
    assigned_rider_id: UUID | None
    pickup_lat: float | None
    pickup_lng: float | None
    delivery_lat: float | None
    delivery_lng: float | None
    pickup_completed: bool = False
    picked_up_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class PlannedStop:
    """One stop in a deterministic planned pickup/drop-off route sequence."""

    order_id: UUID
    stop_type: StopType
    sequence: int
    latitude: float
    longitude: float


@dataclass(frozen=True, slots=True)
class BatchCompatibilityResult:
    """Outcome of simulating whether a candidate order can join an active order."""

    compatible: bool
    reason: str
    origin_mode: RouteOriginMode
    stops: list[PlannedStop]
    same_restaurant: bool = False
    pickup_distance_km: float | None = None
    dropoff_distance_km: float | None = None
    detour_km: float = 0.0
    detour_minutes: float = 0.0
    total_distance_km: float = 0.0


def max_batch_size(rider_capacity: int, configured_max: int = 2) -> int:
    """Return hard-capped maximum orders allowed on one rider route."""
    return max(0, min(rider_capacity, configured_max, 2))


def plan_solo_route_stops(order: BatchOrderCandidate) -> list[PlannedStop]:
    """Build deterministic stops for a single-order route."""
    assert order.delivery_lat is not None and order.delivery_lng is not None
    stops: list[PlannedStop] = []
    seq = 1
    if not order.pickup_completed:
        assert order.pickup_lat is not None and order.pickup_lng is not None
        stops.append(
            PlannedStop(
                order_id=order.order_id,
                stop_type=StopType.PICKUP,
                sequence=seq,
                latitude=order.pickup_lat,
                longitude=order.pickup_lng,
            )
        )
        seq += 1
    stops.append(
        PlannedStop(
            order_id=order.order_id,
            stop_type=StopType.DROPOFF,
            sequence=seq,
            latitude=order.delivery_lat,
            longitude=order.delivery_lng,
        )
    )
    return stops


def _valid_stop_permutations(
    stops: list[PlannedStop],
) -> list[tuple[PlannedStop, ...]]:
    """Generate all stop permutations where each order's pickup precedes its drop-off."""
    results: list[tuple[PlannedStop, ...]] = []
    for perm in permutations(stops):
        pickup_index: dict[UUID, int] = {}
        dropoff_index: dict[UUID, int] = {}
        for idx, stop in enumerate(perm):
            if stop.stop_type == StopType.PICKUP:
                pickup_index[stop.order_id] = idx
            else:
                dropoff_index[stop.order_id] = idx
        if all(
            pickup_index[oid] < d_idx
            for oid, d_idx in dropoff_index.items()
            if oid in pickup_index
        ):
            results.append(perm)
    return results


def _measure_order_delivery(
    *,
    start_lat: float,
    start_lng: float,
    perm: tuple[PlannedStop, ...],
    target_order_id: UUID,
) -> tuple[float, int]:
    """Return `(travel_distance_km, intermediate_stops_before_dropoff)` for `target_order_id`."""
    curr_lat, curr_lng = start_lat, start_lng
    dist_km = 0.0
    stops_before = 0
    for stop in perm:
        dist_km += haversine_km(curr_lat, curr_lng, stop.latitude, stop.longitude)
        curr_lat, curr_lng = stop.latitude, stop.longitude
        if stop.order_id == target_order_id and stop.stop_type == StopType.DROPOFF:
            return dist_km, stops_before
        stops_before += 1
    raise ValueError(f"Missing dropoff stop for order {target_order_id}.")


def _total_route_distance_km(
    *,
    start_lat: float,
    start_lng: float,
    perm: tuple[PlannedStop, ...],
) -> float:
    curr_lat, curr_lng = start_lat, start_lng
    total = 0.0
    for stop in perm:
        total += haversine_km(curr_lat, curr_lng, stop.latitude, stop.longitude)
        curr_lat, curr_lng = stop.latitude, stop.longitude
    return total


def _has_valid_coords(order: BatchOrderCandidate) -> bool:
    return _is_valid_lat_lng(order.pickup_lat, order.pickup_lng) and _is_valid_lat_lng(
        order.delivery_lat,
        order.delivery_lng,
    )


def evaluate_batch_compatibility(
    *,
    existing_orders: list[BatchOrderCandidate],
    candidate: BatchOrderCandidate,
    rider_capacity: int,
    now: datetime,
    rider_lat: float | None = None,
    rider_lng: float | None = None,
    max_orders: int = 2,
    max_pickup_distance_km: float = 0.5,
    max_detour_km: float = 1.5,
    max_detour_minutes: float = 6.0,
    max_dropoff_separation_km: float = 2.5,
    max_picked_up_age_seconds: int = 600,
    avg_speed_kmh: float = 25.0,
    intermediate_dwell_minutes: float = 2.0,
) -> BatchCompatibilityResult:
    """Determine whether `candidate` can be batched onto a rider's existing active order(s)."""
    allowed = max_batch_size(rider_capacity, max_orders)
    if allowed < 2 or len(existing_orders) >= allowed:
        return BatchCompatibilityResult(
            compatible=False,
            reason="CAPACITY_LIMIT_EXCEEDED" if rider_capacity < 2 else "MAX_BATCH_SIZE_REACHED",
            origin_mode=RouteOriginMode.BATCHED,
            stops=[],
        )

    if (
        candidate.status != OrderStatus.READY
        or candidate.payment_status != PaymentStatus.PAID
        or candidate.assigned_rider_id is not None
    ):
        return BatchCompatibilityResult(
            compatible=False,
            reason="CANDIDATE_NOT_ELIGIBLE",
            origin_mode=RouteOriginMode.BATCHED,
            stops=[],
        )

    if not _has_valid_coords(candidate):
        return BatchCompatibilityResult(
            compatible=False,
            reason="MISSING_COORDINATES",
            origin_mode=RouteOriginMode.BATCHED,
            stops=[],
        )

    if not existing_orders:
        stops = plan_solo_route_stops(candidate)
        return BatchCompatibilityResult(
            compatible=True,
            reason="SOLO_ROUTE",
            origin_mode=RouteOriginMode.SINGLE,
            stops=stops,
        )

    existing = existing_orders[0]
    if (
        existing.status not in {OrderStatus.READY, OrderStatus.PICKED_UP}
        or existing.payment_status != PaymentStatus.PAID
    ):
        return BatchCompatibilityResult(
            compatible=False,
            reason="EXISTING_ORDER_NOT_ELIGIBLE",
            origin_mode=RouteOriginMode.BATCHED,
            stops=[],
        )

    if not _has_valid_coords(existing):
        return BatchCompatibilityResult(
            compatible=False,
            reason="MISSING_COORDINATES",
            origin_mode=RouteOriginMode.BATCHED,
            stops=[],
        )

    existing_picked_up = existing.status == OrderStatus.PICKED_UP or existing.pickup_completed
    if existing_picked_up:
        if existing.picked_up_at is None:
            return BatchCompatibilityResult(
                compatible=False,
                reason="MISSING_PICKED_UP_TIMESTAMP",
                origin_mode=RouteOriginMode.BATCHED,
                stops=[],
            )
        picked_up_age_s = (now - existing.picked_up_at).total_seconds()
        if picked_up_age_s > float(max_picked_up_age_seconds):
            return BatchCompatibilityResult(
                compatible=False,
                reason="EXISTING_ORDER_PICKED_UP_TOO_LONG",
                origin_mode=RouteOriginMode.BATCHED,
                stops=[],
            )

    assert existing.pickup_lat is not None and existing.pickup_lng is not None
    assert existing.delivery_lat is not None and existing.delivery_lng is not None
    assert candidate.pickup_lat is not None and candidate.pickup_lng is not None
    assert candidate.delivery_lat is not None and candidate.delivery_lng is not None

    same_restaurant = existing.restaurant_id == candidate.restaurant_id
    pickup_distance_km = (
        0.0
        if same_restaurant
        else haversine_km(
            existing.pickup_lat,
            existing.pickup_lng,
            candidate.pickup_lat,
            candidate.pickup_lng,
        )
    )
    if not same_restaurant and pickup_distance_km > max_pickup_distance_km:
        return BatchCompatibilityResult(
            compatible=False,
            reason="PICKUP_DISTANCE_EXCEEDED",
            origin_mode=RouteOriginMode.BATCHED,
            stops=[],
            same_restaurant=False,
            pickup_distance_km=round(pickup_distance_km, 3),
        )

    dropoff_distance_km = haversine_km(
        existing.delivery_lat,
        existing.delivery_lng,
        candidate.delivery_lat,
        candidate.delivery_lng,
    )
    if not same_restaurant and dropoff_distance_km > max_dropoff_separation_km:
        return BatchCompatibilityResult(
            compatible=False,
            reason="DROPOFF_SEPARATION_EXCEEDED",
            origin_mode=RouteOriginMode.BATCHED,
            stops=[],
            same_restaurant=False,
            pickup_distance_km=round(pickup_distance_km, 3),
            dropoff_distance_km=round(dropoff_distance_km, 3),
        )

    if _is_valid_lat_lng(rider_lat, rider_lng):
        assert rider_lat is not None and rider_lng is not None
        start_lat, start_lng = rider_lat, rider_lng
    else:
        start_lat, start_lng = existing.pickup_lat, existing.pickup_lng

    pending_stops: list[PlannedStop] = []
    if not existing_picked_up:
        pending_stops.append(
            PlannedStop(
                order_id=existing.order_id,
                stop_type=StopType.PICKUP,
                sequence=1,
                latitude=existing.pickup_lat,
                longitude=existing.pickup_lng,
            )
        )
    pending_stops.extend(
        [
            PlannedStop(
                order_id=existing.order_id,
                stop_type=StopType.DROPOFF,
                sequence=2,
                latitude=existing.delivery_lat,
                longitude=existing.delivery_lng,
            ),
            PlannedStop(
                order_id=candidate.order_id,
                stop_type=StopType.PICKUP,
                sequence=3,
                latitude=candidate.pickup_lat,
                longitude=candidate.pickup_lng,
            ),
            PlannedStop(
                order_id=candidate.order_id,
                stop_type=StopType.DROPOFF,
                sequence=4,
                latitude=candidate.delivery_lat,
                longitude=candidate.delivery_lng,
            ),
        ]
    )

    solo_existing_dist = (
        haversine_km(start_lat, start_lng, existing.delivery_lat, existing.delivery_lng)
        if existing_picked_up
        else (
            haversine_km(start_lat, start_lng, existing.pickup_lat, existing.pickup_lng)
            + haversine_km(
                existing.pickup_lat,
                existing.pickup_lng,
                existing.delivery_lat,
                existing.delivery_lng,
            )
        )
    )
    solo_existing_stops_before = 0 if existing_picked_up else 1
    solo_candidate_dist = haversine_km(
        start_lat,
        start_lng,
        candidate.pickup_lat,
        candidate.pickup_lng,
    ) + haversine_km(
        candidate.pickup_lat,
        candidate.pickup_lng,
        candidate.delivery_lat,
        candidate.delivery_lng,
    )

    best_feasible: tuple[float, float, float, tuple[PlannedStop, ...]] | None = None
    best_rejected: tuple[float, float, str] | None = None

    for perm in _valid_stop_permutations(pending_stops):
        ex_dist, ex_stops_before = _measure_order_delivery(
            start_lat=start_lat,
            start_lng=start_lng,
            perm=perm,
            target_order_id=existing.order_id,
        )
        cand_dist, _cand_stops_before = _measure_order_delivery(
            start_lat=start_lat,
            start_lng=start_lng,
            perm=perm,
            target_order_id=candidate.order_id,
        )
        detour_km = max(0.0, ex_dist - solo_existing_dist)
        cand_detour_km = max(0.0, cand_dist - solo_candidate_dist)
        added_dwell_min = max(0, ex_stops_before - solo_existing_stops_before) * intermediate_dwell_minutes
        detour_minutes = (detour_km / avg_speed_kmh) * 60.0 + added_dwell_min

        dist_exceeded = detour_km > max_detour_km or cand_detour_km > max_detour_km
        time_exceeded = detour_minutes > max_detour_minutes
        if dist_exceeded or time_exceeded:
            # Prefer distance reason if both distance and time exceed thresholds.
            reason = "DETOUR_DISTANCE_EXCEEDED" if dist_exceeded else "DETOUR_TIME_EXCEEDED"
            penalty = max(detour_km, cand_detour_km)
            if best_rejected is None or (penalty, detour_minutes) < (best_rejected[0], best_rejected[1]):
                best_rejected = (penalty, detour_minutes, reason)
            continue

        total_dist = _total_route_distance_km(start_lat=start_lat, start_lng=start_lng, perm=perm)
        score = (total_dist, detour_km, detour_minutes)
        if best_feasible is None or score < (best_feasible[0], best_feasible[1], best_feasible[2]):
            best_feasible = (total_dist, detour_km, detour_minutes, perm)

    if best_feasible is None:
        return BatchCompatibilityResult(
            compatible=False,
            reason=best_rejected[2] if best_rejected is not None else "DETOUR_DISTANCE_EXCEEDED",
            origin_mode=RouteOriginMode.BATCHED,
            stops=[],
            same_restaurant=same_restaurant,
            pickup_distance_km=round(pickup_distance_km, 3),
            dropoff_distance_km=round(dropoff_distance_km, 3),
            detour_km=round(best_rejected[0], 3) if best_rejected is not None else 0.0,
            detour_minutes=round(best_rejected[1], 1) if best_rejected is not None else 0.0,
        )

    total_dist, detour_km, detour_minutes, best_perm = best_feasible
    sequenced = [
        PlannedStop(
            order_id=stop.order_id,
            stop_type=stop.stop_type,
            sequence=idx,
            latitude=stop.latitude,
            longitude=stop.longitude,
        )
        for idx, stop in enumerate(best_perm, start=1)
    ]
    return BatchCompatibilityResult(
        compatible=True,
        reason="SAME_RESTAURANT_BATCH" if same_restaurant else "NEARBY_RESTAURANT_BATCH",
        origin_mode=RouteOriginMode.BATCHED,
        stops=sequenced,
        same_restaurant=same_restaurant,
        pickup_distance_km=round(pickup_distance_km, 3),
        dropoff_distance_km=round(dropoff_distance_km, 3),
        detour_km=round(detour_km, 3),
        detour_minutes=round(detour_minutes, 1),
        total_distance_km=round(total_dist, 3),
    )
