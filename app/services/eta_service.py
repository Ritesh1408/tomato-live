"""Deterministic straight-line Haversine ETA estimation service.

Note: Estimates use great-circle (Haversine) distance divided by a configurable
average speed (`ETA_AVG_SPEED_KMH`) plus optional prep buffer. This is NOT
road-network or live-traffic routing accuracy.
"""

from dataclasses import dataclass
import math
from uuid import UUID

from app.models.order import OrderStatus
from app.models.route import StopType
from app.repositories.rider_location_repository import haversine_km


@dataclass(frozen=True, slots=True)
class EtaEstimate:
    """Result of an ETA calculation for an active order."""

    eta_minutes: float | None
    distance_remaining_km: float | None
    is_live_location_used: bool


@dataclass(frozen=True, slots=True)
class RouteStopPoint:
    """Minimal ordered pending stop representation for combined route ETA calculation."""

    order_id: UUID
    stop_type: StopType
    sequence: int
    latitude: float
    longitude: float


@dataclass(frozen=True, slots=True)
class BatchedEtaEstimate:
    """Result of a combined multi-stop ETA calculation for one order on an active route."""

    eta_minutes: float | None
    distance_remaining_km: float | None
    is_live_location_used: bool
    stops_ahead: int | None


def _is_valid_lat_lng(lat: float | None, lng: float | None) -> bool:
    if lat is None or lng is None:
        return False
    if isinstance(lat, bool) or isinstance(lng, bool):
        return False
    if not (math.isfinite(lat) and math.isfinite(lng)):
        return False
    return -90.0 <= lat <= 90.0 and -180.0 <= lng <= 180.0


def _is_fresh_location(
    *,
    last_seen_epoch: float | None,
    now_epoch: float,
    freshness_seconds: int,
) -> bool:
    if last_seen_epoch is None or not math.isfinite(last_seen_epoch):
        return False
    age_seconds = now_epoch - last_seen_epoch
    if age_seconds < -5.0:
        return False
    return age_seconds <= float(freshness_seconds)


class EtaService:
    """Computes straight-line delivery ETA from fresh rider, restaurant, and delivery points."""

    def __init__(
        self,
        *,
        avg_speed_kmh: float = 25.0,
        prep_buffer_minutes: float = 0.0,
        freshness_seconds: int = 60,
    ) -> None:
        if not math.isfinite(avg_speed_kmh) or avg_speed_kmh <= 0.0:
            raise ValueError("avg_speed_kmh must be a positive finite number.")
        if not math.isfinite(prep_buffer_minutes) or prep_buffer_minutes < 0.0:
            raise ValueError("prep_buffer_minutes must be a non-negative finite number.")
        self._avg_speed_kmh = avg_speed_kmh
        self._prep_buffer_minutes = prep_buffer_minutes
        self._freshness_seconds = freshness_seconds

    def estimate(
        self,
        *,
        order_status: OrderStatus,
        delivery_lat: float | None,
        delivery_lng: float | None,
        restaurant_lat: float | None,
        restaurant_lng: float | None,
        rider_lat: float | None,
        rider_lng: float | None,
        rider_last_seen_epoch: float | None,
        now_epoch: float,
    ) -> EtaEstimate:
        """Compute ETA in minutes for `order_status` without ever using stale coordinates."""
        if order_status in {OrderStatus.DELIVERED, OrderStatus.CANCELLED}:
            return EtaEstimate(
                eta_minutes=None,
                distance_remaining_km=None,
                is_live_location_used=False,
            )

        if not _is_valid_lat_lng(delivery_lat, delivery_lng):
            return EtaEstimate(
                eta_minutes=None,
                distance_remaining_km=None,
                is_live_location_used=False,
            )

        if not _is_fresh_location(
            last_seen_epoch=rider_last_seen_epoch,
            now_epoch=now_epoch,
            freshness_seconds=self._freshness_seconds,
        ):
            return EtaEstimate(
                eta_minutes=None,
                distance_remaining_km=None,
                is_live_location_used=False,
            )

        if not _is_valid_lat_lng(rider_lat, rider_lng):
            return EtaEstimate(
                eta_minutes=None,
                distance_remaining_km=None,
                is_live_location_used=False,
            )

        assert delivery_lat is not None and delivery_lng is not None
        assert rider_lat is not None and rider_lng is not None

        if order_status == OrderStatus.PICKED_UP:
            remaining_km = haversine_km(rider_lat, rider_lng, delivery_lat, delivery_lng)
            eta_raw = (remaining_km / self._avg_speed_kmh) * 60.0
        else:
            if not _is_valid_lat_lng(restaurant_lat, restaurant_lng):
                return EtaEstimate(
                    eta_minutes=None,
                    distance_remaining_km=None,
                    is_live_location_used=False,
                )
            assert restaurant_lat is not None and restaurant_lng is not None
            to_pickup_km = haversine_km(rider_lat, rider_lng, restaurant_lat, restaurant_lng)
            to_drop_km = haversine_km(restaurant_lat, restaurant_lng, delivery_lat, delivery_lng)
            remaining_km = to_pickup_km + to_drop_km
            eta_raw = (remaining_km / self._avg_speed_kmh) * 60.0 + self._prep_buffer_minutes

        return EtaEstimate(
            eta_minutes=round(eta_raw, 1),
            distance_remaining_km=round(remaining_km, 3),
            is_live_location_used=True,
        )

    def estimate_batched(
        self,
        *,
        order_status: OrderStatus,
        target_order_id: UUID,
        pending_stops: list[RouteStopPoint],
        rider_lat: float | None,
        rider_lng: float | None,
        rider_last_seen_epoch: float | None,
        now_epoch: float,
        dwell_minutes: float = 2.0,
    ) -> BatchedEtaEstimate:
        """Compute ETA by walking ordered pending stops from the rider's fresh GPS position."""
        if order_status in {OrderStatus.DELIVERED, OrderStatus.CANCELLED}:
            return BatchedEtaEstimate(
                eta_minutes=None,
                distance_remaining_km=None,
                is_live_location_used=False,
                stops_ahead=None,
            )

        if not _is_fresh_location(
            last_seen_epoch=rider_last_seen_epoch,
            now_epoch=now_epoch,
            freshness_seconds=self._freshness_seconds,
        ) or not _is_valid_lat_lng(rider_lat, rider_lng):
            return BatchedEtaEstimate(
                eta_minutes=None,
                distance_remaining_km=None,
                is_live_location_used=False,
                stops_ahead=None,
            )

        assert rider_lat is not None and rider_lng is not None
        ordered = sorted(pending_stops, key=lambda stop: stop.sequence)
        curr_lat, curr_lng = rider_lat, rider_lng
        total_km = 0.0
        stops_ahead = 0
        has_pending_pickup = False
        found_target_dropoff = False

        for stop in ordered:
            if not _is_valid_lat_lng(stop.latitude, stop.longitude):
                return BatchedEtaEstimate(
                    eta_minutes=None,
                    distance_remaining_km=None,
                    is_live_location_used=False,
                    stops_ahead=None,
                )
            total_km += haversine_km(curr_lat, curr_lng, stop.latitude, stop.longitude)
            curr_lat, curr_lng = stop.latitude, stop.longitude
            if stop.order_id == target_order_id and stop.stop_type == StopType.DROPOFF:
                found_target_dropoff = True
                break
            stops_ahead += 1
            if stop.stop_type == StopType.PICKUP:
                has_pending_pickup = True

        if not found_target_dropoff:
            return BatchedEtaEstimate(
                eta_minutes=None,
                distance_remaining_km=None,
                is_live_location_used=False,
                stops_ahead=None,
            )

        safe_dwell = max(0.0, dwell_minutes) if math.isfinite(dwell_minutes) else 0.0
        eta_raw = (
            (total_km / self._avg_speed_kmh) * 60.0
            + (stops_ahead * safe_dwell)
            + (self._prep_buffer_minutes if has_pending_pickup else 0.0)
        )
        return BatchedEtaEstimate(
            eta_minutes=round(eta_raw, 1),
            distance_remaining_km=round(total_km, 3),
            is_live_location_used=True,
            stops_ahead=stops_ahead,
        )
