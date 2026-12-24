"""Deterministic straight-line Haversine ETA estimation service.

Note: Estimates use great-circle (Haversine) distance divided by a configurable
average speed (`ETA_AVG_SPEED_KMH`) plus optional prep buffer. This is NOT
road-network or live-traffic routing accuracy.
"""

from dataclasses import dataclass
import math

from app.models.order import OrderStatus
from app.repositories.rider_location_repository import haversine_km


@dataclass(frozen=True, slots=True)
class EtaEstimate:
    """Result of an ETA calculation for an active order."""

    eta_minutes: float | None
    distance_remaining_km: float | None
    is_live_location_used: bool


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
