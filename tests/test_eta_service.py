"""Unit tests for deterministic straight-line Haversine ETA estimation."""

import math

import pytest

from app.models.order import OrderStatus
from app.repositories.rider_location_repository import haversine_km
from app.schemas.tracking import TrackingStatus, derive_tracking_status
from app.services.eta_service import EtaService
from app.services.tracking_service import format_sse_frame


def test_eta_before_pickup_includes_both_legs_and_prep_buffer() -> None:
    """Before PICKED_UP, ETA covers rider -> restaurant -> delivery plus prep buffer."""
    service = EtaService(avg_speed_kmh=30.0, prep_buffer_minutes=5.0, freshness_seconds=60)
    now = 1_700_000_000.0
    rider = (17.3800, 78.4800)
    rest = (17.3900, 78.4900)
    drop = (17.4100, 78.5100)

    expected_km = haversine_km(*rider, *rest) + haversine_km(*rest, *drop)
    expected_min = round((expected_km / 30.0) * 60.0 + 5.0, 1)

    for status in (OrderStatus.PLACED, OrderStatus.ACCEPTED, OrderStatus.READY):
        est = service.estimate(
            order_status=status,
            delivery_lat=drop[0],
            delivery_lng=drop[1],
            restaurant_lat=rest[0],
            restaurant_lng=rest[1],
            rider_lat=rider[0],
            rider_lng=rider[1],
            rider_last_seen_epoch=now - 10.0,
            now_epoch=now,
        )
        assert est.is_live_location_used is True
        assert est.eta_minutes == expected_min
        assert est.distance_remaining_km == round(expected_km, 3)


def test_eta_after_pickup_uses_only_remaining_delivery_leg() -> None:
    """After PICKED_UP, ETA excludes restaurant pickup and works without restaurant coords."""
    service = EtaService(avg_speed_kmh=25.0, prep_buffer_minutes=10.0, freshness_seconds=60)
    now = 1_700_000_000.0
    rider = (17.3950, 78.4950)
    drop = (17.4150, 78.5150)

    expected_km = haversine_km(*rider, *drop)
    expected_min = round((expected_km / 25.0) * 60.0, 1)

    est = service.estimate(
        order_status=OrderStatus.PICKED_UP,
        delivery_lat=drop[0],
        delivery_lng=drop[1],
        restaurant_lat=None,
        restaurant_lng=None,
        rider_lat=rider[0],
        rider_lng=rider[1],
        rider_last_seen_epoch=now - 60.0,  # exact 60s boundary is fresh
        now_epoch=now,
    )
    assert est.is_live_location_used is True
    assert est.eta_minutes == expected_min
    assert est.distance_remaining_km == round(expected_km, 3)


def test_eta_returns_none_for_missing_stale_terminal_and_missing_restaurant() -> None:
    """Never return a misleading live ETA when location is missing/stale or order is terminal."""
    service = EtaService(avg_speed_kmh=25.0, freshness_seconds=60)
    now = 1_700_000_000.0
    common = dict(
        delivery_lat=17.41,
        delivery_lng=78.51,
        restaurant_lat=17.39,
        restaurant_lng=78.49,
        rider_lat=17.38,
        rider_lng=78.48,
        now_epoch=now,
    )

    # Missing rider location.
    assert service.estimate(order_status=OrderStatus.READY, rider_last_seen_epoch=None, **common).eta_minutes is None
    # Stale rider location (>60s old).
    stale = service.estimate(order_status=OrderStatus.PICKED_UP, rider_last_seen_epoch=now - 60.1, **common)
    assert stale.eta_minutes is None and stale.is_live_location_used is False
    # Excessive future skew (<-5s).
    skew = service.estimate(order_status=OrderStatus.PICKED_UP, rider_last_seen_epoch=now + 10.0, **common)
    assert skew.eta_minutes is None and skew.is_live_location_used is False
    # Missing restaurant pickup coords before pickup.
    no_rest = service.estimate(
        order_status=OrderStatus.READY,
        delivery_lat=17.41,
        delivery_lng=78.51,
        restaurant_lat=None,
        restaurant_lng=None,
        rider_lat=17.38,
        rider_lng=78.48,
        rider_last_seen_epoch=now,
        now_epoch=now,
    )
    assert no_rest.eta_minutes is None and no_rest.is_live_location_used is False
    # Terminal orders.
    for terminal in (OrderStatus.DELIVERED, OrderStatus.CANCELLED):
        t_est = service.estimate(order_status=terminal, rider_last_seen_epoch=now, **common)
        assert t_est.eta_minutes is None
        assert t_est.distance_remaining_km is None
        assert t_est.is_live_location_used is False


@pytest.mark.parametrize(
    ("r_lat", "r_lng"),
    [
        (91.0, 0.0),
        (-91.0, 0.0),
        (0.0, 181.0),
        (0.0, -181.0),
        (math.nan, 78.48),
        (17.38, math.inf),
        (True, 78.48),
    ],
)
def test_eta_rejects_invalid_and_non_finite_coordinates(r_lat: float, r_lng: float) -> None:
    """Invalid or non-finite coordinates safely produce None instead of crashing."""
    service = EtaService(avg_speed_kmh=25.0, freshness_seconds=60)
    est = service.estimate(
        order_status=OrderStatus.PICKED_UP,
        delivery_lat=17.41,
        delivery_lng=78.51,
        restaurant_lat=17.39,
        restaurant_lng=78.49,
        rider_lat=r_lat,
        rider_lng=r_lng,
        rider_last_seen_epoch=100.0,
        now_epoch=100.0,
    )
    assert est.eta_minutes is None and est.is_live_location_used is False


def test_eta_geographic_boundaries_zero_distance_and_tracking_status_helpers() -> None:
    """Verify antimeridian, polar, zero-distance ETA, status mapping, and SSE framing."""
    service = EtaService(avg_speed_kmh=25.0, freshness_seconds=60)
    now = 1_700_000_000.0

    same = service.estimate(
        order_status=OrderStatus.PICKED_UP,
        delivery_lat=17.41,
        delivery_lng=78.51,
        restaurant_lat=17.39,
        restaurant_lng=78.49,
        rider_lat=17.41,
        rider_lng=78.51,
        rider_last_seen_epoch=now,
        now_epoch=now,
    )
    assert same.eta_minutes == 0.0 and same.distance_remaining_km == 0.0

    antimeridian = service.estimate(
        order_status=OrderStatus.PICKED_UP,
        delivery_lat=0.0,
        delivery_lng=-179.9,
        restaurant_lat=0.0,
        restaurant_lng=179.9,
        rider_lat=0.0,
        rider_lng=179.9,
        rider_last_seen_epoch=now,
        now_epoch=now,
    )
    assert antimeridian.distance_remaining_km is not None
    assert 20.0 < antimeridian.distance_remaining_km < 25.0

    polar = service.estimate(
        order_status=OrderStatus.PICKED_UP,
        delivery_lat=90.0,
        delivery_lng=0.0,
        restaurant_lat=89.0,
        restaurant_lng=0.0,
        rider_lat=89.0,
        rider_lng=0.0,
        rider_last_seen_epoch=now,
        now_epoch=now,
    )
    assert polar.distance_remaining_km is not None and polar.distance_remaining_km > 100.0

    assert derive_tracking_status(order_status=OrderStatus.PLACED, has_assigned_rider=False, has_fresh_rider_location=False) == TrackingStatus.AWAITING_RESTAURANT
    assert derive_tracking_status(order_status=OrderStatus.ACCEPTED, has_assigned_rider=False, has_fresh_rider_location=False) == TrackingStatus.PREPARING
    assert derive_tracking_status(order_status=OrderStatus.READY, has_assigned_rider=False, has_fresh_rider_location=False) == TrackingStatus.PREPARING
    assert derive_tracking_status(order_status=OrderStatus.READY, has_assigned_rider=True, has_fresh_rider_location=False) == TrackingStatus.RIDER_ASSIGNED
    assert derive_tracking_status(order_status=OrderStatus.READY, has_assigned_rider=True, has_fresh_rider_location=True) == TrackingStatus.EN_ROUTE_TO_PICKUP
    assert derive_tracking_status(order_status=OrderStatus.PICKED_UP, has_assigned_rider=True, has_fresh_rider_location=True) == TrackingStatus.OUT_FOR_DELIVERY
    assert derive_tracking_status(order_status=OrderStatus.DELIVERED, has_assigned_rider=True, has_fresh_rider_location=True) == TrackingStatus.DELIVERED
    assert derive_tracking_status(order_status=OrderStatus.CANCELLED, has_assigned_rider=False, has_fresh_rider_location=False) == TrackingStatus.CANCELLED

    frame = format_sse_frame(event_name="heartbeat", data_json='{"a":1}\n', event_id="1-0")
    assert frame == 'id: 1-0\nevent: heartbeat\ndata: {"a":1}\n\n'
