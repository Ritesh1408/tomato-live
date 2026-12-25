"""Pydantic v2 schemas for real-time SSE order tracking events and ETA payloads."""

from datetime import datetime
from enum import StrEnum
from typing import Literal
from uuid import UUID

from pydantic import BaseModel

from app.models.order import OrderStatus


class TrackingStatus(StrEnum):
    """Customer-facing delivery progress status derived from order & assignment state."""

    AWAITING_RESTAURANT = "AWAITING_RESTAURANT"
    PREPARING = "PREPARING"
    RIDER_ASSIGNED = "RIDER_ASSIGNED"
    EN_ROUTE_TO_PICKUP = "EN_ROUTE_TO_PICKUP"
    OUT_FOR_DELIVERY = "OUT_FOR_DELIVERY"
    DELIVERED = "DELIVERED"
    CANCELLED = "CANCELLED"


class TrackingEventName(StrEnum):
    """SSE event types emitted on `GET /api/orders/{id}/track`."""

    SNAPSHOT = "snapshot"
    ORDER_STATUS_UPDATED = "order.status_updated"
    RIDER_ASSIGNED = "rider.assigned"
    RIDER_LOCATION_UPDATED = "rider.location_updated"
    RIDER_LOCATION_STALE = "rider.location_stale"
    ORDER_COMPLETED = "order.completed"
    ORDER_CANCELLED = "order.cancelled"
    HEARTBEAT = "heartbeat"


class RiderCoordinates(BaseModel):
    """Fresh rider WGS-84 GPS coordinates exposed to authorized order trackers."""

    lat: float
    lng: float


class TrackingEventPayload(BaseModel):
    """Customer-safe payload emitted for tracking snapshots and state/location updates.

    Intentionally excludes rider phone/email, customer PII, credentials, payment
    webhook metadata, and internal dispatch identifiers.
    """

    order_id: UUID
    order_status: OrderStatus
    tracking_status: TrackingStatus
    rider_location: RiderCoordinates | None = None
    location_timestamp: datetime | None = None
    eta_minutes: float | None = None
    eta_basis: Literal["haversine_straight_line"] | None = None
    stops_ahead: int | None = None
    event_timestamp: datetime


class TrackingHeartbeatPayload(BaseModel):
    """Lightweight keep-alive payload emitted periodically on idle SSE connections."""

    order_id: UUID
    timestamp: datetime


def derive_tracking_status(
    *,
    order_status: OrderStatus,
    has_assigned_rider: bool,
    has_fresh_rider_location: bool,
) -> TrackingStatus:
    """Map internal order status and assignment/location state to customer tracking status."""
    if order_status == OrderStatus.CANCELLED:
        return TrackingStatus.CANCELLED
    if order_status == OrderStatus.DELIVERED:
        return TrackingStatus.DELIVERED
    if order_status == OrderStatus.PICKED_UP:
        return TrackingStatus.OUT_FOR_DELIVERY
    if order_status == OrderStatus.READY:
        if has_assigned_rider and has_fresh_rider_location:
            return TrackingStatus.EN_ROUTE_TO_PICKUP
        if has_assigned_rider:
            return TrackingStatus.RIDER_ASSIGNED
        return TrackingStatus.PREPARING
    if order_status == OrderStatus.ACCEPTED:
        return TrackingStatus.PREPARING
    return TrackingStatus.AWAITING_RESTAURANT
