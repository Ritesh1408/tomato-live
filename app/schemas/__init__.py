"""Pydantic v2 request and response schemas package."""

from app.schemas.auth import LoginRequest, RegisterRequest, TokenResponse, UserResponse
from app.schemas.common import ErrorBody, ErrorDetail, ErrorResponse
from app.schemas.dispatch import AcceptOfferResponse, RiderOfferResponse
from app.schemas.health import DependencyHealth, LivenessResponse, ReadinessResponse
from app.schemas.order import CreateOrderRequest, OrderResponse, UpdateOrderStatusRequest
from app.schemas.payment import (
    PaymentSucceededData,
    PaymentWebhookPayload,
    PaymentWebhookResponse,
)
from app.schemas.restaurant import (
    RestaurantLocationResponse,
    UpdateRestaurantLocationRequest,
)
from app.schemas.rider import (
    RiderAvailabilityStatus,
    RiderLocationResponse,
    UpdateRiderLocationRequest,
)
from app.schemas.tracking import (
    RiderCoordinates,
    TrackingEventName,
    TrackingEventPayload,
    TrackingHeartbeatPayload,
    TrackingStatus,
)

__all__ = [
    "AcceptOfferResponse",
    "CreateOrderRequest",
    "DependencyHealth",
    "ErrorBody",
    "ErrorDetail",
    "ErrorResponse",
    "LivenessResponse",
    "LoginRequest",
    "OrderResponse",
    "PaymentSucceededData",
    "PaymentWebhookPayload",
    "PaymentWebhookResponse",
    "ReadinessResponse",
    "RegisterRequest",
    "RestaurantLocationResponse",
    "RiderAvailabilityStatus",
    "RiderCoordinates",
    "RiderLocationResponse",
    "RiderOfferResponse",
    "TokenResponse",
    "TrackingEventName",
    "TrackingEventPayload",
    "TrackingHeartbeatPayload",
    "TrackingStatus",
    "UpdateOrderStatusRequest",
    "UpdateRestaurantLocationRequest",
    "UpdateRiderLocationRequest",
    "UserResponse",
]
