"""Pydantic v2 request and response schemas package."""

from app.schemas.auth import LoginRequest, RegisterRequest, TokenResponse, UserResponse
from app.schemas.common import ErrorBody, ErrorDetail, ErrorResponse
from app.schemas.dispatch import (
    AcceptOfferResponse,
    RiderOfferListResponse,
    RiderOfferResponse,
    RiderOfferSummary,
)
from app.schemas.eval import EvalActorsRequest, EvalActorsResponse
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
from app.schemas.support import (
    DelayClassification,
    SupportChatRequest,
    SupportChatResponse,
    SupportToolSource,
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
    "DelayClassification",
    "DependencyHealth",
    "ErrorBody",
    "ErrorDetail",
    "ErrorResponse",
    "EvalActorsRequest",
    "EvalActorsResponse",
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
    "RiderOfferListResponse",
    "RiderOfferResponse",
    "RiderOfferSummary",
    "SupportChatRequest",
    "SupportChatResponse",
    "SupportToolSource",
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
