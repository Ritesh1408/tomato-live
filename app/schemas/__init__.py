"""Pydantic v2 request and response schemas package."""

from app.schemas.auth import LoginRequest, RegisterRequest, TokenResponse, UserResponse
from app.schemas.common import ErrorBody, ErrorDetail, ErrorResponse
from app.schemas.health import DependencyHealth, LivenessResponse, ReadinessResponse
from app.schemas.order import CreateOrderRequest, OrderResponse, UpdateOrderStatusRequest
from app.schemas.payment import (
    PaymentSucceededData,
    PaymentWebhookPayload,
    PaymentWebhookResponse,
)

__all__ = [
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
    "TokenResponse",
    "UpdateOrderStatusRequest",
    "UserResponse",
]
