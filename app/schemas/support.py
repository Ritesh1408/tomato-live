"""Pydantic v2 request, response, and tool schemas for AI customer support."""

from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.models.order import OrderStatus, PaymentStatus
from app.schemas.tracking import RiderCoordinates, TrackingStatus


class DelayClassification(StrEnum):
    """Deterministic delivery delay classifications backed by system evidence."""

    PAYMENT_PENDING = "PAYMENT_PENDING"
    RESTAURANT_PREPARATION_DELAY = "RESTAURANT_PREPARATION_DELAY"
    NO_RIDER_AVAILABLE = "NO_RIDER_AVAILABLE"
    RIDER_ASSIGNMENT_DELAY = "RIDER_ASSIGNMENT_DELAY"
    LOCATION_UNAVAILABLE = "LOCATION_UNAVAILABLE"
    RIDER_NOT_MOVING = "RIDER_NOT_MOVING"
    DELIVERY_DELAY = "DELIVERY_DELAY"
    UNKNOWN = "UNKNOWN"


class SupportChatRequest(BaseModel):
    """Request payload accepted by `POST /api/support/chat`.

    Customer identity is always derived from the verified Bearer JWT token;
    `customer_id` is intentionally never accepted.
    """

    model_config = ConfigDict(extra="forbid")

    message: str = Field(min_length=1, max_length=4000)
    conversation_id: UUID | None = None

    @field_validator("message")
    @classmethod
    def _validate_message(cls, value: str) -> str:
        """Trim surrounding whitespace and reject blank messages."""
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("message must not be blank.")
        return cleaned


class SupportToolSource(BaseModel):
    """Safe factual source entry describing a backend tool executed for this turn."""

    tool: str
    description: str


class SupportChatResponse(BaseModel):
    """Customer support assistant response grounded strictly in authorized backend tools."""

    conversation_id: UUID
    answer: str
    sources: list[SupportToolSource] = Field(default_factory=list)
    escalation_required: bool = False
    classification: DelayClassification | None = None
    provider: str
    model: str
    is_mock: bool = False
    provider_degraded: bool = False


# --- Strict tool argument schemas (`extra="forbid"` rejects spoofed customer_id/SQL/URLs) ---


class GetCustomerOrdersArgs(BaseModel):
    """Arguments for `get_customer_orders`."""

    model_config = ConfigDict(extra="forbid")

    limit: int = Field(default=5, ge=1, le=20)


class OrderIdToolArgs(BaseModel):
    """Shared argument schema for order-scoped read-only tools."""

    model_config = ConfigDict(extra="forbid")

    order_id: UUID


# --- Customer-safe tool output schemas ---


class CustomerOrderSummary(BaseModel):
    """Summary entry returned by `get_customer_orders`."""

    order_id: UUID
    status: OrderStatus
    payment_status: PaymentStatus
    restaurant_name: str
    total: Decimal
    currency: str
    created_at: datetime


class OrderDetailsOutput(BaseModel):
    """Customer-safe order details (excludes rider PII/IDs and internal metadata)."""

    order_id: UUID
    status: OrderStatus
    payment_status: PaymentStatus
    restaurant_name: str
    total: Decimal
    currency: str
    delivery_address: str
    has_assigned_rider: bool
    created_at: datetime
    updated_at: datetime


class OrderTrackingOutput(BaseModel):
    """Customer-safe live tracking snapshot reusing Phase 6 ETA and freshness rules."""

    order_id: UUID
    order_status: OrderStatus
    tracking_status: TrackingStatus
    rider_location: RiderCoordinates | None = None
    location_timestamp: datetime | None = None
    eta_minutes: float | None = None
    eta_basis: Literal["haversine_straight_line"] | None = None


class PaymentStatusOutput(BaseModel):
    """Authoritative payment status (never inferred from order status)."""

    order_id: UUID
    payment_status: PaymentStatus
    total: Decimal
    currency: str


class DelayClassificationOutput(BaseModel):
    """Evidence-backed deterministic delay classification result."""

    order_id: UUID
    classification: DelayClassification
    evidence: list[str]
    timestamps: dict[str, str]
    confidence: Literal["HIGH", "MEDIUM", "LOW"]
    escalation_required: bool


class RestaurantInfoOutput(BaseModel):
    """Only existing safe database fields for the order's restaurant."""

    restaurant_name: str
    pickup_address: str | None = None
    has_pickup_location: bool
