"""Pydantic v2 request and response schemas for order management endpoints."""

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.models.order import OrderStatus, PaymentStatus


class CreateOrderRequest(BaseModel):
    """Payload for creating a new unpaid order in `PLACED` state.

    `customer_id` is intentionally absent and always derived from the
    authenticated caller's JWT token.
    """

    restaurant_id: UUID
    total: Decimal = Field(gt=0, max_digits=12, decimal_places=2)
    currency: str = Field(default="INR", min_length=3, max_length=3, pattern=r"^[A-Z]{3}$")
    delivery_address: str = Field(min_length=1, max_length=500)
    delivery_latitude: Decimal = Field(ge=-90, le=90, max_digits=9, decimal_places=6)
    delivery_longitude: Decimal = Field(ge=-180, le=180, max_digits=9, decimal_places=6)

    @field_validator("currency", mode="before")
    @classmethod
    def _normalize_currency(cls, value: object) -> object:
        """Uppercase and trim ISO 4217 currency codes before validation."""
        return value.strip().upper() if isinstance(value, str) else value

    @field_validator("delivery_address")
    @classmethod
    def _validate_delivery_address(cls, value: str) -> str:
        """Trim delivery address and reject blank whitespace-only values."""
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("delivery_address must not be blank.")
        return cleaned


class UpdateOrderStatusRequest(BaseModel):
    """Payload for requesting an order lifecycle status transition."""

    status: OrderStatus
    reason: str | None = Field(default=None, max_length=500)

    @field_validator("reason")
    @classmethod
    def _normalize_reason(cls, value: str | None) -> str | None:
        """Trim optional cancellation reason and collapse blanks to None."""
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned or None


class OrderResponse(BaseModel):
    """Public order representation guaranteed to include `id`, `status`, and `total`."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    customer_id: UUID
    restaurant_id: UUID
    status: OrderStatus
    total: Decimal
    currency: str
    payment_status: PaymentStatus
    delivery_address: str
    delivery_latitude: Decimal
    delivery_longitude: Decimal
    idempotency_key: str
    assigned_rider_id: UUID | None = None
    assigned_at: datetime | None = None
    cancelled_by_id: UUID | None = None
    cancellation_reason: str | None = None
    created_at: datetime
    updated_at: datetime
