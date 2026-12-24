"""Pydantic v2 schemas for payment webhook payloads and responses."""

from decimal import Decimal
import re
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field, field_validator

from app.models.order import OrderStatus, PaymentStatus

_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f]")


class PaymentSucceededData(BaseModel):
    """Typed payload data required for `payment.succeeded` webhook events."""

    order_id: UUID
    amount: Decimal = Field(gt=0, max_digits=12, decimal_places=2)

    @field_validator("amount", mode="before")
    @classmethod
    def _reject_bool_amount(cls, value: object) -> object:
        """Disallow boolean values that Python otherwise treats as integers."""
        if isinstance(value, bool):
            raise ValueError("amount must be a numeric value, not a boolean.")
        return value

    @field_validator("amount")
    @classmethod
    def _require_finite_amount(cls, value: Decimal) -> Decimal:
        """Ensure monetary amount is finite."""
        if not value.is_finite():
            raise ValueError("amount must be finite.")
        return value


class PaymentWebhookPayload(BaseModel):
    """Outer envelope for incoming payment webhook events."""

    id: str = Field(min_length=1, max_length=255)
    type: str = Field(min_length=1, max_length=100)
    data: dict[str, Any]

    @field_validator("id", "type")
    @classmethod
    def _strip_non_blank(cls, value: str) -> str:
        """Trim identifier/type strings and reject blanks or control characters."""
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Field must not be blank.")
        if _CONTROL_CHAR_RE.search(cleaned):
            raise ValueError("Field must not contain control characters.")
        return cleaned


class PaymentWebhookResponse(BaseModel):
    """Consistent acknowledgement returned after processing a verified webhook event."""

    event_id: str
    event_type: str
    status: Literal["processed", "duplicate", "ignored"]
    duplicate: bool = False
    order_id: UUID | None = None
    payment_status: PaymentStatus | None = None
    order_status: OrderStatus | None = None
    message: str
