"""SQLAlchemy 2.x model for durable idempotent payment webhook event auditing."""

from decimal import Decimal
from enum import StrEnum
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    Enum,
    ForeignKey,
    Index,
    Numeric,
    String,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base, TimestampMixin

if TYPE_CHECKING:
    from app.models.order import Order


class WebhookEventOutcome(StrEnum):
    """Terminal processing outcome persisted for a verified webhook event."""

    PROCESSED = "PROCESSED"
    IGNORED_ALREADY_PAID = "IGNORED_ALREADY_PAID"
    IGNORED_UNSUPPORTED = "IGNORED_UNSUPPORTED"


class PaymentWebhookEvent(TimestampMixin, Base):
    """Durable audit and idempotency record for processed payment webhook events.

    Stores only minimal processing metadata (never raw payloads, secrets, or signatures).
    """

    __tablename__ = "payment_webhook_events"
    __table_args__ = (
        UniqueConstraint(
            "provider_event_id",
            name="uq_payment_webhook_events_provider_event_id",
        ),
        CheckConstraint(
            "char_length(btrim(provider_event_id)) > 0",
            name="provider_event_id_not_blank",
        ),
        CheckConstraint(
            "char_length(btrim(event_type)) > 0",
            name="event_type_not_blank",
        ),
        CheckConstraint(
            "amount IS NULL OR amount > 0",
            name="amount_positive",
        ),
        CheckConstraint(
            "char_length(payload_sha256) = 64",
            name="payload_sha256_len",
        ),
        CheckConstraint(
            "provider_timestamp > 0",
            name="provider_timestamp_positive",
        ),
        Index("ix_payment_webhook_events_created_at", "created_at"),
    )

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        default=uuid4,
        server_default=text("gen_random_uuid()"),
    )
    provider_event_id: Mapped[str] = mapped_column(
        String(255),
        nullable=False,
    )
    event_type: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
        index=True,
    )
    order_id: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("orders.id", ondelete="RESTRICT"),
        nullable=True,
        index=True,
    )
    amount: Mapped[Decimal | None] = mapped_column(
        Numeric(12, 2),
        nullable=True,
    )
    payload_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    outcome: Mapped[WebhookEventOutcome] = mapped_column(
        Enum(
            WebhookEventOutcome,
            name="webhook_event_outcome",
            native_enum=False,
            create_constraint=True,
            length=32,
            values_callable=lambda enum_cls: [member.value for member in enum_cls],
        ),
        nullable=False,
        index=True,
    )
    provider_timestamp: Mapped[int] = mapped_column(BigInteger, nullable=False)

    order: Mapped["Order | None"] = relationship("Order", foreign_keys=[order_id])
