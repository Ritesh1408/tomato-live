"""SQLAlchemy 2.x Order ORM model and lifecycle/payment enumerations."""

from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from sqlalchemy import (
    CheckConstraint,
    DateTime,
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
    from app.models.user import User


class OrderStatus(StrEnum):
    """Lifecycle states for a food delivery order."""

    PLACED = "PLACED"
    ACCEPTED = "ACCEPTED"
    READY = "READY"
    PICKED_UP = "PICKED_UP"
    DELIVERED = "DELIVERED"
    CANCELLED = "CANCELLED"


class PaymentStatus(StrEnum):
    """Payment settlement state for an order (confirmation arrives in Phase 3)."""

    UNPAID = "UNPAID"
    PAID = "PAID"
    FAILED = "FAILED"
    REFUNDED = "REFUNDED"


class Order(TimestampMixin, Base):
    """Food delivery order linked to a customer user and a restaurant user."""

    __tablename__ = "orders"
    __table_args__ = (
        UniqueConstraint(
            "customer_id",
            "idempotency_key",
            name="uq_orders_customer_idempotency_key",
        ),
        CheckConstraint("total > 0", name="total_positive"),
        CheckConstraint(
            "char_length(currency) = 3 AND currency = upper(currency)",
            name="currency_iso3",
        ),
        CheckConstraint(
            "char_length(btrim(delivery_address)) > 0",
            name="delivery_address_not_blank",
        ),
        CheckConstraint(
            "delivery_latitude >= -90 AND delivery_latitude <= 90",
            name="delivery_latitude_range",
        ),
        CheckConstraint(
            "delivery_longitude >= -180 AND delivery_longitude <= 180",
            name="delivery_longitude_range",
        ),
        CheckConstraint(
            "char_length(btrim(idempotency_key)) > 0",
            name="idempotency_key_not_blank",
        ),
        Index("ix_orders_created_at", "created_at"),
        Index("ix_orders_customer_created_at", "customer_id", "created_at"),
        Index(
            "ix_orders_restaurant_ready_unassigned",
            "restaurant_id",
            "id",
            postgresql_where=text(
                "status = 'READY' AND payment_status = 'PAID' AND assigned_rider_id IS NULL"
            ),
        ),
        Index(
            "ix_orders_active_rider_assignments",
            "assigned_rider_id",
            postgresql_where=text(
                "assigned_rider_id IS NOT NULL AND status IN ('READY', 'PICKED_UP')"
            ),
        ),
    )

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        default=uuid4,
        server_default=text("gen_random_uuid()"),
    )
    customer_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    restaurant_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    assigned_rider_id: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="RESTRICT"),
        nullable=True,
        index=True,
    )
    assigned_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    status: Mapped[OrderStatus] = mapped_column(
        Enum(
            OrderStatus,
            name="order_status",
            native_enum=False,
            create_constraint=True,
            length=20,
            values_callable=lambda enum_cls: [member.value for member in enum_cls],
        ),
        nullable=False,
        default=OrderStatus.PLACED,
        server_default=OrderStatus.PLACED.value,
        index=True,
    )
    total: Mapped[Decimal] = mapped_column(Numeric(12, 2), nullable=False)
    currency: Mapped[str] = mapped_column(
        String(3),
        nullable=False,
        default="INR",
        server_default="INR",
    )
    payment_status: Mapped[PaymentStatus] = mapped_column(
        Enum(
            PaymentStatus,
            name="payment_status",
            native_enum=False,
            create_constraint=True,
            length=20,
            values_callable=lambda enum_cls: [member.value for member in enum_cls],
        ),
        nullable=False,
        default=PaymentStatus.UNPAID,
        server_default=PaymentStatus.UNPAID.value,
        index=True,
    )
    delivery_address: Mapped[str] = mapped_column(String(500), nullable=False)
    delivery_latitude: Mapped[Decimal] = mapped_column(Numeric(9, 6), nullable=False)
    delivery_longitude: Mapped[Decimal] = mapped_column(Numeric(9, 6), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False)
    request_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    cancelled_by_id: Mapped[UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="SET NULL"),
        nullable=True,
    )
    cancellation_reason: Mapped[str | None] = mapped_column(String(500), nullable=True)

    customer: Mapped["User"] = relationship(
        "User",
        foreign_keys=[customer_id],
        back_populates="customer_orders",
    )
    restaurant: Mapped["User"] = relationship(
        "User",
        foreign_keys=[restaurant_id],
        back_populates="restaurant_orders",
    )
    cancelled_by: Mapped["User | None"] = relationship(
        "User",
        foreign_keys=[cancelled_by_id],
    )
    assigned_rider: Mapped["User | None"] = relationship(
        "User",
        foreign_keys=[assigned_rider_id],
    )
