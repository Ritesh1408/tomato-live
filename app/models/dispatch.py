"""SQLAlchemy 2.x models for durable dispatch outbox jobs and rider offers."""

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
    Integer,
    Numeric,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base, TimestampMixin

if TYPE_CHECKING:
    from app.models.order import Order
    from app.models.user import User


class DispatchJobStatus(StrEnum):
    """Lifecycle states for a durable order dispatch job (transactional outbox)."""

    PENDING = "PENDING"
    AWAITING_OFFER = "AWAITING_OFFER"
    ASSIGNED = "ASSIGNED"
    NO_RIDER_AVAILABLE = "NO_RIDER_AVAILABLE"
    MISSING_RESTAURANT_LOCATION = "MISSING_RESTAURANT_LOCATION"
    CANCELLED = "CANCELLED"


class OfferStatus(StrEnum):
    """Lifecycle states for a rider delivery offer."""

    PENDING = "PENDING"
    ACCEPTED = "ACCEPTED"
    EXPIRED = "EXPIRED"
    REJECTED = "REJECTED"
    CANCELLED = "CANCELLED"


class DispatchJob(TimestampMixin, Base):
    """Transactional outbox record tracking asynchronous dispatch for one paid READY order."""

    __tablename__ = "dispatch_jobs"
    __table_args__ = (
        UniqueConstraint("order_id", name="uq_dispatch_jobs_order_id"),
        CheckConstraint("attempt_count >= 0", name="attempt_count_non_negative"),
        CheckConstraint("max_attempts >= 1", name="max_attempts_positive"),
        Index(
            "ix_dispatch_jobs_outbox_pending",
            "next_run_at",
            postgresql_where=text("status = 'PENDING' AND published_at IS NULL"),
        ),
        Index(
            "ix_dispatch_jobs_active_next_run",
            "status",
            "next_run_at",
            postgresql_where=text("status IN ('PENDING', 'AWAITING_OFFER')"),
        ),
    )

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        default=uuid4,
        server_default=text("gen_random_uuid()"),
    )
    order_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("orders.id", ondelete="CASCADE"),
        nullable=False,
    )
    status: Mapped[DispatchJobStatus] = mapped_column(
        Enum(
            DispatchJobStatus,
            name="dispatch_job_status",
            native_enum=False,
            create_constraint=True,
            length=32,
            values_callable=lambda enum_cls: [member.value for member in enum_cls],
        ),
        nullable=False,
        default=DispatchJobStatus.PENDING,
        server_default=DispatchJobStatus.PENDING.value,
    )
    attempt_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    max_attempts: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=5,
        server_default=text("5"),
    )
    next_run_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    last_error: Mapped[str | None] = mapped_column(String(255), nullable=True)

    order: Mapped["Order"] = relationship("Order", foreign_keys=[order_id])
    offers: Mapped[list["RiderOffer"]] = relationship(
        "RiderOffer",
        back_populates="dispatch_job",
    )


class RiderOffer(TimestampMixin, Base):
    """Persistent offer extending a dispatch opportunity to a single rider."""

    __tablename__ = "rider_offers"
    __table_args__ = (
        UniqueConstraint("order_id", "rider_id", name="uq_rider_offers_order_rider"),
        CheckConstraint("distance_km >= 0", name="distance_km_non_negative"),
        Index(
            "uq_rider_offers_one_pending_per_order",
            "order_id",
            unique=True,
            postgresql_where=text("status = 'PENDING'"),
        ),
        Index(
            "uq_rider_offers_one_accepted_per_order",
            "order_id",
            unique=True,
            postgresql_where=text("status = 'ACCEPTED'"),
        ),
        Index(
            "ix_rider_offers_pending_expires_at",
            "expires_at",
            postgresql_where=text("status = 'PENDING'"),
        ),
        Index(
            "ix_rider_offers_rider_status_created",
            "rider_id",
            "status",
            "created_at",
        ),
    )

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        default=uuid4,
        server_default=text("gen_random_uuid()"),
    )
    dispatch_job_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("dispatch_jobs.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    order_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("orders.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    rider_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="RESTRICT"),
        nullable=False,
    )
    status: Mapped[OfferStatus] = mapped_column(
        Enum(
            OfferStatus,
            name="offer_status",
            native_enum=False,
            create_constraint=True,
            length=20,
            values_callable=lambda enum_cls: [member.value for member in enum_cls],
        ),
        nullable=False,
        default=OfferStatus.PENDING,
        server_default=OfferStatus.PENDING.value,
    )
    distance_km: Mapped[Decimal] = mapped_column(Numeric(8, 3), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )
    responded_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    dispatch_job: Mapped["DispatchJob"] = relationship(
        "DispatchJob",
        back_populates="offers",
    )
    order: Mapped["Order"] = relationship("Order", foreign_keys=[order_id])
    rider: Mapped["User"] = relationship("User", foreign_keys=[rider_id])
