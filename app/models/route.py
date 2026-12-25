"""SQLAlchemy 2.x models for persistent delivery routes and ordered route stops."""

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


class RouteStatus(StrEnum):
    """Lifecycle states for a rider's delivery route."""

    ACTIVE = "ACTIVE"
    COMPLETED = "COMPLETED"
    CANCELLED = "CANCELLED"


class RouteOriginMode(StrEnum):
    """Whether a delivery route serves one order or a batched pair."""

    SINGLE = "SINGLE"
    BATCHED = "BATCHED"


class StopType(StrEnum):
    """Action performed at a route stop."""

    PICKUP = "PICKUP"
    DROPOFF = "DROPOFF"


class StopStatus(StrEnum):
    """Lifecycle states for an individual route stop."""

    PENDING = "PENDING"
    COMPLETED = "COMPLETED"
    CANCELLED = "CANCELLED"


class DeliveryRoute(TimestampMixin, Base):
    """Persistent active or historical route assigned to one rider (up to 2 orders)."""

    __tablename__ = "delivery_routes"
    __table_args__ = (
        CheckConstraint(
            "(status = 'ACTIVE' AND completed_at IS NULL) OR "
            "(status IN ('COMPLETED', 'CANCELLED') AND completed_at IS NOT NULL)",
            name="completed_at_matches_status",
        ),
        Index(
            "uq_delivery_routes_one_active_per_rider",
            "rider_id",
            unique=True,
            postgresql_where=text("status = 'ACTIVE'"),
        ),
        Index("ix_delivery_routes_rider_status", "rider_id", "status"),
    )

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        default=uuid4,
        server_default=text("gen_random_uuid()"),
    )
    rider_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="RESTRICT"),
        nullable=False,
    )
    status: Mapped[RouteStatus] = mapped_column(
        Enum(
            RouteStatus,
            name="route_status",
            native_enum=False,
            create_constraint=True,
            length=20,
            values_callable=lambda enum_cls: [member.value for member in enum_cls],
        ),
        nullable=False,
        default=RouteStatus.ACTIVE,
        server_default=RouteStatus.ACTIVE.value,
    )
    origin_mode: Mapped[RouteOriginMode] = mapped_column(
        Enum(
            RouteOriginMode,
            name="route_origin_mode",
            native_enum=False,
            create_constraint=True,
            length=20,
            values_callable=lambda enum_cls: [member.value for member in enum_cls],
        ),
        nullable=False,
        default=RouteOriginMode.SINGLE,
        server_default=RouteOriginMode.SINGLE.value,
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    rider: Mapped["User"] = relationship("User", foreign_keys=[rider_id])
    stops: Mapped[list["RouteStop"]] = relationship(
        "RouteStop",
        back_populates="route",
        order_by="RouteStop.sequence",
    )


class RouteStop(Base):
    """Ordered pickup or drop-off stop belonging to one delivery route and order."""

    __tablename__ = "route_stops"
    __table_args__ = (
        UniqueConstraint("route_id", "sequence", name="uq_route_stops_route_sequence"),
        Index(
            "uq_route_stops_active_order_stop_type",
            "order_id",
            "stop_type",
            unique=True,
            postgresql_where=text("status IN ('PENDING', 'COMPLETED')"),
        ),
        CheckConstraint("sequence >= 1", name="sequence_positive"),
        CheckConstraint("latitude >= -90 AND latitude <= 90", name="latitude_range"),
        CheckConstraint("longitude >= -180 AND longitude <= 180", name="longitude_range"),
        CheckConstraint(
            "(status = 'PENDING' AND completed_at IS NULL) OR "
            "(status IN ('COMPLETED', 'CANCELLED') AND completed_at IS NOT NULL)",
            name="completed_at_matches_status",
        ),
        Index("ix_route_stops_route_status_seq", "route_id", "status", "sequence"),
        Index("ix_route_stops_order_id", "order_id"),
    )

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        default=uuid4,
        server_default=text("gen_random_uuid()"),
    )
    route_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("delivery_routes.id", ondelete="CASCADE"),
        nullable=False,
    )
    order_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("orders.id", ondelete="CASCADE"),
        nullable=False,
    )
    stop_type: Mapped[StopType] = mapped_column(
        Enum(
            StopType,
            name="route_stop_type",
            native_enum=False,
            create_constraint=True,
            length=20,
            values_callable=lambda enum_cls: [member.value for member in enum_cls],
        ),
        nullable=False,
    )
    sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[StopStatus] = mapped_column(
        Enum(
            StopStatus,
            name="route_stop_status",
            native_enum=False,
            create_constraint=True,
            length=20,
            values_callable=lambda enum_cls: [member.value for member in enum_cls],
        ),
        nullable=False,
        default=StopStatus.PENDING,
        server_default=StopStatus.PENDING.value,
    )
    latitude: Mapped[Decimal] = mapped_column(Numeric(9, 6), nullable=False)
    longitude: Mapped[Decimal] = mapped_column(Numeric(9, 6), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    route: Mapped["DeliveryRoute"] = relationship("DeliveryRoute", back_populates="stops")
    order: Mapped["Order"] = relationship("Order", foreign_keys=[order_id])
