"""SQLAlchemy 2.x User ORM model and role enumeration."""

from enum import StrEnum
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from sqlalchemy import Boolean, CheckConstraint, Enum, String, text
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base, TimestampMixin

if TYPE_CHECKING:
    from app.models.order import Order
    from app.models.restaurant_profile import RestaurantProfile
    from app.models.rider_profile import RiderProfile


class UserRole(StrEnum):
    """Supported authorization roles for Tomato Live users."""

    CUSTOMER = "CUSTOMER"
    RESTAURANT = "RESTAURANT"
    RIDER = "RIDER"
    ADMIN = "ADMIN"


class User(TimestampMixin, Base):
    """Application user account supporting customers, restaurants, riders, and admins."""

    __tablename__ = "users"
    __table_args__ = (
        CheckConstraint("char_length(btrim(email)) > 0", name="email_not_blank"),
        CheckConstraint("char_length(btrim(full_name)) > 0", name="full_name_not_blank"),
    )

    id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        default=uuid4,
        server_default=text("gen_random_uuid()"),
    )
    email: Mapped[str] = mapped_column(
        String(320),
        unique=True,
        index=True,
        nullable=False,
    )
    full_name: Mapped[str] = mapped_column(String(120), nullable=False)
    password_hash: Mapped[str] = mapped_column(String(255), nullable=False)
    role: Mapped[UserRole] = mapped_column(
        Enum(
            UserRole,
            name="user_role",
            native_enum=False,
            create_constraint=True,
            length=20,
            values_callable=lambda enum_cls: [member.value for member in enum_cls],
        ),
        nullable=False,
        index=True,
    )
    is_active: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text("true"),
    )

    customer_orders: Mapped[list["Order"]] = relationship(
        "Order",
        foreign_keys="Order.customer_id",
        back_populates="customer",
    )
    restaurant_orders: Mapped[list["Order"]] = relationship(
        "Order",
        foreign_keys="Order.restaurant_id",
        back_populates="restaurant",
    )
    rider_profile: Mapped["RiderProfile | None"] = relationship(
        "RiderProfile",
        back_populates="user",
        uselist=False,
    )
    restaurant_profile: Mapped["RestaurantProfile | None"] = relationship(
        "RestaurantProfile",
        back_populates="user",
        uselist=False,
    )
