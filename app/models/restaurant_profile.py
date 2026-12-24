"""SQLAlchemy 2.x RestaurantProfile ORM model linked one-to-one with User."""

from decimal import Decimal
from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import CheckConstraint, ForeignKey, Numeric, String
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base, TimestampMixin

if TYPE_CHECKING:
    from app.models.user import User


class RestaurantProfile(TimestampMixin, Base):
    """Durable restaurant pickup metadata linked one-to-one with `users`.

    Pickup coordinates are nullable so existing or newly registered restaurant
    accounts without configured locations are represented honestly instead of
    receiving fabricated coordinates. Dispatch refuses to search around delivery
    coordinates when pickup coordinates are missing.
    """

    __tablename__ = "restaurant_profiles"
    __table_args__ = (
        CheckConstraint(
            "pickup_latitude IS NULL OR (pickup_latitude >= -90 AND pickup_latitude <= 90)",
            name="pickup_latitude_range",
        ),
        CheckConstraint(
            "pickup_longitude IS NULL OR (pickup_longitude >= -180 AND pickup_longitude <= 180)",
            name="pickup_longitude_range",
        ),
        CheckConstraint(
            "(pickup_latitude IS NULL) = (pickup_longitude IS NULL)",
            name="pickup_coordinates_pair",
        ),
        CheckConstraint(
            "pickup_address IS NULL OR char_length(btrim(pickup_address)) > 0",
            name="pickup_address_not_blank",
        ),
    )

    user_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="CASCADE"),
        primary_key=True,
    )
    pickup_latitude: Mapped[Decimal | None] = mapped_column(
        Numeric(9, 6),
        nullable=True,
    )
    pickup_longitude: Mapped[Decimal | None] = mapped_column(
        Numeric(9, 6),
        nullable=True,
    )
    pickup_address: Mapped[str | None] = mapped_column(
        String(500),
        nullable=True,
    )

    user: Mapped["User"] = relationship(
        "User",
        back_populates="restaurant_profile",
    )
