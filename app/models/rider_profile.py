"""SQLAlchemy 2.x RiderProfile ORM model linked one-to-one with User."""

from typing import TYPE_CHECKING
from uuid import UUID

from sqlalchemy import Boolean, CheckConstraint, ForeignKey, Integer, text
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base, TimestampMixin

if TYPE_CHECKING:
    from app.models.user import User


class RiderProfile(TimestampMixin, Base):
    """Durable rider operational metadata (one-to-one with `users`).

    High-frequency GPS coordinates are intentionally NOT stored here; they live
    in Redis GEO and metadata keys. `is_available` represents the rider's
    availability preference, distinct from effective online status computed
    using Redis last-seen freshness.
    """

    __tablename__ = "rider_profiles"
    __table_args__ = (
        CheckConstraint("capacity >= 1 AND capacity <= 20", name="capacity_range"),
    )

    user_id: Mapped[UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey("users.id", ondelete="CASCADE"),
        primary_key=True,
    )
    is_available: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text("true"),
        index=True,
    )
    capacity: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=2,
        server_default=text("2"),
    )

    user: Mapped["User"] = relationship(
        "User",
        back_populates="rider_profile",
    )
