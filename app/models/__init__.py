"""SQLAlchemy ORM models package.

All domain models are imported here so Alembic autogenerate discovers them
through `Base.metadata`.
"""

from app.models.base import Base, TimestampMixin
from app.models.dispatch import (
    DispatchJob,
    DispatchJobStatus,
    OfferStatus,
    RiderOffer,
)
from app.models.order import Order, OrderStatus, PaymentStatus
from app.models.payment_webhook_event import PaymentWebhookEvent, WebhookEventOutcome
from app.models.restaurant_profile import RestaurantProfile
from app.models.rider_profile import RiderProfile
from app.models.route import (
    DeliveryRoute,
    RouteOriginMode,
    RouteStatus,
    RouteStop,
    StopStatus,
    StopType,
)
from app.models.user import User, UserRole

__all__ = [
    "Base",
    "DeliveryRoute",
    "DispatchJob",
    "DispatchJobStatus",
    "OfferStatus",
    "Order",
    "OrderStatus",
    "PaymentStatus",
    "PaymentWebhookEvent",
    "RestaurantProfile",
    "RiderOffer",
    "RiderProfile",
    "RouteOriginMode",
    "RouteStatus",
    "RouteStop",
    "StopStatus",
    "StopType",
    "TimestampMixin",
    "User",
    "UserRole",
    "WebhookEventOutcome",
]
