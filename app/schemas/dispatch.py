"""Pydantic v2 response schemas for rider offers and offer acceptance."""

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from app.models.dispatch import OfferStatus
from app.models.order import OrderStatus


class RiderOfferResponse(BaseModel):
    """Public rider offer view excluding customer PII."""

    model_config = ConfigDict(from_attributes=True)

    offer_id: UUID
    order_id: UUID
    rider_id: UUID
    status: OfferStatus
    distance_km: Decimal
    created_at: datetime
    expires_at: datetime
    responded_at: datetime | None = None

    @classmethod
    def from_model(cls, offer: object) -> "RiderOfferResponse":
        """Build response schema from a `RiderOffer` ORM instance."""
        return cls(
            offer_id=offer.id,  # type: ignore[attr-defined]
            order_id=offer.order_id,  # type: ignore[attr-defined]
            rider_id=offer.rider_id,  # type: ignore[attr-defined]
            status=offer.status,  # type: ignore[attr-defined]
            distance_km=offer.distance_km,  # type: ignore[attr-defined]
            created_at=offer.created_at,  # type: ignore[attr-defined]
            expires_at=offer.expires_at,  # type: ignore[attr-defined]
            responded_at=offer.responded_at,  # type: ignore[attr-defined]
        )


class RiderOfferSummary(BaseModel):
    """Exact evaluator-facing offer item containing only `offer_id` and `order_id`."""

    offer_id: UUID
    order_id: UUID


class RiderOfferListResponse(BaseModel):
    """Exact wrapper response object required by `GET /api/riders/{id}/offers`."""

    offers: list[RiderOfferSummary]


class AcceptOfferResponse(BaseModel):
    """Confirmation returned after atomically accepting a rider offer."""

    offer_id: UUID
    order_id: UUID
    rider_id: UUID
    offer_status: OfferStatus
    order_status: OrderStatus
    assigned_rider_id: UUID
    assigned_at: datetime
