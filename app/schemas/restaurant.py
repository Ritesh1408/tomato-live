"""Pydantic v2 request and response schemas for restaurant pickup location."""

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, Field, field_validator


class UpdateRestaurantLocationRequest(BaseModel):
    """Payload accepted by `PUT /api/restaurants/{id}/location`.

    Restaurant identity is always derived from the path ID and enforced against
    the authenticated caller (owning RESTAURANT user or ADMIN).
    """

    lat: Decimal = Field(ge=-90, le=90, max_digits=9, decimal_places=6)
    lng: Decimal = Field(ge=-180, le=180, max_digits=9, decimal_places=6)
    address: str | None = Field(default=None, max_length=500)

    @field_validator("lat", "lng", mode="before")
    @classmethod
    def _reject_booleans(cls, value: object) -> object:
        """Reject boolean values that Python otherwise treats as numeric."""
        if isinstance(value, bool):
            raise ValueError("Coordinate fields must be numeric, not boolean.")
        return value

    @field_validator("address")
    @classmethod
    def _validate_address(cls, value: str | None) -> str | None:
        """Trim optional pickup address and reject blank whitespace-only values."""
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("address must not be blank.")
        return cleaned


class RestaurantLocationResponse(BaseModel):
    """Confirmation returned after persisting a restaurant pickup location."""

    restaurant_id: UUID
    lat: Decimal
    lng: Decimal
    address: str | None = None
    updated_at: datetime
