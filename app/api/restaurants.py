"""Thin HTTP route for configuring restaurant pickup coordinates."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends

from app.api.deps import get_restaurant_service, require_roles
from app.api.errors import default_error_responses
from app.models.user import User, UserRole
from app.schemas.restaurant import (
    RestaurantLocationResponse,
    UpdateRestaurantLocationRequest,
)
from app.services.restaurant_service import RestaurantService

router = APIRouter(prefix="/api/restaurants", tags=["Restaurants"])


@router.put(
    "/{id}/location",
    response_model=RestaurantLocationResponse,
    responses=default_error_responses(401, 403, 404, 422),
    summary="Set or update restaurant pickup location",
    description=(
        "Creates or updates the pickup coordinates used as the dispatch search origin "
        "for the specified restaurant. Only the owning RESTAURANT user or an ADMIN "
        "may update pickup coordinates. Enforces WGS-84 bounds (`lat` in `[-90, 90]`, "
        "`lng` in `[-180, 180]`) with up to 6 decimal places."
    ),
)
async def update_restaurant_location(
    id: UUID,
    payload: UpdateRestaurantLocationRequest,
    current_user: Annotated[User, Depends(require_roles(UserRole.RESTAURANT, UserRole.ADMIN))],
    restaurant_service: Annotated[RestaurantService, Depends(get_restaurant_service)],
) -> RestaurantLocationResponse:
    """Delegate authorized restaurant pickup coordinate update to RestaurantService."""
    return await restaurant_service.update_pickup_location(
        restaurant_id=id,
        payload=payload,
        actor=current_user,
    )
