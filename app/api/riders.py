"""Thin HTTP route for authenticated rider location updates."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends

from app.api.deps import get_rider_service, require_roles
from app.api.errors import default_error_responses
from app.models.user import User, UserRole
from app.schemas.rider import RiderLocationResponse, UpdateRiderLocationRequest
from app.services.rider_service import RiderService

router = APIRouter(prefix="/api/riders", tags=["Riders"])


@router.post(
    "/{id}/location",
    response_model=RiderLocationResponse,
    responses=default_error_responses(401, 403, 404, 422, 503),
    summary="Update rider live location",
    description=(
        "Updates an authenticated RIDER's own GPS coordinates (or any rider by ADMIN) "
        "in the Redis GEO index and refreshes the server-generated UTC last-seen timestamp. "
        "Accepts full WGS-84 bounds (`lat` in `[-90, 90]`, `lng` in `[-180, 180]`); polar "
        "latitudes beyond Redis Web Mercator bounds (`+-85.05112878`) are clamped only in "
        "the GEO index while exact coordinates remain stored in the metadata hash. "
        "Effective online status requires `is_available=true` and a location update no older "
        "than 60 seconds."
    ),
)
async def update_rider_location(
    id: UUID,
    payload: UpdateRiderLocationRequest,
    current_user: Annotated[User, Depends(require_roles(UserRole.RIDER, UserRole.ADMIN))],
    rider_service: Annotated[RiderService, Depends(get_rider_service)],
) -> RiderLocationResponse:
    """Delegate authorized rider location update to RiderService."""
    return await rider_service.update_location(
        rider_id=id,
        payload=payload,
        actor=current_user,
    )
