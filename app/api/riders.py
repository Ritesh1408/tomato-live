"""Thin HTTP route for authenticated rider location updates."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query

from app.api.deps import (
    get_dispatch_service,
    get_rider_service,
    require_rider_self_or_admin_with_rate_limit,
)
from app.api.errors import default_error_responses
from app.models.user import User, UserRole
from app.schemas.dispatch import (
    AcceptOfferResponse,
    RiderOfferListResponse,
    RiderOfferSummary,
)
from app.schemas.rider import RiderLocationResponse, UpdateRiderLocationRequest
from app.services.dispatch_service import DispatchService
from app.services.rider_service import RiderService

router = APIRouter(prefix="/api/riders", tags=["Riders"])


@router.post(
    "/{id}/location",
    response_model=RiderLocationResponse,
    responses=default_error_responses(401, 403, 404, 422, 429, 503),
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
    current_user: Annotated[
        User,
        Depends(
            require_rider_self_or_admin_with_rate_limit(
                "rider_location",
                allow_admin=True,
                denied_message="You cannot update another rider's location.",
            )
        ),
    ],
    rider_service: Annotated[RiderService, Depends(get_rider_service)],
) -> RiderLocationResponse:
    """Delegate authorized rider location update to RiderService."""
    return await rider_service.update_location(
        rider_id=id,
        payload=payload,
        actor=current_user,
    )


@router.get(
    "/{id}/offers",
    response_model=RiderOfferListResponse,
    responses=default_error_responses(401, 403, 422, 429),
    summary="List rider delivery offers",
    description=(
        "Returns delivery offers wrapped in `{\"offers\": [{\"offer_id\": ..., \"order_id\": ...}]}` "
        "for the authenticated RIDER (own offers only) or ADMIN. Full offer metadata remains "
        "available internally in PostgreSQL and `DispatchService.list_rider_offers`. "
        "Does not expose customer PII or internal fields."
    ),
)
async def list_rider_offers(
    id: UUID,
    current_user: Annotated[
        User,
        Depends(
            require_rider_self_or_admin_with_rate_limit(
                "rider_offers_list",
                allow_admin=True,
                denied_message="You cannot view another rider's offers.",
            )
        ),
    ],
    dispatch_service: Annotated[DispatchService, Depends(get_dispatch_service)],
    limit: Annotated[int, Query(ge=1, le=200)] = 100,
    offset: Annotated[int, Query(ge=0)] = 0,
) -> RiderOfferListResponse:
    """Delegate authorized bounded rider offer listing and project to exact contract shape."""
    offers = await dispatch_service.list_rider_offers(
        rider_id=id,
        actor=current_user,
        limit=limit,
        offset=offset,
    )
    return RiderOfferListResponse(
        offers=[
            RiderOfferSummary(offer_id=offer.offer_id, order_id=offer.order_id)
            for offer in offers
        ]
    )


@router.post(
    "/{id}/offers/{offerId}/accept",
    response_model=AcceptOfferResponse,
    responses=default_error_responses(401, 403, 404, 409, 422, 429),
    summary="Accept a pending rider offer",
    description=(
        "Atomically accepts an active, unexpired PENDING offer for the authenticated RIDER. "
        "Validates order eligibility, rider availability, and capacity under PostgreSQL row locks. "
        "Assigns `assigned_rider_id` on the order while keeping `order.status == READY` until pickup."
    ),
)
async def accept_rider_offer(
    id: UUID,
    offerId: UUID,
    current_user: Annotated[
        User,
        Depends(
            require_rider_self_or_admin_with_rate_limit(
                "rider_offer_accept",
                allow_admin=False,
                denied_message="You cannot accept another rider's offer.",
            )
        ),
    ],
    dispatch_service: Annotated[DispatchService, Depends(get_dispatch_service)],
) -> AcceptOfferResponse:
    """Delegate atomic, race-safe offer acceptance to DispatchService."""
    return await dispatch_service.accept_offer(
        rider_id=id,
        offer_id=offerId,
        actor=current_user,
    )
