"""Thin HTTP routes for order creation, retrieval, and lifecycle status updates."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Request, Response, status
from fastapi.responses import StreamingResponse

from app.api.deps import (
    StreamAuthContext,
    get_current_user,
    get_order_service,
    get_tracking_service,
    rate_limit_user,
    require_roles_with_rate_limit,
    require_stream_auth_roles_with_rate_limit,
)
from app.api.errors import default_error_responses
from app.models.user import User, UserRole
from app.schemas.order import CreateOrderRequest, OrderResponse, UpdateOrderStatusRequest
from app.schemas.tracking import TrackingEventPayload
from app.services.order_service import OrderService
from app.services.tracking_service import OrderTrackingService

router = APIRouter(prefix="/api/orders", tags=["Orders"])


@router.post(
    "",
    response_model=OrderResponse,
    status_code=status.HTTP_201_CREATED,
    responses={
        status.HTTP_200_OK: {
            "model": OrderResponse,
            "description": "Idempotent replay of an identical previous order creation request.",
        },
        **default_error_responses(400, 401, 403, 404, 409, 422, 429),
    },
    summary="Create an unpaid order idempotently",
    description=(
        "Creates a new unpaid order in PLACED state for the authenticated CUSTOMER. "
        "Requires an Idempotency-Key header unique per customer."
    ),
)
async def create_order(
    payload: CreateOrderRequest,
    response: Response,
    current_user: Annotated[
        User,
        Depends(require_roles_with_rate_limit("orders_create", UserRole.CUSTOMER)),
    ],
    order_service: Annotated[OrderService, Depends(get_order_service)],
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> OrderResponse:
    """Delegate idempotent order creation to OrderService."""
    order, replayed = await order_service.create_order(
        payload=payload,
        customer=current_user,
        raw_idempotency_key=idempotency_key,
    )
    if replayed:
        response.status_code = status.HTTP_200_OK
        response.headers["Idempotency-Replayed"] = "true"
    return OrderResponse.model_validate(order)


@router.get(
    "/{id}",
    response_model=OrderResponse,
    responses=default_error_responses(401, 403, 404, 422),
    summary="Get order details",
    description="Returns an order if the authenticated caller is authorized to view it.",
)
async def get_order(
    id: UUID,
    current_user: Annotated[User, Depends(get_current_user)],
    order_service: Annotated[OrderService, Depends(get_order_service)],
) -> OrderResponse:
    """Delegate authorized order lookup to OrderService."""
    order = await order_service.get_order(order_id=id, actor=current_user)
    return OrderResponse.model_validate(order)


@router.get(
    "/{id}/track",
    response_class=StreamingResponse,
    responses={
        status.HTTP_200_OK: {
            "content": {
                "text/event-stream": {
                    "schema": {"type": "string"},
                }
            },
            "description": (
                "Server-Sent Events live tracking stream. Emits `snapshot`, "
                "`order.status_updated`, `rider.assigned`, `rider.location_updated`, "
                "`rider.location_stale`, `order.completed`, `order.cancelled`, and "
                "`heartbeat` events. Supports `Last-Event-ID` reconnection via Redis "
                "Stream IDs. ETA is straight-line Haversine distance divided by "
                "configurable speed (not road-route accuracy). Payload schema: "
                "`TrackingEventPayload`. Closes cleanly when the order terminates or "
                "the Bearer JWT expires."
            ),
        },
        **default_error_responses(401, 403, 404, 422, 429, 503),
    },
    openapi_extra={
        "x-tracking-payload-schema": TrackingEventPayload.model_json_schema(),
    },
    summary="Stream live order tracking updates (SSE)",
    description=(
        "Streams real-time tracking snapshots, status changes, rider assignment, "
        "fresh rider GPS coordinates, stale-location invalidations, straight-line "
        "ETA estimates, and heartbeats as Server-Sent Events (`text/event-stream`). "
        "Only the owning CUSTOMER or an ADMIN may subscribe; missing or non-owned "
        "customer orders return 404."
    ),
)
async def track_order(
    id: UUID,
    request: Request,
    stream_auth: Annotated[
        StreamAuthContext,
        Depends(
            require_stream_auth_roles_with_rate_limit(
                "order_track",
                UserRole.CUSTOMER,
                UserRole.ADMIN,
            )
        ),
    ],
    tracking_service: Annotated[OrderTrackingService, Depends(get_tracking_service)],
    last_event_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
) -> StreamingResponse:
    """Authorize and pre-subscribe with short-lived DB access, then stream SSE updates."""
    queue = await tracking_service.authorize_and_subscribe(
        order_id=id,
        actor=stream_auth.user,
    )
    stream_headers = {
        "Cache-Control": "no-cache",
        "Connection": "keep-alive",
        "X-Accel-Buffering": "no",
    }
    stream_headers.update(getattr(request.state, "rate_limit_headers", {}))
    return StreamingResponse(
        tracking_service.stream_order_events(
            order_id=id,
            request=request,
            last_event_id=last_event_id,
            token_expires_at=stream_auth.expires_at,
            pre_subscribed_queue=queue,
        ),
        media_type="text/event-stream",
        headers=stream_headers,
    )


@router.post(
    "/{id}/status",
    response_model=OrderResponse,
    responses=default_error_responses(401, 403, 404, 409, 422, 429),
    summary="Update order status",
    description=(
        "Transitions an order according to the lifecycle state machine, role authorization "
        "rules, cancellation windows, and payment gate (unpaid orders cannot be accepted)."
    ),
)
async def update_order_status(
    id: UUID,
    payload: UpdateOrderStatusRequest,
    current_user: Annotated[User, Depends(rate_limit_user("orders_status"))],
    order_service: Annotated[OrderService, Depends(get_order_service)],
) -> OrderResponse:
    """Delegate order lifecycle transitions to OrderService."""
    order = await order_service.update_order_status(
        order_id=id,
        payload=payload,
        actor=current_user,
    )
    return OrderResponse.model_validate(order)
