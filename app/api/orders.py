"""Thin HTTP routes for order creation, retrieval, and lifecycle status updates."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, Response, status

from app.api.deps import get_current_user, get_order_service, require_roles
from app.api.errors import default_error_responses
from app.models.user import User, UserRole
from app.schemas.order import CreateOrderRequest, OrderResponse, UpdateOrderStatusRequest
from app.services.order_service import OrderService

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
        **default_error_responses(400, 401, 403, 404, 409, 422),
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
    current_user: Annotated[User, Depends(require_roles(UserRole.CUSTOMER))],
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


@router.post(
    "/{id}/status",
    response_model=OrderResponse,
    responses=default_error_responses(401, 403, 404, 409, 422),
    summary="Update order status",
    description=(
        "Transitions an order according to the lifecycle state machine, role authorization "
        "rules, cancellation windows, and payment gate (unpaid orders cannot be accepted)."
    ),
)
async def update_order_status(
    id: UUID,
    payload: UpdateOrderStatusRequest,
    current_user: Annotated[User, Depends(get_current_user)],
    order_service: Annotated[OrderService, Depends(get_order_service)],
) -> OrderResponse:
    """Delegate order lifecycle transitions to OrderService."""
    order = await order_service.update_order_status(
        order_id=id,
        payload=payload,
        actor=current_user,
    )
    return OrderResponse.model_validate(order)
