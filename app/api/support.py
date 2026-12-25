"""Thin HTTP route for AI-powered customer support chat."""

from typing import Annotated

from fastapi import APIRouter, Depends

from app.api.deps import get_support_service, require_roles_with_rate_limit
from app.api.errors import default_error_responses
from app.models.user import User, UserRole
from app.schemas.support import SupportChatRequest, SupportChatResponse
from app.services.support_service import SupportService

router = APIRouter(prefix="/api/support", tags=["Support"])


@router.post(
    "/ask",
    response_model=SupportChatResponse,
    responses=default_error_responses(400, 401, 403, 404, 422, 429, 503),
    summary="Ask the read-only AI customer support assistant",
    description=(
        "Official Round 2 endpoint. Answers order, payment, live tracking, ETA, restaurant, "
        "and delivery-delay questions using strictly allowlisted, ownership-checked read-only "
        "backend tools. Customer identity is always derived from the verified JWT token. "
        "RIDER and RESTAURANT roles are denied (`403`). Cannot mutate orders, payments, "
        "or assignments; unsupported actions are escalated to human support."
    ),
)
async def support_ask(
    payload: SupportChatRequest,
    current_user: Annotated[
        User,
        Depends(require_roles_with_rate_limit("support", UserRole.CUSTOMER, UserRole.ADMIN)),
    ],
    support_service: Annotated[SupportService, Depends(get_support_service)],
) -> SupportChatResponse:
    """Delegate authenticated customer support question to SupportService."""
    return await support_service.chat(
        payload=payload,
        actor=current_user,
    )


@router.post(
    "/chat",
    response_model=SupportChatResponse,
    responses=default_error_responses(400, 401, 403, 404, 422, 429, 503),
    summary="Ask the read-only AI customer support assistant (legacy alias)",
    description=(
        "Backwards-compatible alias for `POST /api/support/ask`. "
        "Delegates identically to `SupportService.chat`."
    ),
)
async def support_chat(
    payload: SupportChatRequest,
    current_user: Annotated[
        User,
        Depends(require_roles_with_rate_limit("support", UserRole.CUSTOMER, UserRole.ADMIN)),
    ],
    support_service: Annotated[SupportService, Depends(get_support_service)],
) -> SupportChatResponse:
    """Delegate authenticated customer support chat turn to SupportService."""
    return await support_service.chat(
        payload=payload,
        actor=current_user,
    )
