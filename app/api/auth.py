"""Thin HTTP routes for user registration, login, and profile inspection."""

from typing import Annotated

from fastapi import APIRouter, Depends, Response, status

from app.api.deps import (
    get_app_settings,
    get_auth_service,
    get_current_user,
    get_rate_limiter,
    rate_limit_ip,
    resolve_rate_limit_policy,
)
from app.api.errors import default_error_responses
from app.core.config import Settings
from app.core.rate_limiter import RedisRateLimiter
from app.models.user import User
from app.schemas.auth import LoginRequest, RegisterRequest, TokenResponse, UserResponse
from app.services.auth_service import AuthService

router = APIRouter(prefix="/api/auth", tags=["Authentication"])


@router.post(
    "/register",
    response_model=UserResponse,
    status_code=status.HTTP_201_CREATED,
    dependencies=[Depends(rate_limit_ip("auth_register"))],
    responses=default_error_responses(403, 409, 422, 429),
    summary="Register a new user account",
    description="Creates a CUSTOMER, RESTAURANT, or RIDER account with an Argon2id password hash.",
)
async def register_user(
    payload: RegisterRequest,
    auth_service: Annotated[AuthService, Depends(get_auth_service)],
) -> UserResponse:
    """Delegate user registration to AuthService."""
    user = await auth_service.register(payload)
    return UserResponse.model_validate(user)


@router.post(
    "/login",
    response_model=TokenResponse,
    dependencies=[Depends(rate_limit_ip("auth_login_ip"))],
    responses=default_error_responses(401, 422, 429),
    summary="Authenticate and issue JWT access token",
    description="Verifies email/password credentials and returns a signed HS256 bearer token.",
)
async def login_user(
    payload: LoginRequest,
    response: Response,
    auth_service: Annotated[AuthService, Depends(get_auth_service)],
    settings: Annotated[Settings, Depends(get_app_settings)],
    limiter: Annotated[RedisRateLimiter, Depends(get_rate_limiter)],
) -> TokenResponse:
    """Delegate credential login to AuthService."""
    email_result = await limiter.enforce(
        policy=resolve_rate_limit_policy(settings, "auth_login_email"),
        subject=f"email:{payload.email}",
    )
    email_headers = email_result.headers()
    if email_headers:
        response.headers.update(email_headers)
    return await auth_service.login(payload)


@router.get(
    "/me",
    response_model=UserResponse,
    responses=default_error_responses(401),
    summary="Get authenticated user profile",
    description="Returns the profile for the caller identified by the Bearer JWT token.",
)
async def get_me(
    current_user: Annotated[User, Depends(get_current_user)],
) -> UserResponse:
    """Return the authenticated caller's public profile."""
    return UserResponse.model_validate(current_user)
