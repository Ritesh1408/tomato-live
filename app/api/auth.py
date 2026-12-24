"""Thin HTTP routes for user registration, login, and profile inspection."""

from typing import Annotated

from fastapi import APIRouter, Depends, status

from app.api.deps import get_auth_service, get_current_user
from app.api.errors import default_error_responses
from app.models.user import User
from app.schemas.auth import LoginRequest, RegisterRequest, TokenResponse, UserResponse
from app.services.auth_service import AuthService

router = APIRouter(prefix="/api/auth", tags=["Authentication"])


@router.post(
    "/register",
    response_model=UserResponse,
    status_code=status.HTTP_201_CREATED,
    responses=default_error_responses(403, 409, 422),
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
    responses=default_error_responses(401, 422),
    summary="Authenticate and issue JWT access token",
    description="Verifies email/password credentials and returns a signed HS256 bearer token.",
)
async def login_user(
    payload: LoginRequest,
    auth_service: Annotated[AuthService, Depends(get_auth_service)],
) -> TokenResponse:
    """Delegate credential login to AuthService."""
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
