"""Authentication service handling registration, login, and JWT user resolution."""

from datetime import datetime
import logging

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.errors import ConflictError, ForbiddenError, UnauthorizedError
from app.core.config import Settings
from app.core.security import (
    TokenValidationError,
    create_access_token,
    decode_access_token,
    hash_password_async,
    verify_dummy_password_async,
    verify_password_async,
)
from app.models.restaurant_profile import RestaurantProfile
from app.models.rider_profile import RiderProfile
from app.models.user import User, UserRole
from app.repositories.restaurant_repository import RestaurantRepository
from app.repositories.rider_repository import RiderRepository
from app.repositories.user_repository import UserRepository
from app.schemas.auth import LoginRequest, RegisterRequest, TokenResponse, UserResponse

logger = logging.getLogger(__name__)


def _is_unique_email_violation(exc: IntegrityError) -> bool:
    """Return True if an IntegrityError was raised by the unique users.email index."""
    orig = exc.orig
    cause = getattr(orig, "__cause__", None)
    sqlstate = getattr(orig, "sqlstate", None) or getattr(cause, "sqlstate", None)
    constraint = getattr(orig, "constraint_name", None) or getattr(cause, "constraint_name", None)
    if sqlstate == "23505":
        return constraint is None or constraint in {"ix_users_email", "uq_users_email"}
    return False


class AuthService:
    """Coordinates user registration, Argon2 authentication, and JWT verification."""

    def __init__(
        self,
        *,
        session: AsyncSession,
        users: UserRepository,
        riders: RiderRepository | None = None,
        restaurants: RestaurantRepository | None = None,
        settings: Settings,
    ) -> None:
        self._session = session
        self._users = users
        self._riders = riders
        self._restaurants = restaurants
        self._settings = settings

    async def register(self, payload: RegisterRequest) -> User:
        """Register a new non-admin user account with an Argon2id password hash."""
        if payload.role == UserRole.ADMIN:
            logger.warning("Blocked self-registration attempt for ADMIN role.")
            raise ForbiddenError(
                message="ADMIN accounts cannot be self-registered.",
                code="ADMIN_REGISTRATION_FORBIDDEN",
            )

        existing = await self._users.get_by_email(str(payload.email))
        if existing is not None:
            raise ConflictError(
                message="An account with this email already exists.",
                code="EMAIL_ALREADY_REGISTERED",
            )

        password_hash = await hash_password_async(payload.password)
        user = User(
            email=str(payload.email),
            full_name=payload.full_name,
            password_hash=password_hash,
            role=payload.role,
            is_active=True,
        )

        try:
            created = await self._users.create(user)
            if created.role == UserRole.RIDER:
                profile = RiderProfile(
                    user_id=created.id,
                    is_available=True,
                    capacity=self._settings.default_rider_capacity,
                )
                if self._riders is not None:
                    await self._riders.create_profile(profile)
                else:
                    self._session.add(profile)
                    await self._session.flush()
            elif created.role == UserRole.RESTAURANT:
                restaurant_profile = RestaurantProfile(user_id=created.id)
                if self._restaurants is not None:
                    await self._restaurants.create_profile(restaurant_profile)
                else:
                    self._session.add(restaurant_profile)
                    await self._session.flush()
            await self._session.commit()
        except IntegrityError as exc:
            await self._session.rollback()
            if _is_unique_email_violation(exc):
                raise ConflictError(
                    message="An account with this email already exists.",
                    code="EMAIL_ALREADY_REGISTERED",
                ) from exc
            raise

        logger.info("user_registered user_id=%s role=%s", created.id, created.role.value)
        return created

    async def login(self, payload: LoginRequest) -> TokenResponse:
        """Authenticate user credentials and issue a signed JWT access token."""
        user = await self._users.get_by_email(str(payload.email))
        if user is None:
            await verify_dummy_password_async(payload.password)
            logger.info("login_failed reason=unknown_email")
            raise UnauthorizedError(
                message="Invalid email or password.",
                code="INVALID_CREDENTIALS",
            )

        password_ok = await verify_password_async(payload.password, user.password_hash)
        if not password_ok:
            logger.info("login_failed reason=invalid_password user_id=%s", user.id)
            raise UnauthorizedError(
                message="Invalid email or password.",
                code="INVALID_CREDENTIALS",
            )

        if not user.is_active:
            logger.warning("login_failed reason=inactive_user user_id=%s", user.id)
            raise UnauthorizedError(
                message="Account is inactive.",
                code="INACTIVE_ACCOUNT",
            )

        token, expires_in = create_access_token(
            subject=user.id,
            role=user.role.value,
            settings=self._settings,
        )
        logger.info("login_succeeded user_id=%s role=%s", user.id, user.role.value)
        return TokenResponse(
            access_token=token,
            token_type="bearer",
            expires_in=expires_in,
            user=UserResponse.model_validate(user),
        )

    async def authenticate_token_with_expiry(self, token: str) -> tuple[User, datetime]:
        """Validate a bearer JWT and return `(active_user, token_expires_at)`."""
        try:
            payload = decode_access_token(token, self._settings)
        except TokenValidationError as exc:
            raise UnauthorizedError(message=exc.message, code=exc.code) from exc

        try:
            token_role = UserRole(payload.role)
        except ValueError as exc:
            raise UnauthorizedError(
                message="Invalid token role claim.",
                code="INVALID_TOKEN",
            ) from exc

        user = await self._users.get_by_id(payload.subject)
        if user is None or not user.is_active:
            raise UnauthorizedError(
                message="Authentication credentials are no longer valid.",
                code="INVALID_TOKEN",
            )

        if user.role != token_role:
            raise UnauthorizedError(
                message="Token role is no longer valid; please log in again.",
                code="INVALID_TOKEN",
            )

        return user, payload.expires_at

    async def authenticate_token(self, token: str) -> User:
        """Validate a bearer JWT and load the corresponding active user account."""
        user, _expires_at = await self.authenticate_token_with_expiry(token)
        return user
