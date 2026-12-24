"""Argon2id password hashing and HS256 JWT token utilities."""

import asyncio
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from uuid import UUID, uuid4

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError
import jwt
from jwt.exceptions import ExpiredSignatureError, InvalidTokenError

from app.core.config import Settings

_PASSWORD_HASHER = PasswordHasher()


_MAX_TOKEN_LENGTH = 4096


@lru_cache(maxsize=1)
def _get_dummy_password_hash() -> str:
    """Lazily compute a dummy Argon2 hash to equalize missing-user login latency."""
    return _PASSWORD_HASHER.hash("tomato-live-timing-equalizer-placeholder")


def warm_password_hasher() -> None:
    """Precompute the dummy Argon2 hash during app startup to avoid first-request spikes."""
    _get_dummy_password_hash()


class TokenValidationError(Exception):
    """Raised when a JWT access token is invalid, malformed, or expired."""

    def __init__(self, message: str, *, code: str = "INVALID_TOKEN") -> None:
        super().__init__(message)
        self.message = message
        self.code = code


@dataclass(frozen=True, slots=True)
class TokenPayload:
    """Validated claims extracted from a signed JWT access token."""

    subject: UUID
    role: str
    token_id: str
    issued_at: datetime
    expires_at: datetime


def hash_password(plain_password: str) -> str:
    """Hash a plaintext password using Argon2id."""
    return _PASSWORD_HASHER.hash(plain_password)


def verify_password(plain_password: str, password_hash: str) -> bool:
    """Verify a plaintext password against an Argon2 hash."""
    try:
        return _PASSWORD_HASHER.verify(password_hash, plain_password)
    except (VerifyMismatchError, VerificationError, InvalidHashError):
        return False


def verify_dummy_password(plain_password: str) -> None:
    """Perform a dummy Argon2 verification to keep missing-user login timing similar."""
    verify_password(plain_password, _get_dummy_password_hash())


async def hash_password_async(plain_password: str) -> str:
    """Run Argon2id hashing off the event loop."""
    return await asyncio.to_thread(hash_password, plain_password)


async def verify_password_async(plain_password: str, password_hash: str) -> bool:
    """Run Argon2id verification off the event loop."""
    return await asyncio.to_thread(verify_password, plain_password, password_hash)


async def verify_dummy_password_async(plain_password: str) -> None:
    """Run dummy Argon2id verification off the event loop."""
    await asyncio.to_thread(verify_dummy_password, plain_password)


def create_access_token(
    *,
    subject: UUID,
    role: str,
    settings: Settings,
    expires_delta: timedelta | None = None,
) -> tuple[str, int]:
    """Create a signed HS256 JWT access token and return `(token, expires_in_seconds)`."""
    secret_key = settings.require_jwt_secret_key()
    now = datetime.now(tz=timezone.utc)
    lifetime = (
        expires_delta
        if expires_delta is not None
        else timedelta(minutes=settings.jwt_access_token_expire_minutes)
    )
    expires_at = now + lifetime
    claims = {
        "sub": str(subject),
        "role": role,
        "iss": settings.jwt_issuer,
        "jti": uuid4().hex,
        "iat": int(now.timestamp()),
        "nbf": int(now.timestamp()),
        "exp": int(expires_at.timestamp()),
    }
    token = jwt.encode(claims, secret_key, algorithm=settings.jwt_algorithm)
    return token, max(0, int(lifetime.total_seconds()))


def decode_access_token(token: str, settings: Settings) -> TokenPayload:
    """Validate signature, issuer, expiration, and required claims of a JWT token."""
    if not token or len(token) > _MAX_TOKEN_LENGTH:
        raise TokenValidationError("Invalid access token.", code="INVALID_TOKEN")

    secret_key = settings.require_jwt_secret_key()
    try:
        decoded = jwt.decode(
            token,
            secret_key,
            algorithms=[settings.jwt_algorithm],
            issuer=settings.jwt_issuer,
            leeway=0,
            options={"require": ["sub", "role", "iss", "iat", "exp", "jti"]},
        )
    except ExpiredSignatureError as exc:
        raise TokenValidationError("Access token has expired.", code="TOKEN_EXPIRED") from exc
    except InvalidTokenError as exc:
        raise TokenValidationError("Invalid access token.", code="INVALID_TOKEN") from exc

    raw_sub = decoded.get("sub")
    raw_role = decoded.get("role")
    raw_jti = decoded.get("jti")
    if not isinstance(raw_sub, str) or not isinstance(raw_role, str) or not isinstance(raw_jti, str):
        raise TokenValidationError("Invalid token claims.", code="INVALID_TOKEN")

    try:
        subject = UUID(raw_sub)
    except ValueError as exc:
        raise TokenValidationError("Invalid token subject.", code="INVALID_TOKEN") from exc

    return TokenPayload(
        subject=subject,
        role=raw_role,
        token_id=raw_jti,
        issued_at=datetime.fromtimestamp(int(decoded["iat"]), tz=timezone.utc),
        expires_at=datetime.fromtimestamp(int(decoded["exp"]), tz=timezone.utc),
    )
