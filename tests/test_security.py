"""Unit tests for Argon2 hashing, JWT validation, JWT settings, and order state machine."""

from datetime import timedelta
from decimal import Decimal
import secrets
from uuid import uuid4

import jwt
from pydantic import SecretStr, ValidationError
import pytest

from app.api.errors import BadRequestError, ConflictError, ForbiddenError
from app.core.config import Settings
from app.core.logging import configure_logging
from app.core.security import (
    TokenValidationError,
    create_access_token,
    decode_access_token,
    hash_password,
    hash_password_async,
    verify_password,
    verify_password_async,
    warm_password_hasher,
)
from app.main import _sanitize_log_value
from app.models.order import Order, OrderStatus, PaymentStatus
from app.models.user import User, UserRole
from app.schemas.order import CreateOrderRequest
from app.services.order_service import compute_order_fingerprint, normalize_idempotency_key
from app.services.order_state_machine import validate_order_transition


def _make_user(role: UserRole) -> User:
    return User(
        id=uuid4(),
        email=f"{uuid4().hex}@example.com",
        full_name=f"User {role.value}",
        password_hash="unused",
        role=role,
        is_active=True,
    )


def _make_order(
    *,
    customer: User,
    restaurant: User,
    status: OrderStatus = OrderStatus.PLACED,
    payment_status: PaymentStatus = PaymentStatus.UNPAID,
) -> Order:
    return Order(
        id=uuid4(),
        customer_id=customer.id,
        restaurant_id=restaurant.id,
        status=status,
        total=Decimal("250.00"),
        currency="INR",
        payment_status=payment_status,
        delivery_address="42 MG Road, Bengaluru",
        delivery_latitude=Decimal("12.971599"),
        delivery_longitude=Decimal("77.594566"),
        idempotency_key=uuid4().hex,
        request_fingerprint="a" * 64,
    )


def test_argon2_hash_and_verify_roundtrip() -> None:
    """Hash with Argon2id and reject incorrect or malformed hashes."""
    hashed = hash_password("CorrectHorseBatteryStaple!")
    assert hashed.startswith("$argon2id$")
    assert verify_password("CorrectHorseBatteryStaple!", hashed) is True
    assert verify_password("WrongPassword!", hashed) is False
    assert verify_password("anything", "not-a-valid-hash") is False


async def test_argon2_async_helpers() -> None:
    """Verify async Argon2 wrappers work off the event loop."""
    hashed = await hash_password_async("AsyncSecret!99")
    assert await verify_password_async("AsyncSecret!99", hashed) is True
    assert await verify_password_async("Nope!99", hashed) is False


def test_jwt_create_decode_and_failure_modes(test_settings: Settings) -> None:
    """Validate JWT round-trip, expiry, signature mismatch, issuer mismatch, and bad sub."""
    user_id = uuid4()
    token, expires_in = create_access_token(
        subject=user_id,
        role=UserRole.CUSTOMER.value,
        settings=test_settings,
    )
    assert expires_in == 3600

    decoded = decode_access_token(token, test_settings)
    assert decoded.subject == user_id
    assert decoded.role == "CUSTOMER"

    expired_token, _ = create_access_token(
        subject=user_id,
        role=UserRole.CUSTOMER.value,
        settings=test_settings,
        expires_delta=timedelta(seconds=-5),
    )
    with pytest.raises(TokenValidationError) as expired_exc:
        decode_access_token(expired_token, test_settings)
    assert expired_exc.value.code == "TOKEN_EXPIRED"

    other_settings = test_settings.model_copy(
        update={"jwt_secret_key": SecretStr(secrets.token_urlsafe(48))}
    )
    with pytest.raises(TokenValidationError) as sig_exc:
        decode_access_token(token, other_settings)
    assert sig_exc.value.code == "INVALID_TOKEN"

    wrong_issuer = test_settings.model_copy(update={"jwt_issuer": "other-issuer"})
    with pytest.raises(TokenValidationError):
        decode_access_token(token, wrong_issuer)

    bad_sub_token = jwt.encode(
        {
            "sub": "not-a-uuid",
            "role": "CUSTOMER",
            "iss": test_settings.jwt_issuer,
            "jti": "abc",
            "iat": 1_700_000_000,
            "exp": 2_000_000_000,
        },
        test_settings.require_jwt_secret_key(),
        algorithm=test_settings.jwt_algorithm,
    )
    with pytest.raises(TokenValidationError):
        decode_access_token(bad_sub_token, test_settings)


def test_jwt_settings_validation_does_not_leak_secret() -> None:
    """Reject short JWT secrets without echoing them and require JWT_SECRET_KEY in prod."""
    short_secret = "too-short-secret-value"
    with pytest.raises(ValidationError) as exc_info:
        Settings(_env_file=None, jwt_secret_key=short_secret)
    assert short_secret not in str(exc_info.value)

    with pytest.raises(ValidationError) as prod_exc:
        Settings(
            _env_file=None,
            app_env="production",
            database_url="postgresql+asyncpg://u:p@localhost:5432/db",
            redis_url="redis://localhost:6379/0",
        )
    assert "JWT_SECRET_KEY" in str(prod_exc.value)


def test_idempotency_key_and_fingerprint_normalization() -> None:
    """Normalize valid idempotency keys and canonicalize decimal precision in fingerprints."""
    assert normalize_idempotency_key("  key-123  ") == "key-123"
    with pytest.raises(BadRequestError):
        normalize_idempotency_key(None)
    with pytest.raises(BadRequestError):
        normalize_idempotency_key("   ")
    with pytest.raises(BadRequestError):
        normalize_idempotency_key("x" * 129)
    with pytest.raises(BadRequestError):
        normalize_idempotency_key("bad key with space")

    rid = uuid4()
    p1 = CreateOrderRequest(
        restaurant_id=rid,
        total=Decimal("100"),
        currency="inr",
        delivery_address=" 1 Main St ",
        delivery_latitude=Decimal("12.9716"),
        delivery_longitude=Decimal("77.5946"),
    )
    p2 = CreateOrderRequest(
        restaurant_id=rid,
        total=Decimal("100.00"),
        currency="INR",
        delivery_address="1 Main St",
        delivery_latitude=Decimal("12.971600"),
        delivery_longitude=Decimal("77.594600"),
    )
    assert compute_order_fingerprint(p1) == compute_order_fingerprint(p2)


def test_order_state_machine_enforces_payment_and_role_rules() -> None:
    """Verify payment gate, legal flow, cancellation windows, and illegal transitions."""
    customer = _make_user(UserRole.CUSTOMER)
    restaurant = _make_user(UserRole.RESTAURANT)
    rider = _make_user(UserRole.RIDER)
    admin = _make_user(UserRole.ADMIN)

    unpaid = _make_order(customer=customer, restaurant=restaurant, payment_status=PaymentStatus.UNPAID)
    with pytest.raises(ConflictError) as unpaid_exc:
        validate_order_transition(order=unpaid, target_status=OrderStatus.ACCEPTED, actor=restaurant)
    assert unpaid_exc.value.code == "PAYMENT_REQUIRED"

    paid = _make_order(customer=customer, restaurant=restaurant, payment_status=PaymentStatus.PAID)
    validate_order_transition(order=paid, target_status=OrderStatus.ACCEPTED, actor=restaurant)

    paid.status = OrderStatus.ACCEPTED
    with pytest.raises(ConflictError) as cust_cancel_exc:
        validate_order_transition(order=paid, target_status=OrderStatus.CANCELLED, actor=customer)
    assert cust_cancel_exc.value.code == "CANCELLATION_NOT_ALLOWED"

    validate_order_transition(order=paid, target_status=OrderStatus.READY, actor=restaurant)
    paid.status = OrderStatus.READY
    with pytest.raises(ForbiddenError) as rider_pickup_exc:
        validate_order_transition(order=paid, target_status=OrderStatus.PICKED_UP, actor=rider)
    assert rider_pickup_exc.value.code == "ORDER_ACCESS_DENIED"
    validate_order_transition(order=paid, target_status=OrderStatus.PICKED_UP, actor=admin)
    validate_order_transition(order=paid, target_status=OrderStatus.CANCELLED, actor=restaurant)

    paid.status = OrderStatus.PICKED_UP
    with pytest.raises(ConflictError) as rest_cancel_exc:
        validate_order_transition(order=paid, target_status=OrderStatus.CANCELLED, actor=restaurant)
    assert rest_cancel_exc.value.code == "CANCELLATION_NOT_ALLOWED"
    validate_order_transition(order=paid, target_status=OrderStatus.CANCELLED, actor=admin)
    with pytest.raises(ForbiddenError) as rider_deliver_exc:
        validate_order_transition(order=paid, target_status=OrderStatus.DELIVERED, actor=rider)
    assert rider_deliver_exc.value.code == "ORDER_ACCESS_DENIED"
    validate_order_transition(order=paid, target_status=OrderStatus.DELIVERED, actor=admin)

    paid.status = OrderStatus.DELIVERED
    with pytest.raises(ConflictError):
        validate_order_transition(order=paid, target_status=OrderStatus.CANCELLED, actor=admin)

    with pytest.raises(ForbiddenError):
        validate_order_transition(order=unpaid, target_status=OrderStatus.CANCELLED, actor=rider)


def test_security_hardening_regressions(test_settings: Settings) -> None:
    """Verify sqlalchemy.engine log clamp, alg=none/oversize JWT, blank issuer, and CRLF scrub."""
    import logging

    configure_logging(log_level="DEBUG", log_format="text")
    assert logging.getLogger("sqlalchemy.engine").level == logging.WARNING

    with pytest.raises(ValidationError):
        Settings(_env_file=None, jwt_issuer="   ")

    with pytest.raises(TokenValidationError):
        decode_access_token("a" * 4097, test_settings)

    none_alg_token = jwt.encode(
        {
            "sub": str(uuid4()),
            "role": "ADMIN",
            "iss": test_settings.jwt_issuer,
            "jti": "fake",
            "iat": 1_700_000_000,
            "exp": 2_000_000_000,
        },
        key=None,
        algorithm="none",
    )
    with pytest.raises(TokenValidationError):
        decode_access_token(none_alg_token, test_settings)

    assert _sanitize_log_value("/api/orders\r\nINJECTED") == "/api/orders??INJECTED"
    warm_password_hasher()
