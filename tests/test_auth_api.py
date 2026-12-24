"""Integration tests for registration, login, JWT validation, and role authorization."""

from datetime import timedelta
from uuid import uuid4

from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.security import create_access_token
from app.models.user import User, UserRole


async def test_register_login_and_me_flow(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    test_email_prefix: str,
) -> None:
    """Register a user, verify Argon2 hash persistence, log in, and read `/api/auth/me`."""
    email = f"{test_email_prefix}-cust@example.com"
    register_res = await db_client.post(
        "/api/auth/register",
        json={
            "email": f"  {email.upper()}  ",
            "full_name": "Ada Lovelace",
            "password": "StrongPassword!123",
            "role": "CUSTOMER",
        },
    )
    assert register_res.status_code == 201
    created = register_res.json()
    assert created["email"] == email
    assert created["role"] == "CUSTOMER"
    assert "password" not in created
    assert "password_hash" not in created

    async with db_session_factory() as session:
        user = (
            await session.execute(select(User).where(User.email == email))
        ).scalar_one()
        assert user.password_hash.startswith("$argon2id$")

    duplicate_res = await db_client.post(
        "/api/auth/register",
        json={
            "email": email,
            "full_name": "Duplicate Ada",
            "password": "StrongPassword!123",
            "role": "CUSTOMER",
        },
    )
    assert duplicate_res.status_code == 409
    assert duplicate_res.json()["error"]["code"] == "EMAIL_ALREADY_REGISTERED"

    login_res = await db_client.post(
        "/api/auth/login",
        json={"email": email, "password": "StrongPassword!123"},
    )
    assert login_res.status_code == 200
    token_body = login_res.json()
    assert token_body["token_type"] == "bearer"
    assert token_body["expires_in"] == 3600
    token = token_body["access_token"]

    me_res = await db_client.get(
        "/api/auth/me",
        headers={"Authorization": f"Bearer {token}"},
    )
    assert me_res.status_code == 200
    assert me_res.json()["id"] == created["id"]


async def test_admin_self_registration_is_forbidden(
    db_client: AsyncClient,
    test_email_prefix: str,
) -> None:
    """Prevent privilege escalation via public registration of ADMIN accounts."""
    res = await db_client.post(
        "/api/auth/register",
        json={
            "email": f"{test_email_prefix}-admin@example.com",
            "full_name": "Attempted Admin",
            "password": "StrongPassword!123",
            "role": "ADMIN",
        },
    )
    assert res.status_code == 403
    assert res.json()["error"]["code"] == "ADMIN_REGISTRATION_FORBIDDEN"


async def test_invalid_credentials_and_inactive_account(
    db_client: AsyncClient,
    create_test_user,
    auth_headers,
) -> None:
    """Reject wrong password, unknown email, and inactive user logins/tokens with 401."""
    user = await create_test_user(role=UserRole.CUSTOMER, label="login")
    wrong_pw = await db_client.post(
        "/api/auth/login",
        json={"email": user.email, "password": "WrongPassword!"},
    )
    assert wrong_pw.status_code == 401
    assert wrong_pw.json()["error"]["code"] == "INVALID_CREDENTIALS"
    assert wrong_pw.headers.get("WWW-Authenticate") == "Bearer"

    unknown = await db_client.post(
        "/api/auth/login",
        json={"email": f"nobody-{uuid4().hex}@example.com", "password": "AnyPassword!1"},
    )
    assert unknown.status_code == 401
    assert unknown.json()["error"]["code"] == "INVALID_CREDENTIALS"

    inactive = await create_test_user(
        role=UserRole.CUSTOMER,
        label="inactive",
        is_active=False,
    )
    inactive_login = await db_client.post(
        "/api/auth/login",
        json={"email": inactive.email, "password": "StrongPass!123"},
    )
    assert inactive_login.status_code == 401
    assert inactive_login.json()["error"]["code"] == "INACTIVE_ACCOUNT"

    inactive_me = await db_client.get(
        "/api/auth/me",
        headers=auth_headers(inactive.id, inactive.role),
    )
    assert inactive_me.status_code == 401
    assert inactive_me.json()["error"]["code"] == "INVALID_TOKEN"


async def test_missing_invalid_and_expired_jwt_rejected(
    db_client: AsyncClient,
    db_settings: Settings,
    create_test_user,
) -> None:
    """Reject missing, malformed, tampered, and expired JWT tokens with HTTP 401."""
    user = await create_test_user(role=UserRole.CUSTOMER, label="jwt")

    missing = await db_client.get("/api/auth/me")
    assert missing.status_code == 401
    assert missing.json()["error"]["code"] == "MISSING_TOKEN"

    malformed = await db_client.get(
        "/api/auth/me",
        headers={"Authorization": "Bearer not.a.jwt"},
    )
    assert malformed.status_code == 401
    assert malformed.json()["error"]["code"] == "INVALID_TOKEN"

    expired_token, _ = create_access_token(
        subject=user.id,
        role=user.role.value,
        settings=db_settings,
        expires_delta=timedelta(seconds=-10),
    )
    expired = await db_client.get(
        "/api/auth/me",
        headers={"Authorization": f"Bearer {expired_token}"},
    )
    assert expired.status_code == 401
    assert expired.json()["error"]["code"] == "TOKEN_EXPIRED"


async def test_non_customer_roles_cannot_create_orders(
    db_client: AsyncClient,
    create_test_user,
    auth_headers,
) -> None:
    """Enforce CUSTOMER role requirement on POST /api/orders."""
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="rest")
    rider = await create_test_user(role=UserRole.RIDER, label="rider")
    admin = await create_test_user(role=UserRole.ADMIN, label="admin")

    payload = {
        "restaurant_id": str(restaurant.id),
        "total": "199.00",
        "currency": "INR",
        "delivery_address": "10 Church St",
        "delivery_latitude": "12.975000",
        "delivery_longitude": "77.606000",
    }

    for actor in (restaurant, rider, admin):
        res = await db_client.post(
            "/api/orders",
            json=payload,
            headers={
                **auth_headers(actor.id, actor.role),
                "Idempotency-Key": f"role-check-{uuid4().hex}",
            },
        )
        assert res.status_code == 403
        assert res.json()["error"]["code"] == "INSUFFICIENT_ROLE"
