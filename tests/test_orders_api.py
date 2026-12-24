"""Integration tests for idempotent order creation, state machine, RBAC, and concurrency."""

import asyncio
from uuid import UUID, uuid4

from httpx import AsyncClient
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models.order import Order, PaymentStatus
from app.models.user import UserRole


def _order_payload(restaurant_id: UUID, *, total: str = "349.50") -> dict[str, str]:
    return {
        "restaurant_id": str(restaurant_id),
        "total": total,
        "currency": "INR",
        "delivery_address": "221B Residency Road, Bengaluru",
        "delivery_latitude": "12.971599",
        "delivery_longitude": "77.594566",
    }


async def _mark_order_paid_for_test(
    session_factory: async_sessionmaker[AsyncSession],
    order_id: UUID,
) -> None:
    """Flip payment_status to PAID directly in DB (Phase 3 will add payment APIs)."""
    async with session_factory() as session:
        await session.execute(
            update(Order)
            .where(Order.id == order_id)
            .values(payment_status=PaymentStatus.PAID)
        )
        await session.commit()


async def test_create_order_derives_customer_from_auth_and_validates_idempotency(
    db_client: AsyncClient,
    create_test_user,
    auth_headers,
) -> None:
    """Create unpaid PLACED order ignoring spoofed customer_id and enforce idempotency."""
    customer = await create_test_user(role=UserRole.CUSTOMER, label="c1")
    other_customer = await create_test_user(role=UserRole.CUSTOMER, label="c2")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="r1")

    missing_key_res = await db_client.post(
        "/api/orders",
        json=_order_payload(restaurant.id),
        headers=auth_headers(customer.id, customer.role),
    )
    assert missing_key_res.status_code == 400
    assert missing_key_res.json()["error"]["code"] == "MISSING_IDEMPOTENCY_KEY"

    blank_key_res = await db_client.post(
        "/api/orders",
        json=_order_payload(restaurant.id),
        headers={
            **auth_headers(customer.id, customer.role),
            "Idempotency-Key": "   ",
        },
    )
    assert blank_key_res.status_code == 400
    assert blank_key_res.json()["error"]["code"] == "INVALID_IDEMPOTENCY_KEY"

    spoofed_payload = {
        **_order_payload(restaurant.id),
        "customer_id": str(other_customer.id),
    }
    idem_key = f"idem-{uuid4().hex}"
    create_res = await db_client.post(
        "/api/orders",
        json=spoofed_payload,
        headers={
            **auth_headers(customer.id, customer.role),
            "Idempotency-Key": idem_key,
        },
    )
    assert create_res.status_code == 201
    order = create_res.json()
    assert order["id"]
    assert order["status"] == "PLACED"
    assert order["total"] == "349.50"
    assert order["payment_status"] == "UNPAID"
    assert order["customer_id"] == str(customer.id)

    # Identical retry returns original order with HTTP 200.
    replay_res = await db_client.post(
        "/api/orders",
        json=_order_payload(restaurant.id),
        headers={
            **auth_headers(customer.id, customer.role),
            "Idempotency-Key": idem_key,
        },
    )
    assert replay_res.status_code == 200
    assert replay_res.headers.get("Idempotency-Replayed") == "true"
    assert replay_res.json()["id"] == order["id"]

    # Same key with different payload returns HTTP 409.
    conflict_res = await db_client.post(
        "/api/orders",
        json=_order_payload(restaurant.id, total="499.00"),
        headers={
            **auth_headers(customer.id, customer.role),
            "Idempotency-Key": idem_key,
        },
    )
    assert conflict_res.status_code == 409
    assert conflict_res.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"

    # Uniqueness is scoped per customer: another customer can reuse the same key.
    other_res = await db_client.post(
        "/api/orders",
        json=_order_payload(restaurant.id),
        headers={
            **auth_headers(other_customer.id, other_customer.role),
            "Idempotency-Key": idem_key,
        },
    )
    assert other_res.status_code == 201
    assert other_res.json()["id"] != order["id"]


async def test_unpaid_acceptance_rejected_and_full_lifecycle_succeeds(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
) -> None:
    """Reject unpaid ACCEPTED, then walk PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED."""
    customer = await create_test_user(role=UserRole.CUSTOMER, label="life-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="life-r")
    rider = await create_test_user(role=UserRole.RIDER, label="life-d")
    admin = await create_test_user(role=UserRole.ADMIN, label="life-a")

    create_res = await db_client.post(
        "/api/orders",
        json=_order_payload(restaurant.id),
        headers={
            **auth_headers(customer.id, customer.role),
            "Idempotency-Key": f"life-{uuid4().hex}",
        },
    )
    assert create_res.status_code == 201
    order_id = UUID(create_res.json()["id"])

    # Unpaid order cannot move to ACCEPTED.
    unpaid_accept = await db_client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "ACCEPTED"},
        headers=auth_headers(restaurant.id, restaurant.role),
    )
    assert unpaid_accept.status_code == 409
    assert unpaid_accept.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # Illegal skip PLACED -> READY is rejected.
    skip_res = await db_client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "READY"},
        headers=auth_headers(restaurant.id, restaurant.role),
    )
    assert skip_res.status_code == 409
    assert skip_res.json()["error"]["code"] == "INVALID_ORDER_TRANSITION"

    await _mark_order_paid_for_test(db_session_factory, order_id)

    for actor, target in (
        (restaurant, "ACCEPTED"),
        (restaurant, "READY"),
    ):
        res = await db_client.post(
            f"/api/orders/{order_id}/status",
            json={"status": target},
            headers=auth_headers(actor.id, actor.role),
        )
        assert res.status_code == 200
        assert res.json()["status"] == target

    # Unassigned riders must not read or transition READY orders.
    rider_read_ready = await db_client.get(
        f"/api/orders/{order_id}",
        headers=auth_headers(rider.id, rider.role),
    )
    assert rider_read_ready.status_code == 403
    assert rider_read_ready.json()["error"]["code"] == "ORDER_ACCESS_DENIED"

    rider_pickup = await db_client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "PICKED_UP"},
        headers=auth_headers(rider.id, rider.role),
    )
    assert rider_pickup.status_code == 403
    assert rider_pickup.json()["error"]["code"] == "ORDER_ACCESS_DENIED"

    # ADMIN advances PICKED_UP -> DELIVERED while rider assignment is not yet implemented.
    for target in ("PICKED_UP", "DELIVERED"):
        res = await db_client.post(
            f"/api/orders/{order_id}/status",
            json={"status": target},
            headers=auth_headers(admin.id, admin.role),
        )
        assert res.status_code == 200
        assert res.json()["status"] == target

    # Terminal DELIVERED rejects further transitions.
    after_delivered = await db_client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED"},
        headers=auth_headers(restaurant.id, restaurant.role),
    )
    assert after_delivered.status_code == 409
    assert after_delivered.json()["error"]["code"] == "INVALID_ORDER_TRANSITION"


async def test_cancellation_rules_and_unauthorized_order_access(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
) -> None:
    """Verify cancellation windows per role and block unauthorized order reads/updates."""
    customer = await create_test_user(role=UserRole.CUSTOMER, label="own-c")
    stranger_customer = await create_test_user(role=UserRole.CUSTOMER, label="str-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="own-r")
    stranger_restaurant = await create_test_user(role=UserRole.RESTAURANT, label="str-r")
    rider = await create_test_user(role=UserRole.RIDER, label="rd")
    admin = await create_test_user(role=UserRole.ADMIN, label="adm")

    # 1. Customer can cancel before acceptance.
    c1_res = await db_client.post(
        "/api/orders",
        json=_order_payload(restaurant.id),
        headers={
            **auth_headers(customer.id, customer.role),
            "Idempotency-Key": f"c1-{uuid4().hex}",
        },
    )
    order1_id = UUID(c1_res.json()["id"])

    for unauthorized in (stranger_customer, stranger_restaurant, rider):
        get_res = await db_client.get(
            f"/api/orders/{order1_id}",
            headers=auth_headers(unauthorized.id, unauthorized.role),
        )
        assert get_res.status_code == 403
        assert get_res.json()["error"]["code"] == "ORDER_ACCESS_DENIED"

    stranger_restaurant_accept = await db_client.post(
        f"/api/orders/{order1_id}/status",
        json={"status": "ACCEPTED"},
        headers=auth_headers(stranger_restaurant.id, stranger_restaurant.role),
    )
    assert stranger_restaurant_accept.status_code == 403
    assert stranger_restaurant_accept.json()["error"]["code"] == "ORDER_ACCESS_DENIED"

    stranger_restaurant_cancel = await db_client.post(
        f"/api/orders/{order1_id}/status",
        json={"status": "CANCELLED"},
        headers=auth_headers(stranger_restaurant.id, stranger_restaurant.role),
    )
    assert stranger_restaurant_cancel.status_code == 403
    assert stranger_restaurant_cancel.json()["error"]["code"] == "ORDER_ACCESS_DENIED"

    stranger_cancel = await db_client.post(
        f"/api/orders/{order1_id}/status",
        json={"status": "CANCELLED"},
        headers=auth_headers(stranger_customer.id, stranger_customer.role),
    )
    assert stranger_cancel.status_code == 403

    rider_cancel = await db_client.post(
        f"/api/orders/{order1_id}/status",
        json={"status": "CANCELLED"},
        headers=auth_headers(rider.id, rider.role),
    )
    assert rider_cancel.status_code == 403

    customer_cancel = await db_client.post(
        f"/api/orders/{order1_id}/status",
        json={"status": "CANCELLED", "reason": "Ordered by mistake"},
        headers=auth_headers(customer.id, customer.role),
    )
    assert customer_cancel.status_code == 200
    assert customer_cancel.json()["status"] == "CANCELLED"
    assert customer_cancel.json()["cancellation_reason"] == "Ordered by mistake"

    # 2. After acceptance, customer cannot cancel; restaurant can cancel before pickup.
    c2_res = await db_client.post(
        "/api/orders",
        json=_order_payload(restaurant.id),
        headers={
            **auth_headers(customer.id, customer.role),
            "Idempotency-Key": f"c2-{uuid4().hex}",
        },
    )
    order2_id = UUID(c2_res.json()["id"])
    await _mark_order_paid_for_test(db_session_factory, order2_id)
    assert (
        await db_client.post(
            f"/api/orders/{order2_id}/status",
            json={"status": "ACCEPTED"},
            headers=auth_headers(restaurant.id, restaurant.role),
        )
    ).status_code == 200

    cust_after_accept = await db_client.post(
        f"/api/orders/{order2_id}/status",
        json={"status": "CANCELLED"},
        headers=auth_headers(customer.id, customer.role),
    )
    assert cust_after_accept.status_code == 409
    assert cust_after_accept.json()["error"]["code"] == "CANCELLATION_NOT_ALLOWED"

    rest_cancel = await db_client.post(
        f"/api/orders/{order2_id}/status",
        json={"status": "CANCELLED", "reason": "Out of stock"},
        headers=auth_headers(restaurant.id, restaurant.role),
    )
    assert rest_cancel.status_code == 200
    assert rest_cancel.json()["status"] == "CANCELLED"

    # 3. After pickup, restaurant cannot cancel; admin can cancel.
    c3_res = await db_client.post(
        "/api/orders",
        json=_order_payload(restaurant.id),
        headers={
            **auth_headers(customer.id, customer.role),
            "Idempotency-Key": f"c3-{uuid4().hex}",
        },
    )
    order3_id = UUID(c3_res.json()["id"])
    await _mark_order_paid_for_test(db_session_factory, order3_id)
    assert (
        await db_client.post(
            f"/api/orders/{order3_id}/status",
            json={"status": "ACCEPTED"},
            headers=auth_headers(restaurant.id, restaurant.role),
        )
    ).status_code == 200
    assert (
        await db_client.post(
            f"/api/orders/{order3_id}/status",
            json={"status": "READY"},
            headers=auth_headers(restaurant.id, restaurant.role),
        )
    ).status_code == 200
    assert (
        await db_client.get(
            f"/api/orders/{order3_id}",
            headers=auth_headers(rider.id, rider.role),
        )
    ).status_code == 403
    assert (
        await db_client.post(
            f"/api/orders/{order3_id}/status",
            json={"status": "PICKED_UP"},
            headers=auth_headers(rider.id, rider.role),
        )
    ).status_code == 403
    assert (
        await db_client.post(
            f"/api/orders/{order3_id}/status",
            json={"status": "PICKED_UP"},
            headers=auth_headers(admin.id, admin.role),
        )
    ).status_code == 200
    assert (
        await db_client.get(
            f"/api/orders/{order3_id}",
            headers=auth_headers(rider.id, rider.role),
        )
    ).status_code == 403
    assert (
        await db_client.post(
            f"/api/orders/{order3_id}/status",
            json={"status": "DELIVERED"},
            headers=auth_headers(rider.id, rider.role),
        )
    ).status_code == 403

    rest_after_pickup = await db_client.post(
        f"/api/orders/{order3_id}/status",
        json={"status": "CANCELLED"},
        headers=auth_headers(restaurant.id, restaurant.role),
    )
    assert rest_after_pickup.status_code == 409
    assert rest_after_pickup.json()["error"]["code"] == "CANCELLATION_NOT_ALLOWED"

    admin_cancel = await db_client.post(
        f"/api/orders/{order3_id}/status",
        json={"status": "CANCELLED", "reason": "Rider incident"},
        headers=auth_headers(admin.id, admin.role),
    )
    assert admin_cancel.status_code == 200
    assert admin_cancel.json()["status"] == "CANCELLED"
    assert admin_cancel.json()["cancelled_by_id"] == str(admin.id)


async def test_concurrent_duplicate_order_creation_is_atomic(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
) -> None:
    """Simultaneous identical requests produce exactly one row and identical order IDs."""
    customer = await create_test_user(role=UserRole.CUSTOMER, label="conc-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="conc-r")
    idem_key = f"concurrent-{uuid4().hex}"
    headers = {
        **auth_headers(customer.id, customer.role),
        "Idempotency-Key": idem_key,
    }
    payload = _order_payload(restaurant.id)

    responses = await asyncio.gather(
        *(db_client.post("/api/orders", json=payload, headers=headers) for _ in range(5))
    )

    status_codes = [res.status_code for res in responses]
    order_ids = {res.json()["id"] for res in responses}

    assert status_codes.count(201) == 1
    assert status_codes.count(200) == 4
    assert len(order_ids) == 1

    async with db_session_factory() as session:
        count = (
            await session.execute(
                select(func.count(Order.id)).where(
                    Order.customer_id == customer.id,
                    Order.idempotency_key == idem_key,
                )
            )
        ).scalar_one()
        assert count == 1


async def test_concurrent_conflicting_idempotency_key_returns_one_409(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
) -> None:
    """Simultaneous conflicting payloads with same key yield one 201 and one 409."""
    customer = await create_test_user(role=UserRole.CUSTOMER, label="concconf-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="concconf-r")
    idem_key = f"concurrent-conflict-{uuid4().hex}"
    headers = {
        **auth_headers(customer.id, customer.role),
        "Idempotency-Key": idem_key,
    }

    responses = await asyncio.gather(
        db_client.post(
            "/api/orders",
            json=_order_payload(restaurant.id, total="100.00"),
            headers=headers,
        ),
        db_client.post(
            "/api/orders",
            json=_order_payload(restaurant.id, total="200.00"),
            headers=headers,
        ),
    )

    assert sorted(res.status_code for res in responses) == [201, 409]
    conflict_response = next(res for res in responses if res.status_code == 409)
    assert conflict_response.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"

    async with db_session_factory() as session:
        count = (
            await session.execute(
                select(func.count(Order.id)).where(
                    Order.customer_id == customer.id,
                    Order.idempotency_key == idem_key,
                )
            )
        ).scalar_one()
        assert count == 1
