"""Integration tests for HMAC-verified, atomic, idempotent payment webhooks."""

import asyncio
import json
import logging
import time
from uuid import UUID, uuid4

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
import pytest
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import Settings
from app.core.webhook_signature import compute_webhook_signature
from app.main import create_app
from app.models.order import Order, OrderStatus, PaymentStatus
from app.models.payment_webhook_event import PaymentWebhookEvent, WebhookEventOutcome
from app.models.user import UserRole


def _signed_request(
    raw_body: bytes,
    secret: str,
    *,
    timestamp: int | None = None,
) -> dict[str, str]:
    ts = int(time.time()) if timestamp is None else timestamp
    sig = compute_webhook_signature(timestamp=ts, raw_body=raw_body, secret=secret)
    return {
        "Content-Type": "application/json",
        "X-Signature": f"t={ts},v1={sig}",
    }


def _webhook_bytes(
    *,
    event_id: str,
    event_type: str = "payment.succeeded",
    order_id: UUID | str | None = None,
    amount: float | int | str | None = None,
    pretty: bool = False,
) -> bytes:
    data: dict[str, object] = {}
    if order_id is not None:
        data["order_id"] = str(order_id)
    if amount is not None:
        data["amount"] = amount
    payload = {"id": event_id, "type": event_type, "data": data}
    if pretty:
        return json.dumps(payload, indent=2).encode("utf-8")
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


async def _create_order(
    client: AsyncClient,
    *,
    customer_headers: dict[str, str],
    restaurant_id: UUID,
    total: str = "499.00",
) -> UUID:
    res = await client.post(
        "/api/orders",
        json={
            "restaurant_id": str(restaurant_id),
            "total": total,
            "currency": "INR",
            "delivery_address": "100 Indiranagar 100ft Rd, Bengaluru",
            "delivery_latitude": "12.978369",
            "delivery_longitude": "77.640836",
        },
        headers={
            **customer_headers,
            "Idempotency-Key": f"pay-test-{uuid4().hex}",
        },
    )
    assert res.status_code == 201
    return UUID(res.json()["id"])


async def test_valid_payment_marks_paid_leaves_placed_and_unlocks_state_machine(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    webhook_secret: str,
    test_event_prefix: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify valid signed webhook pays order without auto-accepting, enabling lifecycle."""
    customer = await create_test_user(role=UserRole.CUSTOMER, label="pw-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="pw-r")
    admin = await create_test_user(role=UserRole.ADMIN, label="pw-a")
    order_id = await _create_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_id=restaurant.id,
        total="499.00",
    )

    # Unpaid order cannot be accepted.
    unpaid_res = await db_client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "ACCEPTED"},
        headers=auth_headers(restaurant.id, restaurant.role),
    )
    assert unpaid_res.status_code == 409
    assert unpaid_res.json()["error"]["code"] == "PAYMENT_REQUIRED"

    event_id = f"{test_event_prefix}-ok"
    body = _webhook_bytes(event_id=event_id, order_id=order_id, amount=499.00)
    headers = _signed_request(body, webhook_secret)
    sig_hex = headers["X-Signature"].split("v1=")[1]

    with caplog.at_level(logging.DEBUG):
        # No JWT Authorization header is supplied.
        res = await db_client.post("/api/payments/webhook", content=body, headers=headers)

    assert res.status_code == 200
    assert res.json() == {
        "event_id": event_id,
        "event_type": "payment.succeeded",
        "status": "processed",
        "duplicate": False,
        "order_id": str(order_id),
        "payment_status": "PAID",
        "order_status": "PLACED",
        "message": "Payment processed successfully.",
    }
    assert webhook_secret not in caplog.text
    assert sig_hex not in caplog.text
    assert body.decode("utf-8") not in caplog.text

    # Order stays PLACED after payment; restaurant acceptance is a separate step.
    get_res = await db_client.get(
        f"/api/orders/{order_id}",
        headers=auth_headers(customer.id, customer.role),
    )
    assert get_res.status_code == 200
    assert get_res.json()["status"] == "PLACED"
    assert get_res.json()["payment_status"] == "PAID"

    # Now order proceeds through the full existing state machine.
    for actor, target in (
        (restaurant, "ACCEPTED"),
        (restaurant, "READY"),
        (admin, "PICKED_UP"),
        (admin, "DELIVERED"),
    ):
        step_res = await db_client.post(
            f"/api/orders/{order_id}/status",
            json={"status": target},
            headers=auth_headers(actor.id, actor.role),
        )
        assert step_res.status_code == 200
        assert step_res.json()["status"] == target

    async with db_session_factory() as session:
        event_row = (
            await session.execute(
                select(PaymentWebhookEvent).where(
                    PaymentWebhookEvent.provider_event_id == event_id
                )
            )
        ).scalar_one()
        assert event_row.outcome == WebhookEventOutcome.PROCESSED
        assert event_row.order_id == order_id


async def test_signature_failures_and_raw_body_mismatch_never_mutate_order(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    webhook_secret: str,
    test_event_prefix: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Reject missing/invalid/expired/future/reformatted signatures without DB side effects."""
    customer = await create_test_user(role=UserRole.CUSTOMER, label="sig-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="sig-r")
    order_id = await _create_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_id=restaurant.id,
    )

    event_id = f"{test_event_prefix}-sig"
    compact_body = _webhook_bytes(event_id=event_id, order_id=order_id, amount=499.00)
    pretty_body = _webhook_bytes(
        event_id=event_id,
        order_id=order_id,
        amount=499.00,
        pretty=True,
    )
    now = int(time.time())
    compact_sig = _signed_request(compact_body, webhook_secret, timestamp=now)

    cases = [
        ("missing", compact_body, {"Content-Type": "application/json"}, "MISSING_SIGNATURE"),
        ("malformed", compact_body, {"Content-Type": "application/json", "X-Signature": "bad"}, "MALFORMED_SIGNATURE"),
        ("invalid", compact_body, _signed_request(compact_body, "wrong-secret"), "INVALID_SIGNATURE"),
        ("expired", compact_body, _signed_request(compact_body, webhook_secret, timestamp=now - 301), "SIGNATURE_EXPIRED"),
        # Margin >301s prevents wall-clock rollover into tolerance during preceding requests;
        # exact +-300/+-301 boundaries are tested deterministically in test_webhook_signature.py.
        ("future", compact_body, _signed_request(compact_body, webhook_secret, timestamp=now + 305), "SIGNATURE_TIMESTAMP_OUT_OF_RANGE"),
        ("reformatted", pretty_body, compact_sig, "INVALID_SIGNATURE"),
    ]

    with caplog.at_level(logging.DEBUG):
        for _label, body, headers, expected_code in cases:
            res = await db_client.post("/api/payments/webhook", content=body, headers=headers)
            assert res.status_code == 401
            assert res.json()["error"]["code"] == expected_code
            assert res.headers.get("WWW-Authenticate") == "Signature"

    assert webhook_secret not in caplog.text
    assert compact_sig["X-Signature"].split("v1=")[1] not in caplog.text

    async with db_session_factory() as session:
        order = (await session.execute(select(Order).where(Order.id == order_id))).scalar_one()
        assert order.payment_status == PaymentStatus.UNPAID
        assert order.status == OrderStatus.PLACED
        evt_count = (
            await session.execute(
                select(func.count(PaymentWebhookEvent.id)).where(
                    PaymentWebhookEvent.provider_event_id == event_id
                )
            )
        ).scalar_one()
        assert evt_count == 0


async def test_amount_mismatch_unknown_order_and_failed_processing_leave_no_event(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Roll back event record on amount mismatch, unknown order, or bad JSON/precision."""
    customer = await create_test_user(role=UserRole.CUSTOMER, label="fail-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="fail-r")
    order_id = await _create_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_id=restaurant.id,
        total="499.00",
    )

    mismatch_event = f"{test_event_prefix}-mismatch"
    mismatch_body = _webhook_bytes(event_id=mismatch_event, order_id=order_id, amount=498.99)
    mismatch_res = await db_client.post(
        "/api/payments/webhook",
        content=mismatch_body,
        headers=_signed_request(mismatch_body, webhook_secret),
    )
    assert mismatch_res.status_code == 409
    assert mismatch_res.json()["error"]["code"] == "PAYMENT_AMOUNT_MISMATCH"

    unknown_event = f"{test_event_prefix}-unknown"
    unknown_body = _webhook_bytes(event_id=unknown_event, order_id=uuid4(), amount=499.00)
    unknown_res = await db_client.post(
        "/api/payments/webhook",
        content=unknown_body,
        headers=_signed_request(unknown_body, webhook_secret),
    )
    assert unknown_res.status_code == 404
    assert unknown_res.json()["error"]["code"] == "ORDER_NOT_FOUND"

    # Extra decimal precision (499.001) and non-finite NaN must be rejected safely.
    bad_precision_body = (
        f'{{"id":"{test_event_prefix}-prec","type":"payment.succeeded",'
        f'"data":{{"order_id":"{order_id}","amount":499.001}}}}'
    ).encode("utf-8")
    prec_res = await db_client.post(
        "/api/payments/webhook",
        content=bad_precision_body,
        headers=_signed_request(bad_precision_body, webhook_secret),
    )
    assert prec_res.status_code == 422

    nan_body = (
        f'{{"id":"{test_event_prefix}-nan","type":"payment.succeeded",'
        f'"data":{{"order_id":"{order_id}","amount":NaN}}}}'
    ).encode("utf-8")
    nan_res = await db_client.post(
        "/api/payments/webhook",
        content=nan_body,
        headers=_signed_request(nan_body, webhook_secret),
    )
    assert nan_res.status_code == 400

    # Boolean amount must be rejected.
    bool_body = (
        f'{{"id":"{test_event_prefix}-bool","type":"payment.succeeded",'
        f'"data":{{"order_id":"{order_id}","amount":true}}}}'
    ).encode("utf-8")
    bool_res = await db_client.post(
        "/api/payments/webhook",
        content=bool_body,
        headers=_signed_request(bool_body, webhook_secret),
    )
    assert bool_res.status_code == 422

    # Confirm no event row was persisted for any failed processing attempt.
    async with db_session_factory() as session:
        count = (
            await session.execute(
                select(func.count(PaymentWebhookEvent.id)).where(
                    PaymentWebhookEvent.provider_event_id.like(f"{test_event_prefix}%")
                )
            )
        ).scalar_one()
        assert count == 0
        order = (await session.execute(select(Order).where(Order.id == order_id))).scalar_one()
        assert order.payment_status == PaymentStatus.UNPAID

    # Reusing the previously failed event ID with corrected amount now succeeds cleanly.
    retry_body = _webhook_bytes(event_id=mismatch_event, order_id=order_id, amount=499.00)
    retry_res = await db_client.post(
        "/api/payments/webhook",
        content=retry_body,
        headers=_signed_request(retry_body, webhook_secret),
    )
    assert retry_res.status_code == 200
    assert retry_res.json()["status"] == "processed"


async def test_duplicate_and_concurrent_webhooks_are_idempotent(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Handle repeated, conflicting, and concurrent duplicate/distinct events safely."""
    customer = await create_test_user(role=UserRole.CUSTOMER, label="dup-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="dup-r")
    order_id = await _create_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_id=restaurant.id,
        total="325.50",
    )

    event_id = f"{test_event_prefix}-conc"
    body = _webhook_bytes(event_id=event_id, order_id=order_id, amount=325.50)

    # 5 concurrent identical deliveries.
    responses = await asyncio.gather(
        *(
            db_client.post(
                "/api/payments/webhook",
                content=body,
                headers=_signed_request(body, webhook_secret),
            )
            for _ in range(5)
        )
    )
    assert all(res.status_code == 200 for res in responses)
    statuses = [res.json()["status"] for res in responses]
    assert statuses.count("processed") == 1
    assert statuses.count("duplicate") == 4

    # Sequential replay returns duplicate without error.
    replay_res = await db_client.post(
        "/api/payments/webhook",
        content=body,
        headers=_signed_request(body, webhook_secret),
    )
    assert replay_res.status_code == 200
    assert replay_res.json()["duplicate"] is True
    assert replay_res.json()["status"] == "duplicate"

    # Reusing the same event ID with a different payload returns 409.
    tampered_body = _webhook_bytes(event_id=event_id, order_id=order_id, amount=999.00)
    conflict_res = await db_client.post(
        "/api/payments/webhook",
        content=tampered_body,
        headers=_signed_request(tampered_body, webhook_secret),
    )
    assert conflict_res.status_code == 409
    assert conflict_res.json()["error"]["code"] == "WEBHOOK_EVENT_CONFLICT"

    # Different event ID for the same already-paid order is ignored safely.
    second_event_id = f"{test_event_prefix}-second"
    second_body = _webhook_bytes(event_id=second_event_id, order_id=order_id, amount=325.50)
    second_res = await db_client.post(
        "/api/payments/webhook",
        content=second_body,
        headers=_signed_request(second_body, webhook_secret),
    )
    assert second_res.status_code == 200
    assert second_res.json()["status"] == "ignored"
    assert second_res.json()["payment_status"] == "PAID"
    assert second_res.json()["order_status"] == "PLACED"

    # Concurrent distinct event IDs on a fresh unpaid order.
    order2_id = await _create_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_id=restaurant.id,
        total="150.00",
    )
    distinct_bodies = [
        _webhook_bytes(event_id=f"{test_event_prefix}-d{i}", order_id=order2_id, amount=150.00)
        for i in range(3)
    ]
    distinct_responses = await asyncio.gather(
        *(
            db_client.post(
                "/api/payments/webhook",
                content=b,
                headers=_signed_request(b, webhook_secret),
            )
            for b in distinct_bodies
        )
    )
    assert all(res.status_code == 200 for res in distinct_responses)
    distinct_statuses = [res.json()["status"] for res in distinct_responses]
    assert distinct_statuses.count("processed") == 1
    assert distinct_statuses.count("ignored") == 2

    async with db_session_factory() as session:
        same_evt_count = (
            await session.execute(
                select(func.count(PaymentWebhookEvent.id)).where(
                    PaymentWebhookEvent.provider_event_id == event_id
                )
            )
        ).scalar_one()
        assert same_evt_count == 1

        second_row = (
            await session.execute(
                select(PaymentWebhookEvent).where(
                    PaymentWebhookEvent.provider_event_id == second_event_id
                )
            )
        ).scalar_one()
        assert second_row.outcome == WebhookEventOutcome.IGNORED_ALREADY_PAID

        for oid in (order_id, order2_id):
            o = (await session.execute(select(Order).where(Order.id == oid))).scalar_one()
            assert o.payment_status == PaymentStatus.PAID
            assert o.status == OrderStatus.PLACED


async def test_unsupported_event_cancelled_and_refunded_guards(
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Ignore unsupported events safely and protect CANCELLED/REFUNDED orders."""
    customer = await create_test_user(role=UserRole.CUSTOMER, label="edge-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="edge-r")
    order_id = await _create_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_id=restaurant.id,
        total="200.00",
    )

    unsupported_id = f"{test_event_prefix}-unsupported"
    unsupported_body = _webhook_bytes(
        event_id=unsupported_id,
        event_type="payment.pending",
        order_id=order_id,
        amount=200.00,
    )
    unsup_res = await db_client.post(
        "/api/payments/webhook",
        content=unsupported_body,
        headers=_signed_request(unsupported_body, webhook_secret),
    )
    assert unsup_res.status_code == 200
    assert unsup_res.json()["status"] == "ignored"

    unsup_dup = await db_client.post(
        "/api/payments/webhook",
        content=unsupported_body,
        headers=_signed_request(unsupported_body, webhook_secret),
    )
    assert unsup_dup.status_code == 200
    assert unsup_dup.json()["status"] == "duplicate"

    # Order stays UNPAID after unsupported event.
    async with db_session_factory() as session:
        o = (await session.execute(select(Order).where(Order.id == order_id))).scalar_one()
        assert o.payment_status == PaymentStatus.UNPAID

    # Cancelled unpaid order rejects payment.succeeded.
    cancel_res = await db_client.post(
        f"/api/orders/{order_id}/status",
        json={"status": "CANCELLED"},
        headers=auth_headers(customer.id, customer.role),
    )
    assert cancel_res.status_code == 200

    cancel_pay_body = _webhook_bytes(
        event_id=f"{test_event_prefix}-cancelled",
        order_id=order_id,
        amount=200.00,
    )
    cancel_pay_res = await db_client.post(
        "/api/payments/webhook",
        content=cancel_pay_body,
        headers=_signed_request(cancel_pay_body, webhook_secret),
    )
    assert cancel_pay_res.status_code == 409
    assert cancel_pay_res.json()["error"]["code"] == "ORDER_PAYMENT_STATE_CONFLICT"

    # Refunded order rejects delayed payment.succeeded.
    order2_id = await _create_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_id=restaurant.id,
        total="200.00",
    )
    async with db_session_factory() as session:
        await session.execute(
            update(Order).where(Order.id == order2_id).values(payment_status=PaymentStatus.REFUNDED)
        )
        await session.commit()

    refund_pay_body = _webhook_bytes(
        event_id=f"{test_event_prefix}-refunded",
        order_id=order2_id,
        amount=200.00,
    )
    refund_pay_res = await db_client.post(
        "/api/payments/webhook",
        content=refund_pay_body,
        headers=_signed_request(refund_pay_body, webhook_secret),
    )
    assert refund_pay_res.status_code == 409
    assert refund_pay_res.json()["error"]["code"] == "PAYMENT_STATE_CONFLICT"

    async with db_session_factory() as session:
        o2 = (await session.execute(select(Order).where(Order.id == order2_id))).scalar_one()
        assert o2.payment_status == PaymentStatus.REFUNDED


async def test_webhook_unconfigured_secret_and_oversized_body(
    webhook_secret: str,
) -> None:
    """Return 503 when webhook secret is unset and 413 for oversized payloads."""
    unconfigured_app: FastAPI = create_app(
        Settings(_env_file=None, app_env="test", payment_webhook_secret=None)
    )
    async with AsyncClient(
        transport=ASGITransport(app=unconfigured_app, raise_app_exceptions=False),
        base_url="http://testserver",
    ) as client:
        res_503 = await client.post("/api/payments/webhook", content=b"{}")
        assert res_503.status_code == 503
        assert res_503.json()["error"]["code"] == "WEBHOOK_SECRET_UNCONFIGURED"

    configured_app: FastAPI = create_app(
        Settings(_env_file=None, app_env="test", payment_webhook_secret=webhook_secret)
    )
    async with AsyncClient(
        transport=ASGITransport(app=configured_app, raise_app_exceptions=False),
        base_url="http://testserver",
    ) as client:
        huge_body = b"x" * 70_000
        res_413 = await client.post(
            "/api/payments/webhook",
            content=huge_body,
            headers=_signed_request(huge_body, webhook_secret),
        )
        assert res_413.status_code == 413
        assert res_413.json()["error"]["code"] == "PAYLOAD_TOO_LARGE"


async def test_audit_regressions_no_db_on_bad_sig_dup_headers_and_json_edge_cases(
    db_app: FastAPI,
    db_client: AsyncClient,
    db_session_factory: async_sessionmaker[AsyncSession],
    create_test_user,
    auth_headers,
    webhook_secret: str,
    test_event_prefix: str,
) -> None:
    """Verify duplicate X-Signature, zero DB sessions on reject, dup JSON keys, and Decimal edges."""
    customer = await create_test_user(role=UserRole.CUSTOMER, label="aud-c")
    restaurant = await create_test_user(role=UserRole.RESTAURANT, label="aud-r")
    order_id = await _create_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_id=restaurant.id,
        total="499.00",
    )

    # Spy on db_session_factory to guarantee no DB session is opened on rejected auth/size.
    calls = 0
    real_factory = db_app.state.db_session_factory

    def _counting_factory():
        nonlocal calls
        calls += 1
        return real_factory()

    db_app.state.db_session_factory = _counting_factory
    try:
        valid_body = _webhook_bytes(
            event_id=f"{test_event_prefix}-duphdr",
            order_id=order_id,
            amount=499.00,
        )
        valid_sig = _signed_request(valid_body, webhook_secret)["X-Signature"]
        bad_sig = _signed_request(valid_body, "wrong-secret")["X-Signature"]

        dup_header_res = await db_client.post(
            "/api/payments/webhook",
            content=valid_body,
            headers=[
                ("Content-Type", "application/json"),
                ("X-Signature", valid_sig),
                ("X-Signature", bad_sig),
            ],
        )
        assert dup_header_res.status_code == 401
        assert dup_header_res.json()["error"]["code"] == "MALFORMED_SIGNATURE"

        missing_res = await db_client.post("/api/payments/webhook", content=valid_body)
        assert missing_res.status_code == 401

        invalid_res = await db_client.post(
            "/api/payments/webhook",
            content=valid_body,
            headers={"Content-Type": "application/json", "X-Signature": bad_sig},
        )
        assert invalid_res.status_code == 401

        oversized = b"x" * 70_000
        oversized_res = await db_client.post(
            "/api/payments/webhook",
            content=oversized,
            headers=_signed_request(oversized, webhook_secret),
        )
        assert oversized_res.status_code == 413
        assert calls == 0
    finally:
        db_app.state.db_session_factory = real_factory

    # Malformed UTF-8, JSON array, Infinity, duplicate JSON keys, huge exponent, control chars.
    bad_utf8 = b"\xff\xfe\x00"
    assert (
        await db_client.post(
            "/api/payments/webhook",
            content=bad_utf8,
            headers=_signed_request(bad_utf8, webhook_secret),
        )
    ).status_code == 400

    json_array = b"[]"
    assert (
        await db_client.post(
            "/api/payments/webhook",
            content=json_array,
            headers=_signed_request(json_array, webhook_secret),
        )
    ).status_code == 400

    inf_body = (
        f'{{"id":"{test_event_prefix}-inf","type":"payment.succeeded",'
        f'"data":{{"order_id":"{order_id}","amount":Infinity}}}}'
    ).encode("utf-8")
    assert (
        await db_client.post(
            "/api/payments/webhook",
            content=inf_body,
            headers=_signed_request(inf_body, webhook_secret),
        )
    ).status_code == 400

    dup_key_body = (
        f'{{"id":"{test_event_prefix}-dupkey","type":"payment.succeeded",'
        f'"data":{{"order_id":"{order_id}","amount":1.00,"amount":499.00}}}}'
    ).encode("utf-8")
    assert (
        await db_client.post(
            "/api/payments/webhook",
            content=dup_key_body,
            headers=_signed_request(dup_key_body, webhook_secret),
        )
    ).status_code == 400

    huge_exp_body = (
        f'{{"id":"{test_event_prefix}-exp","type":"payment.succeeded",'
        f'"data":{{"order_id":"{order_id}","amount":4.99e1000000}}}}'
    ).encode("utf-8")
    assert (
        await db_client.post(
            "/api/payments/webhook",
            content=huge_exp_body,
            headers=_signed_request(huge_exp_body, webhook_secret),
        )
    ).status_code == 422

    crlf_id_body = json.dumps(
        {
            "id": f"{test_event_prefix}-bad\r\nid",
            "type": "payment.succeeded",
            "data": {"order_id": str(order_id), "amount": 499.00},
        }
    ).encode("utf-8")
    assert (
        await db_client.post(
            "/api/payments/webhook",
            content=crlf_id_body,
            headers=_signed_request(crlf_id_body, webhook_secret),
        )
    ).status_code == 422

    # Valid scientific notation (4.99e2 == 499.00) succeeds cleanly as exact Decimal.
    sci_body = (
        f'{{"id":"{test_event_prefix}-sci","type":"payment.succeeded",'
        f'"data":{{"order_id":"{order_id}","amount":4.99e2}}}}'
    ).encode("utf-8")
    sci_res = await db_client.post(
        "/api/payments/webhook",
        content=sci_body,
        headers=_signed_request(sci_body, webhook_secret),
    )
    assert sci_res.status_code == 200
    assert sci_res.json()["status"] == "processed"
    assert sci_res.json()["payment_status"] == "PAID"

    # Integer JSON amount (100) matches 100.00 order total cleanly.
    int_order_id = await _create_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_id=restaurant.id,
        total="100.00",
    )
    int_body = _webhook_bytes(
        event_id=f"{test_event_prefix}-int",
        order_id=int_order_id,
        amount=100,
    )
    int_res = await db_client.post(
        "/api/payments/webhook",
        content=int_body,
        headers=_signed_request(int_body, webhook_secret),
    )
    assert int_res.status_code == 200
    assert int_res.json()["status"] == "processed"

    # FAILED payment_status rejects payment.succeeded without overwriting state.
    failed_order_id = await _create_order(
        db_client,
        customer_headers=auth_headers(customer.id, customer.role),
        restaurant_id=restaurant.id,
        total="250.00",
    )
    async with db_session_factory() as session:
        await session.execute(
            update(Order)
            .where(Order.id == failed_order_id)
            .values(payment_status=PaymentStatus.FAILED)
        )
        await session.commit()

    failed_body = _webhook_bytes(
        event_id=f"{test_event_prefix}-failed-ord",
        order_id=failed_order_id,
        amount=250.00,
    )
    failed_res = await db_client.post(
        "/api/payments/webhook",
        content=failed_body,
        headers=_signed_request(failed_body, webhook_secret),
    )
    assert failed_res.status_code == 409
    assert failed_res.json()["error"]["code"] == "PAYMENT_STATE_CONFLICT"

    async with db_session_factory() as session:
        f_ord = (
            await session.execute(select(Order).where(Order.id == failed_order_id))
        ).scalar_one()
        assert f_ord.payment_status == PaymentStatus.FAILED
