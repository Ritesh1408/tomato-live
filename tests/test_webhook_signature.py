"""Unit tests for HMAC-SHA256 webhook signature verification and webhook settings."""

import json
import secrets

from pydantic import ValidationError
import pytest

from app.core.config import Settings
from app.core.webhook_signature import (
    WebhookSignatureError,
    compute_webhook_signature,
    parse_signature_header,
    verify_webhook_signature,
)


def _sign(raw_body: bytes, timestamp: int, secret: str) -> str:
    digest = compute_webhook_signature(timestamp=timestamp, raw_body=raw_body, secret=secret)
    return f"t={timestamp},v1={digest}"


def test_valid_signature_and_20_char_secret_format() -> None:
    """Accept valid HMAC-SHA256 signatures including 20-char whsec-style secrets."""
    secret = "whsec_unit_fake_0001"
    assert len(secret) == 20
    now = 1_700_000_000
    body = b'{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"x","amount":499.00}}'
    header = _sign(body, now, secret)

    verified = verify_webhook_signature(
        raw_body=body,
        signature_header=header,
        secret=secret,
        tolerance_seconds=300,
        now=now,
    )
    assert verified.timestamp == now

    # Exact tolerance boundaries are accepted.
    verify_webhook_signature(
        raw_body=body,
        signature_header=_sign(body, now - 300, secret),
        secret=secret,
        tolerance_seconds=300,
        now=now,
    )
    verify_webhook_signature(
        raw_body=body,
        signature_header=_sign(body, now + 300, secret),
        secret=secret,
        tolerance_seconds=300,
        now=now,
    )

    # Uppercase hex digest is accepted strictly as 64 hex characters.
    digest_upper = compute_webhook_signature(timestamp=now, raw_body=body, secret=secret).upper()
    verify_webhook_signature(
        raw_body=body,
        signature_header=f"t={now},v1={digest_upper}",
        secret=secret,
        tolerance_seconds=300,
        now=now,
    )


def test_invalid_signature_and_raw_body_formatting_mismatch() -> None:
    """Reject wrong secret, mutated body, and signatures computed over re-serialized JSON."""
    secret = secrets.token_urlsafe(24)
    now = 1_700_000_000
    payload = {"id": "evt_1", "type": "payment.succeeded", "data": {"amount": 499.0}}
    compact_body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    spaced_body = json.dumps(payload, indent=2).encode("utf-8")

    header_for_compact = _sign(compact_body, now, secret)

    with pytest.raises(WebhookSignatureError) as wrong_secret_exc:
        verify_webhook_signature(
            raw_body=compact_body,
            signature_header=header_for_compact,
            secret="different-secret-value",
            now=now,
        )
    assert wrong_secret_exc.value.code == "INVALID_SIGNATURE"
    assert secret not in str(wrong_secret_exc.value)

    with pytest.raises(WebhookSignatureError) as formatting_exc:
        verify_webhook_signature(
            raw_body=spaced_body,
            signature_header=header_for_compact,
            secret=secret,
            now=now,
        )
    assert formatting_exc.value.code == "INVALID_SIGNATURE"


@pytest.mark.parametrize(
    ("header", "expected_code"),
    [
        (None, "MISSING_SIGNATURE"),
        ("   ", "MISSING_SIGNATURE"),
        ("t=1700000000", "MALFORMED_SIGNATURE"),
        (f"v1={'a' * 64}", "MALFORMED_SIGNATURE"),
        (f"t=abc,v1={'a' * 64}", "MALFORMED_SIGNATURE"),
        (f"t=-10,v1={'a' * 64}", "MALFORMED_SIGNATURE"),
        (f"t=1700000000.5,v1={'a' * 64}", "MALFORMED_SIGNATURE"),
        (f"t=01700000000,v1={'a' * 64}", "MALFORMED_SIGNATURE"),
        ("t=1700000000,v1=nothex", "MALFORMED_SIGNATURE"),
        (f"t=1700000000,v1={'a' * 63}", "MALFORMED_SIGNATURE"),
        (f"t=1700000000,v1={'a' * 64},extra=1", "MALFORMED_SIGNATURE"),
        (f"t=1,t=2,v1={'a' * 64}", "MALFORMED_SIGNATURE"),
        (f"t=1700000000,v1={'a' * 64},v1={'b' * 64}", "MALFORMED_SIGNATURE"),
        ("garbage", "MALFORMED_SIGNATURE"),
        ("x" * 513, "MALFORMED_SIGNATURE"),
    ],
)
def test_missing_and_malformed_signature_headers(
    header: str | None,
    expected_code: str,
) -> None:
    """Reject missing or malformed X-Signature headers strictly."""
    with pytest.raises(WebhookSignatureError) as exc_info:
        parse_signature_header(header)
    assert exc_info.value.code == expected_code


def test_expired_and_future_timestamps_rejected() -> None:
    """Reject timestamps outside the configured tolerance window."""
    secret = secrets.token_urlsafe(24)
    now = 1_700_000_000
    body = b'{"id":"evt_ts","type":"payment.succeeded","data":{}}'

    with pytest.raises(WebhookSignatureError) as expired_exc:
        verify_webhook_signature(
            raw_body=body,
            signature_header=_sign(body, now - 301, secret),
            secret=secret,
            tolerance_seconds=300,
            now=now,
        )
    assert expired_exc.value.code == "SIGNATURE_EXPIRED"

    with pytest.raises(WebhookSignatureError) as future_exc:
        verify_webhook_signature(
            raw_body=body,
            signature_header=_sign(body, now + 301, secret),
            secret=secret,
            tolerance_seconds=300,
            now=now,
        )
    assert future_exc.value.code == "SIGNATURE_TIMESTAMP_OUT_OF_RANGE"


def test_webhook_settings_validation() -> None:
    """Support 20-char secrets, default 300s tolerance, blank normalization, and prod requirement."""
    s = Settings(_env_file=None, payment_webhook_secret="whsec_unit_fake_0001")
    assert s.payment_webhook_secret is not None
    assert s.require_payment_webhook_secret() == "whsec_unit_fake_0001"
    assert s.payment_webhook_tolerance_seconds == 300

    blank = Settings(_env_file=None, payment_webhook_secret="   ")
    assert blank.payment_webhook_secret is None

    with pytest.raises(ValidationError) as prod_exc:
        Settings(
            _env_file=None,
            app_env="production",
            database_url="postgresql+asyncpg://u:p@localhost:5432/db",
            redis_url="redis://localhost:6379/0",
            jwt_secret_key=secrets.token_urlsafe(48),
        )
    assert "PAYMENT_WEBHOOK_SECRET" in str(prod_exc.value)
