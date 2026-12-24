"""Strict HMAC-SHA256 webhook signature parsing and verification."""

from dataclasses import dataclass
import hashlib
import hmac
import re
import time

_MAX_SIGNATURE_HEADER_LENGTH = 512
_TIMESTAMP_RE = re.compile(r"^(?:0|[1-9][0-9]{0,11})$")
_HEX_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
_ALLOWED_KEYS = frozenset({"t", "v1"})


class WebhookSignatureError(Exception):
    """Raised when a webhook `X-Signature` header is missing, malformed, expired, or invalid."""

    def __init__(self, message: str, *, code: str = "INVALID_SIGNATURE") -> None:
        super().__init__(message)
        self.message = message
        self.code = code


@dataclass(frozen=True, slots=True)
class VerifiedWebhookSignature:
    """Metadata returned after successful HMAC-SHA256 verification."""

    timestamp: int


def parse_signature_header(header_value: str | None) -> tuple[int, str]:
    """Strictly parse `X-Signature: t=<unix_timestamp>,v1=<hex_hmac>`."""
    if header_value is None:
        raise WebhookSignatureError(
            "Missing X-Signature header.",
            code="MISSING_SIGNATURE",
        )

    cleaned_header = header_value.strip()
    if not cleaned_header:
        raise WebhookSignatureError(
            "Missing X-Signature header.",
            code="MISSING_SIGNATURE",
        )
    if len(cleaned_header) > _MAX_SIGNATURE_HEADER_LENGTH:
        raise WebhookSignatureError(
            "Malformed X-Signature header.",
            code="MALFORMED_SIGNATURE",
        )

    parsed: dict[str, str] = {}
    for segment in cleaned_header.split(","):
        item = segment.strip()
        if not item or "=" not in item:
            raise WebhookSignatureError(
                "Malformed X-Signature header.",
                code="MALFORMED_SIGNATURE",
            )
        key, value = item.split("=", 1)
        if key not in _ALLOWED_KEYS or key in parsed or not value:
            raise WebhookSignatureError(
                "Malformed X-Signature header.",
                code="MALFORMED_SIGNATURE",
            )
        parsed[key] = value

    if "t" not in parsed or "v1" not in parsed:
        raise WebhookSignatureError(
            "Malformed X-Signature header.",
            code="MALFORMED_SIGNATURE",
        )

    raw_timestamp = parsed["t"]
    raw_signature = parsed["v1"]
    if not _TIMESTAMP_RE.match(raw_timestamp) or not _HEX_SHA256_RE.match(raw_signature):
        raise WebhookSignatureError(
            "Malformed X-Signature header.",
            code="MALFORMED_SIGNATURE",
        )

    return int(raw_timestamp), raw_signature.lower()


def compute_webhook_signature(
    *,
    timestamp: int,
    raw_body: bytes,
    secret: str,
) -> str:
    """Compute hex-encoded HMAC-SHA256 over `<timestamp>.<raw_request_body>`."""
    message = f"{timestamp}.".encode("utf-8") + raw_body
    return hmac.new(
        secret.encode("utf-8"),
        message,
        hashlib.sha256,
    ).hexdigest()


def verify_webhook_signature(
    *,
    raw_body: bytes,
    signature_header: str | None,
    secret: str,
    tolerance_seconds: int = 300,
    now: float | None = None,
) -> VerifiedWebhookSignature:
    """Verify `X-Signature` format, timestamp freshness, and HMAC-SHA256 digest."""
    timestamp, provided_signature = parse_signature_header(signature_header)

    current_ts = int(time.time() if now is None else now)
    age = current_ts - timestamp
    if age > tolerance_seconds:
        raise WebhookSignatureError(
            "Webhook signature timestamp has expired.",
            code="SIGNATURE_EXPIRED",
        )
    if age < -tolerance_seconds:
        raise WebhookSignatureError(
            "Webhook signature timestamp is too far in the future.",
            code="SIGNATURE_TIMESTAMP_OUT_OF_RANGE",
        )

    expected_signature = compute_webhook_signature(
        timestamp=timestamp,
        raw_body=raw_body,
        secret=secret,
    )
    if not hmac.compare_digest(provided_signature, expected_signature):
        raise WebhookSignatureError(
            "Invalid webhook signature.",
            code="INVALID_SIGNATURE",
        )

    return VerifiedWebhookSignature(timestamp=timestamp)
