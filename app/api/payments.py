"""Thin HTTP route for HMAC-authenticated payment webhook delivery."""

import logging
from typing import Annotated

from fastapi import APIRouter, Depends, Header, Request, Response

from app.api.deps import (
    get_app_settings,
    get_payment_service,
    get_rate_limiter,
    resolve_rate_limit_policy,
)
from app.api.errors import (
    AppError,
    ServiceUnavailableError,
    UnauthorizedError,
    default_error_responses,
)
from app.core.config import Settings
from app.core.rate_limiter import RedisRateLimiter, extract_client_ip
from app.core.webhook_signature import (
    VerifiedWebhookSignature,
    WebhookSignatureError,
    verify_webhook_signature,
)
from app.schemas.payment import PaymentWebhookPayload, PaymentWebhookResponse
from app.services.payment_service import PaymentService, _MAX_WEBHOOK_BODY_BYTES

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/payments", tags=["Payments"])


async def _read_bounded_body(request: Request, max_bytes: int) -> bytes:
    """Read raw request body bytes while rejecting oversized payloads without full buffering."""
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            declared_length = int(content_length.strip())
        except ValueError:
            declared_length = -1
        if declared_length > max_bytes:
            raise AppError(
                status_code=413,
                code="PAYLOAD_TOO_LARGE",
                message="Webhook payload exceeds maximum allowed size.",
            )

    buffer = bytearray()
    async for chunk in request.stream():
        buffer.extend(chunk)
        if len(buffer) > max_bytes:
            raise AppError(
                status_code=413,
                code="PAYLOAD_TOO_LARGE",
                message="Webhook payload exceeds maximum allowed size.",
            )
    return bytes(buffer)


async def verify_payment_webhook_request(
    request: Request,
    response: Response,
    settings: Annotated[Settings, Depends(get_app_settings)],
    limiter: Annotated[RedisRateLimiter, Depends(get_rate_limiter)],
    x_signature: Annotated[str | None, Header(alias="X-Signature")] = None,
) -> tuple[bytes, VerifiedWebhookSignature]:
    """Validate payload size, header uniqueness, secret config, and HMAC before DB access."""
    _ = x_signature  # Declared for OpenAPI; raw header list checked below for ambiguity.
    client_ip = extract_client_ip(
        request,
        trusted_proxy_count=settings.rate_limit_trusted_proxy_count,
    )
    signature_headers = request.headers.getlist("x-signature")
    if len(signature_headers) > 1:
        await limiter.enforce(
            policy=resolve_rate_limit_policy(settings, "payment_webhook_invalid"),
            subject=f"ip:{client_ip}",
        )
        logger.warning("webhook_signature_rejected code=MALFORMED_SIGNATURE")
        raise UnauthorizedError(
            message="Malformed X-Signature header.",
            code="MALFORMED_SIGNATURE",
            headers={"WWW-Authenticate": "Signature"},
        )
    signature_value = signature_headers[0] if signature_headers else None

    raw_body = await _read_bounded_body(request, _MAX_WEBHOOK_BODY_BYTES)

    if settings.payment_webhook_secret is None:
        raise ServiceUnavailableError(
            message="Payment webhook is not configured.",
            code="WEBHOOK_SECRET_UNCONFIGURED",
        )

    try:
        verified = verify_webhook_signature(
            raw_body=raw_body,
            signature_header=signature_value,
            secret=settings.require_payment_webhook_secret(),
            tolerance_seconds=settings.payment_webhook_tolerance_seconds,
        )
    except WebhookSignatureError as exc:
        await limiter.enforce(
            policy=resolve_rate_limit_policy(settings, "payment_webhook_invalid"),
            subject=f"ip:{client_ip}",
        )
        logger.warning("webhook_signature_rejected code=%s", exc.code)
        raise UnauthorizedError(
            message=exc.message,
            code=exc.code,
            headers={"WWW-Authenticate": "Signature"},
        ) from exc

    valid_result = await limiter.enforce(
        policy=resolve_rate_limit_policy(settings, "payment_webhook"),
        subject=f"ip:{client_ip}",
    )
    valid_headers = valid_result.headers()
    if valid_headers:
        response.headers.update(valid_headers)
    request.state.verified_webhook = (raw_body, signature_value, verified)
    return raw_body, verified


@router.post(
    "/webhook",
    response_model=PaymentWebhookResponse,
    dependencies=[Depends(verify_payment_webhook_request)],
    responses=default_error_responses(400, 401, 404, 409, 413, 422, 429, 503),
    summary="Receive payment provider webhook",
    description=(
        "Verifies `X-Signature: t=<unix_timestamp>,v1=<hex_hmac>` over the exact raw request "
        "body using HMAC-SHA256 and processes `payment.succeeded` events idempotently via "
        "PostgreSQL. Does not require JWT authentication. Unsupported event types are "
        "acknowledged with HTTP 200 and `status='ignored'` without modifying orders."
    ),
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {
                    "schema": PaymentWebhookPayload.model_json_schema(),
                    "example": {
                        "id": "evt_payment_123",
                        "type": "payment.succeeded",
                        "data": {
                            "order_id": "00000000-0000-0000-0000-000000000000",
                            "amount": 499.00,
                        },
                    },
                }
            },
        }
    },
)
async def receive_payment_webhook(
    request: Request,
    payment_service: Annotated[PaymentService, Depends(get_payment_service)],
) -> PaymentWebhookResponse:
    """Delegate pre-verified raw webhook processing to PaymentService."""
    raw_body, x_signature, verified = request.state.verified_webhook
    return await payment_service.process_webhook(
        raw_body=raw_body,
        signature_header=x_signature,
        verified_signature=verified,
    )
