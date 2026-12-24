"""Service for verifying and atomically processing idempotent payment webhooks."""

from decimal import Decimal
import hashlib
import hmac
import json
import logging
from typing import Any

from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.errors import (
    AppError,
    BadRequestError,
    ConflictError,
    NotFoundError,
    ServiceUnavailableError,
    UnauthorizedError,
)
from app.core.config import Settings
from app.core.webhook_signature import (
    VerifiedWebhookSignature,
    WebhookSignatureError,
    verify_webhook_signature,
)
from app.models.order import OrderStatus, PaymentStatus
from app.models.payment_webhook_event import PaymentWebhookEvent, WebhookEventOutcome
from app.repositories.order_repository import OrderRepository
from app.repositories.payment_webhook_event_repository import (
    PaymentWebhookEventRepository,
)
from app.schemas.common import ErrorDetail
from app.schemas.payment import (
    PaymentSucceededData,
    PaymentWebhookPayload,
    PaymentWebhookResponse,
)

logger = logging.getLogger(__name__)

_PAYMENT_SUCCEEDED_EVENT = "payment.succeeded"
_MONEY_QUANT = Decimal("0.01")
_MAX_WEBHOOK_BODY_BYTES = 65_536


def _reject_non_finite_json(value: str) -> Any:
    """Reject non-RFC-8259 JSON constants (`NaN`, `Infinity`, `-Infinity`)."""
    raise ValueError(f"Unsupported JSON constant: {value}")


def _reject_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    """Reject JSON objects containing duplicate keys to prevent parser-differential abuse."""
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"Duplicate JSON key: {key}")
        obj[key] = value
    return obj


def _parse_raw_json_object(raw_body: bytes) -> dict[str, Any]:
    """Decode UTF-8 JSON bytes preserving floating-point literals as exact Decimals."""
    try:
        decoded = raw_body.decode("utf-8")
        parsed = json.loads(
            decoded,
            parse_float=Decimal,
            parse_constant=_reject_non_finite_json,
            object_pairs_hook=_reject_duplicate_json_keys,
        )
    except (UnicodeDecodeError, ValueError) as exc:
        raise BadRequestError(
            message="Webhook body must be valid UTF-8 JSON.",
            code="INVALID_WEBHOOK_PAYLOAD",
        ) from exc

    if not isinstance(parsed, dict):
        raise BadRequestError(
            message="Webhook body must be a JSON object.",
            code="INVALID_WEBHOOK_PAYLOAD",
        )
    return parsed


def _validation_error_details(exc: ValidationError) -> list[ErrorDetail]:
    """Convert Pydantic ValidationError entries into safe ErrorDetail items without input values."""
    return [
        ErrorDetail(
            field=".".join(str(part) for part in err.get("loc", ())) or None,
            message=str(err.get("msg", "Invalid value.")),
            type=str(err["type"]) if err.get("type") is not None else None,
        )
        for err in exc.errors()
    ]


def _compute_event_payload_hash(
    *,
    event: PaymentWebhookPayload,
    payment_data: PaymentSucceededData | None,
) -> str:
    """Compute a deterministic SHA-256 hash of canonical webhook event fields."""
    if payment_data is not None:
        canonical: dict[str, Any] = {
            "id": event.id,
            "type": event.type,
            "order_id": str(payment_data.order_id),
            "amount": str(payment_data.amount.quantize(_MONEY_QUANT)),
        }
    else:
        canonical = {
            "id": event.id,
            "type": event.type,
            "data": event.data,
        }
    encoded = json.dumps(
        canonical,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class PaymentService:
    """Processes verified payment provider webhooks with durable PostgreSQL idempotency."""

    def __init__(
        self,
        *,
        session: AsyncSession,
        orders: OrderRepository,
        events: PaymentWebhookEventRepository,
        settings: Settings,
    ) -> None:
        self._session = session
        self._orders = orders
        self._events = events
        self._settings = settings

    async def process_webhook(
        self,
        *,
        raw_body: bytes,
        signature_header: str | None,
        verified_signature: VerifiedWebhookSignature | None = None,
    ) -> PaymentWebhookResponse:
        """Verify HMAC signature, parse exact Decimal payload, and apply atomically."""
        if len(raw_body) > _MAX_WEBHOOK_BODY_BYTES:
            raise AppError(
                status_code=413,
                code="PAYLOAD_TOO_LARGE",
                message="Webhook payload exceeds maximum allowed size.",
            )

        if verified_signature is not None:
            verified = verified_signature
        else:
            if self._settings.payment_webhook_secret is None:
                raise ServiceUnavailableError(
                    message="Payment webhook is not configured.",
                    code="WEBHOOK_SECRET_UNCONFIGURED",
                )
            webhook_secret = self._settings.require_payment_webhook_secret()

            try:
                verified = verify_webhook_signature(
                    raw_body=raw_body,
                    signature_header=signature_header,
                    secret=webhook_secret,
                    tolerance_seconds=self._settings.payment_webhook_tolerance_seconds,
                )
            except WebhookSignatureError as exc:
                # Never log secret, signature header, or raw request body.
                logger.warning("webhook_signature_rejected code=%s", exc.code)
                raise UnauthorizedError(
                    message=exc.message,
                    code=exc.code,
                    headers={"WWW-Authenticate": "Signature"},
                ) from exc

        raw_payload = _parse_raw_json_object(raw_body)
        try:
            event = PaymentWebhookPayload.model_validate(raw_payload)
        except ValidationError as exc:
            raise AppError(
                status_code=422,
                code="VALIDATION_ERROR",
                message="Invalid webhook payload.",
                details=_validation_error_details(exc),
            ) from exc

        payment_data: PaymentSucceededData | None = None
        if event.type == _PAYMENT_SUCCEEDED_EVENT:
            try:
                payment_data = PaymentSucceededData.model_validate(event.data)
            except ValidationError as exc:
                raise AppError(
                    status_code=422,
                    code="VALIDATION_ERROR",
                    message="Invalid payment.succeeded event data.",
                    details=_validation_error_details(exc),
                ) from exc

        payload_sha256 = _compute_event_payload_hash(
            event=event,
            payment_data=payment_data,
        )
        initial_outcome = (
            WebhookEventOutcome.PROCESSED
            if payment_data is not None
            else WebhookEventOutcome.IGNORED_UNSUPPORTED
        )

        event_row = await self._events.insert_event_idempotent(
            provider_event_id=event.id,
            event_type=event.type,
            payload_sha256=payload_sha256,
            outcome=initial_outcome,
            provider_timestamp=verified.timestamp,
        )
        if event_row is None:
            return await self._handle_duplicate_event(
                event=event,
                payload_sha256=payload_sha256,
            )

        if payment_data is None:
            await self._session.commit()
            logger.info(
                "webhook_event_ignored event_id=%s event_type=%s reason=unsupported_type",
                event.id,
                event.type,
            )
            return PaymentWebhookResponse(
                event_id=event.id,
                event_type=event.type,
                status="ignored",
                duplicate=False,
                message="Unsupported webhook event type ignored.",
            )

        return await self._apply_payment_succeeded(
            event=event,
            event_row=event_row,
            payment_data=payment_data,
        )

    async def _handle_duplicate_event(
        self,
        *,
        event: PaymentWebhookPayload,
        payload_sha256: str,
    ) -> PaymentWebhookResponse:
        """Resolve an existing or concurrently committed duplicate webhook event."""
        await self._session.rollback()
        existing = await self._events.get_by_provider_event_id(event.id)
        if existing is None:
            await self._session.commit()
            raise ConflictError(
                message="Webhook event processing conflicted with a concurrent request; please retry.",
                code="WEBHOOK_EVENT_CONFLICT",
            )

        existing_hash = existing.payload_sha256
        existing_order_id = existing.order_id
        if not hmac.compare_digest(existing_hash, payload_sha256):
            await self._session.commit()
            logger.warning(
                "webhook_event_conflict event_id=%s event_type=%s reason=payload_mismatch",
                event.id,
                event.type,
            )
            raise ConflictError(
                message="Webhook event ID was already processed with a different payload.",
                code="WEBHOOK_EVENT_CONFLICT",
            )

        order_status: OrderStatus | None = None
        payment_status: PaymentStatus | None = None
        if existing_order_id is not None:
            order = await self._orders.get_by_id(existing_order_id)
            if order is not None:
                order_status = order.status
                payment_status = order.payment_status

        await self._session.commit()
        logger.info(
            "webhook_event_duplicate event_id=%s event_type=%s order_id=%s",
            event.id,
            event.type,
            existing_order_id,
        )
        return PaymentWebhookResponse(
            event_id=event.id,
            event_type=event.type,
            status="duplicate",
            duplicate=True,
            order_id=existing_order_id,
            payment_status=payment_status,
            order_status=order_status,
            message="Duplicate webhook event already processed.",
        )

    async def _apply_payment_succeeded(
        self,
        *,
        event: PaymentWebhookPayload,
        event_row: PaymentWebhookEvent,
        payment_data: PaymentSucceededData,
    ) -> PaymentWebhookResponse:
        """Lock the target order, verify amount and state, and commit event + payment atomically."""
        order = await self._orders.get_by_id_for_update(payment_data.order_id)
        if order is None:
            await self._session.rollback()
            logger.warning(
                "webhook_event_rejected event_id=%s order_id=%s code=ORDER_NOT_FOUND",
                event.id,
                payment_data.order_id,
            )
            raise NotFoundError(message="Order not found.", code="ORDER_NOT_FOUND")

        order_id_val = order.id
        order_status_val = order.status
        current_payment_status = order.payment_status
        expected_total = order.total.quantize(_MONEY_QUANT)
        received_amount = payment_data.amount.quantize(_MONEY_QUANT)

        if received_amount != expected_total:
            await self._session.rollback()
            logger.warning(
                "webhook_event_rejected event_id=%s order_id=%s code=PAYMENT_AMOUNT_MISMATCH",
                event.id,
                order_id_val,
            )
            raise ConflictError(
                message="Payment amount does not match order total.",
                code="PAYMENT_AMOUNT_MISMATCH",
            )

        if current_payment_status == PaymentStatus.PAID:
            event_row.order_id = order_id_val
            event_row.amount = received_amount
            event_row.outcome = WebhookEventOutcome.IGNORED_ALREADY_PAID
            await self._events.flush_and_refresh(event_row)
            await self._session.commit()
            logger.info(
                "webhook_event_ignored event_id=%s order_id=%s reason=already_paid",
                event.id,
                order_id_val,
            )
            return PaymentWebhookResponse(
                event_id=event.id,
                event_type=event.type,
                status="ignored",
                duplicate=False,
                order_id=order_id_val,
                payment_status=PaymentStatus.PAID,
                order_status=order_status_val,
                message="Order is already paid.",
            )

        if current_payment_status != PaymentStatus.UNPAID:
            await self._session.rollback()
            logger.warning(
                "webhook_event_rejected event_id=%s order_id=%s code=PAYMENT_STATE_CONFLICT",
                event.id,
                order_id_val,
            )
            raise ConflictError(
                message=(
                    f"Cannot mark order paid from '{current_payment_status.value}' "
                    "payment state."
                ),
                code="PAYMENT_STATE_CONFLICT",
            )

        if order_status_val == OrderStatus.CANCELLED:
            await self._session.rollback()
            logger.warning(
                "webhook_event_rejected event_id=%s order_id=%s code=ORDER_PAYMENT_STATE_CONFLICT",
                event.id,
                order_id_val,
            )
            raise ConflictError(
                message="Cannot apply payment to a cancelled order.",
                code="ORDER_PAYMENT_STATE_CONFLICT",
            )

        # Do not auto-accept orders here; restaurant acceptance stays a separate action.
        order.payment_status = PaymentStatus.PAID
        event_row.order_id = order_id_val
        event_row.amount = received_amount
        event_row.outcome = WebhookEventOutcome.PROCESSED
        await self._events.flush_and_refresh(event_row)
        await self._session.commit()

        logger.info(
            "payment_webhook_processed event_id=%s order_id=%s order_status=%s payment_status=PAID",
            event.id,
            order_id_val,
            order_status_val.value,
        )
        return PaymentWebhookResponse(
            event_id=event.id,
            event_type=event.type,
            status="processed",
            duplicate=False,
            order_id=order_id_val,
            payment_status=PaymentStatus.PAID,
            order_status=order_status_val,
            message="Payment processed successfully.",
        )
