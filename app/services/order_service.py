"""Order management service with idempotent creation and transactional transitions."""

from decimal import Decimal
import hashlib
import hmac
import json
import logging
from uuid import UUID

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.errors import AppError, BadRequestError, ConflictError, NotFoundError
from app.models.order import Order, OrderStatus
from app.models.user import User, UserRole
from app.repositories.order_repository import OrderRepository
from app.repositories.user_repository import UserRepository
from app.schemas.order import CreateOrderRequest, UpdateOrderStatusRequest
from app.services.order_state_machine import (
    assert_can_view_order,
    validate_order_transition,
)

logger = logging.getLogger(__name__)

_MONEY_QUANT = Decimal("0.01")
_COORD_QUANT = Decimal("0.000001")
_MAX_IDEMPOTENCY_KEY_LENGTH = 128


def normalize_idempotency_key(raw_key: str | None) -> str:
    """Validate and normalize the required `Idempotency-Key` request header."""
    if raw_key is None:
        raise BadRequestError(
            message="Idempotency-Key header is required.",
            code="MISSING_IDEMPOTENCY_KEY",
        )
    cleaned = raw_key.strip()
    if not cleaned:
        raise BadRequestError(
            message="Idempotency-Key header must not be blank.",
            code="INVALID_IDEMPOTENCY_KEY",
        )
    if len(cleaned) > _MAX_IDEMPOTENCY_KEY_LENGTH:
        raise BadRequestError(
            message=f"Idempotency-Key header must be at most {_MAX_IDEMPOTENCY_KEY_LENGTH} characters.",
            code="INVALID_IDEMPOTENCY_KEY",
        )
    if any(ord(ch) < 33 or ord(ch) > 126 for ch in cleaned):
        raise BadRequestError(
            message="Idempotency-Key header must contain only printable non-whitespace ASCII characters.",
            code="INVALID_IDEMPOTENCY_KEY",
        )
    return cleaned


def compute_order_fingerprint(payload: CreateOrderRequest) -> str:
    """Compute a deterministic SHA-256 hex digest of the canonical order request."""
    canonical = {
        "restaurant_id": str(payload.restaurant_id),
        "total": str(payload.total.quantize(_MONEY_QUANT)),
        "currency": payload.currency.upper(),
        "delivery_address": payload.delivery_address.strip(),
        "delivery_latitude": str(payload.delivery_latitude.quantize(_COORD_QUANT)),
        "delivery_longitude": str(payload.delivery_longitude.quantize(_COORD_QUANT)),
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class OrderService:
    """Coordinates idempotent order creation, authorized reads, and lifecycle updates."""

    def __init__(
        self,
        *,
        session: AsyncSession,
        orders: OrderRepository,
        users: UserRepository,
    ) -> None:
        self._session = session
        self._orders = orders
        self._users = users

    async def create_order(
        self,
        *,
        payload: CreateOrderRequest,
        customer: User,
        raw_idempotency_key: str | None,
    ) -> tuple[Order, bool]:
        """Create an unpaid `PLACED` order idempotently for the authenticated customer.

        Returns `(order, replayed)` where `replayed` is True when an identical
        previous request for `(customer.id, idempotency_key)` is returned.
        """
        customer_id = customer.id
        idempotency_key = normalize_idempotency_key(raw_idempotency_key)
        fingerprint = compute_order_fingerprint(payload)

        existing = await self._orders.get_by_customer_and_idempotency_key(
            customer_id,
            idempotency_key,
        )
        if existing is not None:
            await self._session.commit()
            return self._resolve_idempotency_collision(
                existing=existing,
                fingerprint=fingerprint,
                customer_id=customer_id,
            )

        restaurant = await self._users.get_by_id(payload.restaurant_id)
        if (
            restaurant is None
            or not restaurant.is_active
            or restaurant.role != UserRole.RESTAURANT
        ):
            raise NotFoundError(
                message="Restaurant not found.",
                code="RESTAURANT_NOT_FOUND",
            )

        try:
            created = await self._orders.insert_order_idempotent(
                customer_id=customer_id,
                restaurant_id=restaurant.id,
                total=payload.total.quantize(_MONEY_QUANT),
                currency=payload.currency,
                delivery_address=payload.delivery_address,
                delivery_latitude=payload.delivery_latitude.quantize(_COORD_QUANT),
                delivery_longitude=payload.delivery_longitude.quantize(_COORD_QUANT),
                idempotency_key=idempotency_key,
                request_fingerprint=fingerprint,
            )
        except IntegrityError as exc:
            await self._session.rollback()
            orig = exc.orig
            cause = getattr(orig, "__cause__", None)
            sqlstate = getattr(orig, "sqlstate", None) or getattr(cause, "sqlstate", None)
            if sqlstate == "23503":
                raise NotFoundError(
                    message="Restaurant not found.",
                    code="RESTAURANT_NOT_FOUND",
                ) from exc
            raise
        if created is not None:
            await self._session.commit()
            logger.info(
                "order_created order_id=%s customer_id=%s restaurant_id=%s status=%s total=%s currency=%s",
                created.id,
                created.customer_id,
                created.restaurant_id,
                created.status.value,
                created.total,
                created.currency,
            )
            return created, False

        # Another concurrent transaction won the unique constraint insert.
        await self._session.rollback()
        winner = await self._orders.get_by_customer_and_idempotency_key(
            customer_id,
            idempotency_key,
        )
        await self._session.commit()
        if winner is None:
            raise ConflictError(
                message="Order creation conflicted with a concurrent request; please retry.",
                code="ORDER_CREATION_CONFLICT",
            )
        return self._resolve_idempotency_collision(
            existing=winner,
            fingerprint=fingerprint,
            customer_id=customer_id,
        )

    async def get_order(self, *, order_id: UUID, actor: User) -> Order:
        """Fetch an order and enforce caller access permissions."""
        order = await self._orders.get_by_id(order_id)
        if order is None:
            raise NotFoundError(message="Order not found.", code="ORDER_NOT_FOUND")
        assert_can_view_order(order, actor)
        return order

    async def update_order_status(
        self,
        *,
        order_id: UUID,
        payload: UpdateOrderStatusRequest,
        actor: User,
    ) -> Order:
        """Lock the order row, validate state/role/payment rules, and apply the transition."""
        order = await self._orders.get_by_id_for_update(order_id)
        if order is None:
            raise NotFoundError(message="Order not found.", code="ORDER_NOT_FOUND")

        captured_order_id = order.id
        actor_id = actor.id
        actor_role = actor.role.value
        previous_status = order.status
        try:
            validate_order_transition(
                order=order,
                target_status=payload.status,
                actor=actor,
            )
        except AppError as exc:
            await self._session.rollback()
            logger.info(
                "order_transition_rejected order_id=%s actor_id=%s role=%s from_status=%s to_status=%s code=%s",
                captured_order_id,
                actor_id,
                actor_role,
                previous_status.value,
                payload.status.value,
                exc.code,
            )
            raise

        order.status = payload.status
        if payload.status == OrderStatus.CANCELLED:
            order.cancelled_by_id = actor_id
            order.cancellation_reason = payload.reason

        updated = await self._orders.flush_and_refresh(order)
        await self._session.commit()

        logger.info(
            "order_status_updated order_id=%s actor_id=%s role=%s from_status=%s to_status=%s",
            updated.id,
            actor_id,
            actor_role,
            previous_status.value,
            updated.status.value,
        )
        return updated

    @staticmethod
    def _resolve_idempotency_collision(
        *,
        existing: Order,
        fingerprint: str,
        customer_id: UUID,
    ) -> tuple[Order, bool]:
        """Return the original order on identical payload or raise 409 on mismatch."""
        if hmac.compare_digest(existing.request_fingerprint, fingerprint):
            logger.info(
                "order_idempotency_replayed order_id=%s customer_id=%s",
                existing.id,
                customer_id,
            )
            return existing, True

        logger.warning(
            "order_idempotency_conflict order_id=%s customer_id=%s",
            existing.id,
            customer_id,
        )
        raise ConflictError(
            message="Idempotency-Key was already used with a different request payload.",
            code="IDEMPOTENCY_KEY_REUSED",
        )
