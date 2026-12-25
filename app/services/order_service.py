"""Order management service with idempotent creation and transactional transitions."""

from decimal import Decimal
import hashlib
import hmac
import json
import logging
from uuid import UUID

from redis.exceptions import RedisError
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.errors import AppError, BadRequestError, ConflictError, NotFoundError
from app.models.dispatch import DispatchJobStatus
from app.models.order import Order, OrderStatus, PaymentStatus
from app.models.route import StopStatus, StopType
from app.models.user import User, UserRole
from app.repositories.dispatch_queue import DispatchQueue
from app.repositories.dispatch_repository import DispatchRepository, OfferRepository
from app.repositories.order_repository import OrderRepository
from app.repositories.restaurant_repository import RestaurantRepository
from app.repositories.rider_location_repository import RiderLocationRepository
from app.repositories.route_repository import RouteRepository
from app.repositories.user_repository import UserRepository
from app.schemas.order import CreateOrderRequest, UpdateOrderStatusRequest
from app.schemas.tracking import TrackingEventName
from app.services.eta_service import RouteStopPoint
from app.services.order_state_machine import (
    assert_can_view_order,
    validate_order_transition,
)
from app.services.tracking_service import (
    OrderTrackingPublisher,
    event_name_for_order_status,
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
        dispatch_jobs: DispatchRepository | None = None,
        offers: OfferRepository | None = None,
        dispatch_queue: DispatchQueue | None = None,
        dispatch_max_attempts: int = 5,
        restaurants: RestaurantRepository | None = None,
        locations: RiderLocationRepository | None = None,
        tracking_publisher: OrderTrackingPublisher | None = None,
        routes: RouteRepository | None = None,
        route_intermediate_dwell_minutes: float = 2.0,
    ) -> None:
        self._session = session
        self._orders = orders
        self._users = users
        self._dispatch_jobs = dispatch_jobs
        self._offers = offers
        self._dispatch_queue = dispatch_queue
        self._dispatch_max_attempts = dispatch_max_attempts
        self._restaurants = restaurants
        self._locations = locations
        self._tracking_publisher = tracking_publisher
        self._routes = routes
        self._route_intermediate_dwell_minutes = route_intermediate_dwell_minutes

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

        created_job_id: UUID | None = None
        surviving_order_ids: list[UUID] = []
        route_pending_stops: list[RouteStopPoint] | None = None
        if (
            payload.status == OrderStatus.READY
            and order.payment_status == PaymentStatus.PAID
            and order.assigned_rider_id is None
            and self._dispatch_jobs is not None
        ):
            job = await self._dispatch_jobs.create_job_idempotent(
                order_id=captured_order_id,
                max_attempts=self._dispatch_max_attempts,
            )
            if job is not None:
                created_job_id = job.id
                logger.info(
                    "dispatch_job_created job_id=%s order_id=%s",
                    job.id,
                    captured_order_id,
                )
        elif payload.status in {
            OrderStatus.CANCELLED,
            OrderStatus.PICKED_UP,
            OrderStatus.DELIVERED,
        }:
            db_now = None
            if self._dispatch_jobs is not None:
                job = await self._dispatch_jobs.get_by_order_id_for_update(captured_order_id)
                cancellable_job_statuses = (
                    {
                        DispatchJobStatus.PENDING,
                        DispatchJobStatus.AWAITING_OFFER,
                        DispatchJobStatus.MISSING_RESTAURANT_LOCATION,
                    }
                    if payload.status == OrderStatus.CANCELLED
                    else {
                        DispatchJobStatus.PENDING,
                        DispatchJobStatus.AWAITING_OFFER,
                    }
                )
                if job is not None and job.status in cancellable_job_statuses:
                    db_now = await self._dispatch_jobs.db_now()
                    if self._offers is not None:
                        await self._offers.cancel_pending_offers_for_order(
                            order_id=captured_order_id,
                            now=db_now,
                        )
                    job.status = (
                        DispatchJobStatus.ASSIGNED
                        if order.assigned_rider_id is not None and payload.status != OrderStatus.CANCELLED
                        else DispatchJobStatus.CANCELLED
                    )
                    job.last_error = f"ORDER_{payload.status.value}"

            # Lock delivery_routes strictly after orders and dispatch_jobs.
            if self._routes is not None:
                route_bundle = await self._routes.get_active_route_for_order_for_update(
                    captured_order_id
                )
                if route_bundle is not None:
                    route, stops = route_bundle
                    if db_now is None:
                        from datetime import datetime, timezone

                        db_now = (
                            await self._dispatch_jobs.db_now()
                            if self._dispatch_jobs is not None
                            else datetime.now(tz=timezone.utc)
                        )
                    if payload.status == OrderStatus.PICKED_UP:
                        _route, surviving_order_ids = await self._routes.mark_stop_completed(
                            route=route,
                            stops=stops,
                            order_id=captured_order_id,
                            stop_type=StopType.PICKUP,
                            now=db_now,
                        )
                    elif payload.status == OrderStatus.DELIVERED:
                        _route, surviving_order_ids = await self._routes.mark_stop_completed(
                            route=route,
                            stops=stops,
                            order_id=captured_order_id,
                            stop_type=StopType.DROPOFF,
                            now=db_now,
                        )
                    else:
                        _route, surviving_order_ids = await self._routes.cancel_order_stops(
                            route=route,
                            stops=stops,
                            order_id=captured_order_id,
                            now=db_now,
                        )
                    remaining = [
                        RouteStopPoint(
                            order_id=s.order_id,
                            stop_type=s.stop_type,
                            sequence=s.sequence,
                            latitude=float(s.latitude),
                            longitude=float(s.longitude),
                        )
                        for s in sorted(stops, key=lambda item: item.sequence)
                        if s.status == StopStatus.PENDING
                    ]
                    route_pending_stops = remaining or None

        updated = await self._orders.flush_and_refresh(order)
        await self._session.commit()
        updated_id = updated.id
        updated_status_value = updated.status.value

        # Best-effort fast-path publish; durable outbox relay recovers if Redis is down.
        if (
            created_job_id is not None
            and self._dispatch_queue is not None
            and self._dispatch_queue.is_configured
        ):
            try:
                await self._dispatch_queue.ensure_group()
                await self._dispatch_queue.publish(
                    dispatch_job_id=created_job_id,
                    order_id=captured_order_id,
                )
            except (RedisError, OSError, TimeoutError) as exc:
                logger.warning(
                    "dispatch_fast_publish_failed order_id=%s error_type=%s",
                    captured_order_id,
                    type(exc).__name__,
                )
            else:
                if self._dispatch_jobs is not None:
                    try:
                        committed_job = await self._dispatch_jobs.get_by_order_id_for_update(
                            captured_order_id
                        )
                        if (
                            committed_job is not None
                            and committed_job.status == DispatchJobStatus.PENDING
                            and committed_job.published_at is None
                        ):
                            committed_job.published_at = await self._dispatch_jobs.db_now()
                        await self._session.commit()
                    except Exception:  # noqa: BLE001
                        await self._session.rollback()
                        updated = await self._orders.get_by_id(updated_id) or updated

        logger.info(
            "order_status_updated order_id=%s actor_id=%s role=%s from_status=%s to_status=%s",
            updated_id,
            actor_id,
            actor_role,
            previous_status.value,
            updated_status_value,
        )
        if self._tracking_publisher is not None and self._tracking_publisher.is_configured:
            try:
                restaurant_profile = (
                    await self._restaurants.get_active_profile_by_user_id(updated.restaurant_id)
                    if self._restaurants is not None
                    else None
                )
                rider_snapshot = None
                if (
                    updated.assigned_rider_id is not None
                    and updated.status not in {OrderStatus.DELIVERED, OrderStatus.CANCELLED}
                    and self._locations is not None
                    and self._locations.is_configured
                ):
                    try:
                        rider_snapshot = await self._locations.get_location_snapshot(
                            updated.assigned_rider_id
                        )
                    except (RedisError, OSError, TimeoutError):
                        rider_snapshot = None
                await self._tracking_publisher.publish_order_event(
                    order=updated,
                    event_name=event_name_for_order_status(updated.status),
                    restaurant_profile=restaurant_profile,
                    rider_snapshot=rider_snapshot,
                    pending_stops=(
                        route_pending_stops
                        if updated.status not in {OrderStatus.DELIVERED, OrderStatus.CANCELLED}
                        else None
                    ),
                    dwell_minutes=self._route_intermediate_dwell_minutes,
                )
                # Recalculate and push updated ETAs for surviving sibling orders on a batched route.
                if surviving_order_ids and route_pending_stops:
                    siblings = await self._orders.list_by_ids(surviving_order_ids)
                    sib_profiles = (
                        await self._restaurants.get_profiles_by_user_ids(
                            list({s.restaurant_id for s in siblings})
                        )
                        if self._restaurants is not None
                        else {}
                    )
                    for sibling in siblings:
                        if sibling.status in {OrderStatus.DELIVERED, OrderStatus.CANCELLED}:
                            continue
                        sib_rider_snapshot = rider_snapshot
                        if (
                            sib_rider_snapshot is None
                            and sibling.assigned_rider_id is not None
                            and self._locations is not None
                            and self._locations.is_configured
                        ):
                            try:
                                sib_rider_snapshot = await self._locations.get_location_snapshot(
                                    sibling.assigned_rider_id
                                )
                            except (RedisError, OSError, TimeoutError):
                                sib_rider_snapshot = None
                        await self._tracking_publisher.publish_order_event(
                            order=sibling,
                            event_name=TrackingEventName.RIDER_LOCATION_UPDATED,
                            restaurant_profile=sib_profiles.get(sibling.restaurant_id),
                            rider_snapshot=sib_rider_snapshot,
                            pending_stops=route_pending_stops,
                            dwell_minutes=self._route_intermediate_dwell_minutes,
                        )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "order_tracking_publish_failed order_id=%s error_type=%s",
                    updated_id,
                    type(exc).__name__,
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
