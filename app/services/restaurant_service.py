"""Business logic for configuring restaurant pickup locations."""

from decimal import Decimal
import logging
from uuid import UUID

from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.errors import ForbiddenError, NotFoundError
from app.models.dispatch import DispatchJobStatus
from app.models.order import OrderStatus, PaymentStatus
from app.models.user import User, UserRole
from app.repositories.dispatch_queue import DispatchQueue
from app.repositories.dispatch_repository import DispatchRepository
from app.repositories.order_repository import OrderRepository
from app.repositories.restaurant_repository import RestaurantRepository
from app.schemas.restaurant import (
    RestaurantLocationResponse,
    UpdateRestaurantLocationRequest,
)

logger = logging.getLogger(__name__)

_COORD_QUANT = Decimal("0.000001")


class RestaurantService:
    """Authorizes and persists restaurant pickup coordinates in PostgreSQL."""

    def __init__(
        self,
        *,
        session: AsyncSession,
        restaurants: RestaurantRepository,
        orders: OrderRepository | None = None,
        dispatch_jobs: DispatchRepository | None = None,
        dispatch_queue: DispatchQueue | None = None,
    ) -> None:
        self._session = session
        self._restaurants = restaurants
        self._orders = orders
        self._dispatch_jobs = dispatch_jobs
        self._dispatch_queue = dispatch_queue

    async def update_pickup_location(
        self,
        *,
        restaurant_id: UUID,
        payload: UpdateRestaurantLocationRequest,
        actor: User,
    ) -> RestaurantLocationResponse:
        """Create or update pickup coordinates and atomically requeue blocked READY jobs.

        Lock order: `restaurant_profiles` (upsert) -> `orders` (id ASC) -> `dispatch_jobs`.
        Only `PAID`, unassigned `READY` orders whose dispatch job is currently in
        `MISSING_RESTAURANT_LOCATION` are reset to `PENDING` (`published_at = NULL`,
        `attempt_count = 0`, `last_error = NULL`, `next_run_at = db_now`).
        """
        if actor.role == UserRole.RESTAURANT and actor.id != restaurant_id:
            raise ForbiddenError(
                message="You cannot update another restaurant's pickup location.",
                code="RESTAURANT_ACCESS_DENIED",
            )
        if actor.role not in {UserRole.RESTAURANT, UserRole.ADMIN}:
            raise ForbiddenError(
                message="You do not have permission to update restaurant pickup locations.",
                code="INSUFFICIENT_ROLE",
            )

        restaurant_user = await self._restaurants.get_active_restaurant_user(restaurant_id)
        if restaurant_user is None:
            await self._session.rollback()
            raise NotFoundError(
                message="Restaurant not found.",
                code="RESTAURANT_NOT_FOUND",
            )

        update_address = "address" in payload.model_fields_set
        profile = await self._restaurants.upsert_pickup_location(
            restaurant_id=restaurant_id,
            pickup_latitude=payload.lat.quantize(_COORD_QUANT),
            pickup_longitude=payload.lng.quantize(_COORD_QUANT),
            update_address=update_address,
            pickup_address=payload.address,
        )

        requeued_jobs: list[tuple[UUID, UUID]] = []
        if self._orders is not None and self._dispatch_jobs is not None:
            candidate_order_ids = (
                await self._dispatch_jobs.list_missing_location_eligible_order_ids(
                    restaurant_id=restaurant_id
                )
            )
            if candidate_order_ids:
                db_now = await self._dispatch_jobs.db_now()
                for order_id in candidate_order_ids:
                    order = await self._orders.get_by_id_for_update(order_id)
                    if order is None:
                        continue
                    job = await self._dispatch_jobs.get_by_order_id_for_update(order_id)
                    if job is None:
                        continue
                    if (
                        order.restaurant_id != restaurant_id
                        or order.status != OrderStatus.READY
                        or order.payment_status != PaymentStatus.PAID
                        or order.assigned_rider_id is not None
                        or job.status != DispatchJobStatus.MISSING_RESTAURANT_LOCATION
                    ):
                        continue

                    job.status = DispatchJobStatus.PENDING
                    job.published_at = None
                    job.next_run_at = db_now
                    job.attempt_count = 0
                    job.last_error = None
                    requeued_jobs.append((job.id, order_id))
                    logger.info(
                        "dispatch_job_requeued_after_location_update job_id=%s order_id=%s restaurant_id=%s",
                        job.id,
                        order_id,
                        restaurant_id,
                    )

        assert profile.pickup_latitude is not None and profile.pickup_longitude is not None
        response = RestaurantLocationResponse(
            restaurant_id=restaurant_id,
            lat=profile.pickup_latitude,
            lng=profile.pickup_longitude,
            address=profile.pickup_address,
            updated_at=profile.updated_at,
        )
        await self._session.commit()

        # Best-effort fast-path publish; durable outbox relay recovers if Redis is down.
        if (
            requeued_jobs
            and self._dispatch_queue is not None
            and self._dispatch_queue.is_configured
            and self._dispatch_jobs is not None
        ):
            for job_id, order_id in requeued_jobs:
                try:
                    await self._dispatch_queue.ensure_group()
                    await self._dispatch_queue.publish(
                        dispatch_job_id=job_id,
                        order_id=order_id,
                    )
                except (RedisError, OSError, TimeoutError) as exc:
                    logger.warning(
                        "dispatch_requeue_fast_publish_failed order_id=%s error_type=%s",
                        order_id,
                        type(exc).__name__,
                    )
                    break
                else:
                    try:
                        committed_job = await self._dispatch_jobs.get_by_order_id_for_update(
                            order_id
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

        logger.info(
            "restaurant_location_updated restaurant_id=%s actor_id=%s role=%s requeued_jobs=%s",
            restaurant_id,
            actor.id,
            actor.role.value,
            len(requeued_jobs),
        )
        return response
