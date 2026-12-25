"""Async PostgreSQL repositories for dispatch outbox jobs and rider offers."""

from datetime import datetime
from decimal import Decimal
from uuid import UUID, uuid4

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.dispatch import DispatchJob, DispatchJobStatus, OfferStatus, RiderOffer
from app.models.order import Order, OrderStatus, PaymentStatus
from app.models.restaurant_profile import RestaurantProfile


class DispatchRepository:
    """Encapsulates queries and atomic writes for `dispatch_jobs`."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def db_now(self) -> datetime:
        """Return the PostgreSQL server UTC timestamp for authoritative expiry checks."""
        result = await self._session.execute(select(func.now()))
        return result.scalar_one()

    async def get_by_order_id_for_update(self, order_id: UUID) -> DispatchJob | None:
        """Lock and return the dispatch job row for a given order."""
        stmt = (
            select(DispatchJob)
            .where(DispatchJob.order_id == order_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_by_order_id(self, order_id: UUID) -> DispatchJob | None:
        """Fetch the dispatch job row for an order without locking."""
        stmt = select(DispatchJob).where(DispatchJob.order_id == order_id)
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def create_job_idempotent(
        self,
        *,
        order_id: UUID,
        max_attempts: int,
    ) -> DispatchJob | None:
        """Insert a PENDING outbox dispatch job if one does not already exist for `order_id`."""
        stmt = (
            pg_insert(DispatchJob)
            .values(
                id=uuid4(),
                order_id=order_id,
                status=DispatchJobStatus.PENDING,
                attempt_count=0,
                max_attempts=max_attempts,
                published_at=None,
            )
            .on_conflict_do_nothing(index_elements=["order_id"])
            .returning(DispatchJob)
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def list_unpublished_ready_jobs(
        self,
        *,
        now: datetime,
        limit: int = 20,
        order_ids: frozenset[UUID] | None = None,
    ) -> list[DispatchJob]:
        """Fetch due unpublished PENDING outbox rows for relay into Redis Streams."""
        if order_ids is not None and not order_ids:
            return []
        stmt = select(DispatchJob).where(
            DispatchJob.status == DispatchJobStatus.PENDING,
            DispatchJob.published_at.is_(None),
            DispatchJob.next_run_at <= now,
        )
        if order_ids is not None:
            stmt = stmt.where(DispatchJob.order_id.in_(order_ids))
        stmt = (
            stmt.order_by(DispatchJob.next_run_at.asc())
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        result = await self._session.execute(stmt)
        return list(result.scalars().all())

    async def list_unpublished_ready_jobs_with_coords(
        self,
        *,
        now: datetime,
        limit: int = 20,
        order_ids: frozenset[UUID] | None = None,
    ) -> list[tuple[DispatchJob, float | None, float | None]]:
        """Lock due unpublished PENDING outbox rows and return restaurant pickup coords."""
        if order_ids is not None and not order_ids:
            return []
        stmt = (
            select(
                DispatchJob,
                RestaurantProfile.pickup_latitude,
                RestaurantProfile.pickup_longitude,
            )
            .join(Order, Order.id == DispatchJob.order_id)
            .outerjoin(RestaurantProfile, RestaurantProfile.user_id == Order.restaurant_id)
            .where(
                DispatchJob.status == DispatchJobStatus.PENDING,
                DispatchJob.published_at.is_(None),
                DispatchJob.next_run_at <= now,
            )
        )
        if order_ids is not None:
            stmt = stmt.where(DispatchJob.order_id.in_(order_ids))
        stmt = (
            stmt.order_by(DispatchJob.next_run_at.asc())
            .limit(limit)
            .with_for_update(of=DispatchJob, skip_locked=True)
        )
        result = await self._session.execute(stmt)
        return [
            (
                job,
                float(lat) if lat is not None else None,
                float(lng) if lng is not None else None,
            )
            for job, lat, lng in result.all()
        ]

    async def count_ready_unassigned_by_restaurant_coords(
        self,
    ) -> list[tuple[float, float, int]]:
        """Aggregate paid READY unassigned orders grouped by restaurant pickup coordinates."""
        stmt = (
            select(
                RestaurantProfile.pickup_latitude,
                RestaurantProfile.pickup_longitude,
                func.count(Order.id),
            )
            .join(RestaurantProfile, RestaurantProfile.user_id == Order.restaurant_id)
            .where(
                Order.status == OrderStatus.READY,
                Order.payment_status == PaymentStatus.PAID,
                Order.assigned_rider_id.is_(None),
                RestaurantProfile.pickup_latitude.is_not(None),
                RestaurantProfile.pickup_longitude.is_not(None),
            )
            .group_by(
                RestaurantProfile.pickup_latitude,
                RestaurantProfile.pickup_longitude,
            )
        )
        result = await self._session.execute(stmt)
        return [
            (float(lat), float(lng), int(count))
            for lat, lng, count in result.all()
            if lat is not None and lng is not None
        ]

    async def list_missing_location_eligible_order_ids(
        self,
        *,
        restaurant_id: UUID,
    ) -> list[UUID]:
        """Return order IDs eligible for requeue after restaurant pickup coordinates are set.

        Ordered deterministically by `orders.id ASC` to avoid cross-order lock inversion
        when locking `orders` -> `dispatch_jobs`. Callers must re-verify eligibility after
        acquiring row locks.
        """
        stmt = (
            select(Order.id)
            .join(DispatchJob, DispatchJob.order_id == Order.id)
            .where(
                Order.restaurant_id == restaurant_id,
                Order.status == OrderStatus.READY,
                Order.payment_status == PaymentStatus.PAID,
                Order.assigned_rider_id.is_(None),
                DispatchJob.status == DispatchJobStatus.MISSING_RESTAURANT_LOCATION,
            )
            .order_by(Order.id.asc())
        )
        result = await self._session.execute(stmt)
        return list(result.scalars().all())


class OfferRepository:
    """Encapsulates queries and atomic writes for `rider_offers`."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, offer_id: UUID) -> RiderOffer | None:
        """Fetch an offer without locking (used to resolve `order_id` before lock order)."""
        stmt = select(RiderOffer).where(RiderOffer.id == offer_id)
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_routing_fields(self, offer_id: UUID) -> tuple[UUID, UUID] | None:
        """Fetch `(order_id, rider_id)` scalars without polluting the ORM identity map."""
        stmt = select(RiderOffer.order_id, RiderOffer.rider_id).where(
            RiderOffer.id == offer_id
        )
        result = await self._session.execute(stmt)
        row = result.one_or_none()
        if row is None:
            return None
        return row[0], row[1]

    async def get_by_id_for_update(self, offer_id: UUID) -> RiderOffer | None:
        """Fetch and lock an offer row `FOR UPDATE`, refreshing any identity-map entry."""
        stmt = (
            select(RiderOffer)
            .where(RiderOffer.id == offer_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_pending_for_order_for_update(self, order_id: UUID) -> RiderOffer | None:
        """Fetch and lock the active PENDING offer for an order, if any."""
        stmt = (
            select(RiderOffer)
            .where(
                RiderOffer.order_id == order_id,
                RiderOffer.status == OfferStatus.PENDING,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def list_offered_rider_ids_for_order(self, order_id: UUID) -> set[UUID]:
        """Return all rider IDs that have already received an offer for `order_id`."""
        stmt = select(RiderOffer.rider_id).where(RiderOffer.order_id == order_id)
        result = await self._session.execute(stmt)
        return set(result.scalars().all())

    async def count_pending_offers_by_riders(
        self,
        rider_ids: list[UUID],
        *,
        now: datetime,
    ) -> dict[UUID, int]:
        """Batch-count unexpired PENDING offers per rider for fair load-aware selection."""
        if not rider_ids:
            return {}
        stmt = (
            select(RiderOffer.rider_id, func.count(RiderOffer.id))
            .where(
                RiderOffer.rider_id.in_(rider_ids),
                RiderOffer.status == OfferStatus.PENDING,
                RiderOffer.expires_at > now,
            )
            .group_by(RiderOffer.rider_id)
        )
        result = await self._session.execute(stmt)
        return {
            rider_id: int(count)
            for rider_id, count in result.all()
            if rider_id is not None
        }

    async def list_for_rider(
        self,
        rider_id: UUID,
        *,
        limit: int = 100,
        offset: int = 0,
    ) -> list[RiderOffer]:
        """Return bounded offers for one rider ordered newest first."""
        stmt = (
            select(RiderOffer)
            .where(RiderOffer.rider_id == rider_id)
            .order_by(RiderOffer.created_at.desc())
            .offset(max(0, offset))
            .limit(max(1, min(limit, 200)))
        )
        result = await self._session.execute(stmt)
        return list(result.scalars().all())

    async def list_expired_pending_order_ids(
        self,
        *,
        now: datetime,
        limit: int = 50,
        order_ids: frozenset[UUID] | None = None,
    ) -> list[UUID]:
        """Return distinct order IDs having expired PENDING offers."""
        if order_ids is not None and not order_ids:
            return []
        stmt = select(RiderOffer.order_id).where(
            RiderOffer.status == OfferStatus.PENDING,
            RiderOffer.expires_at <= now,
        )
        if order_ids is not None:
            stmt = stmt.where(RiderOffer.order_id.in_(order_ids))
        stmt = stmt.distinct().limit(limit)
        result = await self._session.execute(stmt)
        return list(result.scalars().all())

    async def create_offer(
        self,
        *,
        dispatch_job_id: UUID,
        order_id: UUID,
        rider_id: UUID,
        distance_km: Decimal,
        expires_at: datetime,
    ) -> RiderOffer:
        """Persist a new PENDING rider offer and flush within the active transaction."""
        offer = RiderOffer(
            id=uuid4(),
            dispatch_job_id=dispatch_job_id,
            order_id=order_id,
            rider_id=rider_id,
            status=OfferStatus.PENDING,
            distance_km=distance_km,
            expires_at=expires_at,
        )
        self._session.add(offer)
        await self._session.flush()
        await self._session.refresh(offer)
        return offer

    async def cancel_pending_offers_for_order(
        self,
        *,
        order_id: UUID,
        now: datetime,
        exclude_offer_id: UUID | None = None,
    ) -> int:
        """Cancel all PENDING offers for an order (optionally excluding the accepted offer)."""
        stmt = (
            update(RiderOffer)
            .where(
                RiderOffer.order_id == order_id,
                RiderOffer.status == OfferStatus.PENDING,
            )
            .values(status=OfferStatus.CANCELLED, responded_at=now)
        )
        if exclude_offer_id is not None:
            stmt = stmt.where(RiderOffer.id != exclude_offer_id)
        result = await self._session.execute(stmt)
        return int(result.rowcount or 0)
