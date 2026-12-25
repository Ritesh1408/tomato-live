"""Async persistence repository for Orders with race-safe idempotent creation."""

from decimal import Decimal
from uuid import UUID, uuid4

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.order import Order, OrderStatus, PaymentStatus


class OrderRepository:
    """Encapsulates SQLAlchemy queries and atomic writes for `orders`."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, order_id: UUID) -> Order | None:
        """Fetch an order by primary key UUID."""
        stmt = select(Order).where(Order.id == order_id)
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_by_id_for_update(self, order_id: UUID) -> Order | None:
        """Fetch an order with a `FOR NO KEY UPDATE` lock for atomic transitions.

        Uses `FOR NO KEY UPDATE` (never modifying `orders.id`) so PostgreSQL still
        serializes all order mutations while allowing child `route_stops` FK checks
        during concurrent route resequencing without deadlocking.
        """
        stmt = (
            select(Order)
            .where(Order.id == order_id)
            .suffix_with("FOR NO KEY UPDATE")
            .execution_options(populate_existing=True)
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_by_customer_and_idempotency_key(
        self,
        customer_id: UUID,
        idempotency_key: str,
    ) -> Order | None:
        """Fetch an existing order matching `(customer_id, idempotency_key)`."""
        stmt = select(Order).where(
            Order.customer_id == customer_id,
            Order.idempotency_key == idempotency_key,
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def insert_order_idempotent(
        self,
        *,
        customer_id: UUID,
        restaurant_id: UUID,
        total: Decimal,
        currency: str,
        delivery_address: str,
        delivery_latitude: Decimal,
        delivery_longitude: Decimal,
        idempotency_key: str,
        request_fingerprint: str,
    ) -> Order | None:
        """Atomically insert an unpaid `PLACED` order or return None on idempotency conflict."""
        stmt = (
            pg_insert(Order)
            .values(
                id=uuid4(),
                customer_id=customer_id,
                restaurant_id=restaurant_id,
                status=OrderStatus.PLACED,
                total=total,
                currency=currency,
                payment_status=PaymentStatus.UNPAID,
                delivery_address=delivery_address,
                delivery_latitude=delivery_latitude,
                delivery_longitude=delivery_longitude,
                idempotency_key=idempotency_key,
                request_fingerprint=request_fingerprint,
            )
            .on_conflict_do_nothing(
                index_elements=["customer_id", "idempotency_key"],
            )
            .returning(Order)
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def flush_and_refresh(self, order: Order) -> Order:
        """Flush pending ORM mutations and refresh database-generated columns."""
        await self._session.flush()
        await self._session.refresh(order)
        return order

    async def count_active_assignments_for_rider(self, rider_id: UUID) -> int:
        """Count active assigned orders (`READY` or `PICKED_UP`) for one rider."""
        stmt = select(func.count(Order.id)).where(
            Order.assigned_rider_id == rider_id,
            Order.status.in_((OrderStatus.READY, OrderStatus.PICKED_UP)),
        )
        result = await self._session.execute(stmt)
        return int(result.scalar_one())

    async def count_active_assignments_by_riders(
        self,
        rider_ids: list[UUID],
    ) -> dict[UUID, int]:
        """Batch-count active assigned orders (`READY` or `PICKED_UP`) per rider."""
        if not rider_ids:
            return {}
        stmt = (
            select(Order.assigned_rider_id, func.count(Order.id))
            .where(
                Order.assigned_rider_id.in_(rider_ids),
                Order.status.in_((OrderStatus.READY, OrderStatus.PICKED_UP)),
            )
            .group_by(Order.assigned_rider_id)
        )
        result = await self._session.execute(stmt)
        return {
            rider_id: int(count)
            for rider_id, count in result.all()
            if rider_id is not None
        }

    async def list_active_orders_for_rider(self, rider_id: UUID) -> list[Order]:
        """Return active assigned orders (`READY` or `PICKED_UP`) for a rider."""
        stmt = (
            select(Order)
            .where(
                Order.assigned_rider_id == rider_id,
                Order.status.in_((OrderStatus.READY, OrderStatus.PICKED_UP)),
            )
            .order_by(Order.created_at.asc())
            .execution_options(populate_existing=True)
        )
        result = await self._session.execute(stmt)
        return list(result.scalars().all())

    async def list_active_orders_by_riders(
        self,
        rider_ids: list[UUID],
    ) -> dict[UUID, list[Order]]:
        """Batch-fetch active assigned orders (`READY` or `PICKED_UP`) keyed by rider_id."""
        if not rider_ids:
            return {}
        stmt = (
            select(Order)
            .where(
                Order.assigned_rider_id.in_(rider_ids),
                Order.status.in_((OrderStatus.READY, OrderStatus.PICKED_UP)),
            )
            .order_by(Order.created_at.asc())
        )
        result = await self._session.execute(stmt)
        grouped: dict[UUID, list[Order]] = {}
        for order in result.scalars().all():
            if order.assigned_rider_id is not None:
                grouped.setdefault(order.assigned_rider_id, []).append(order)
        return grouped

    async def list_by_ids(self, order_ids: list[UUID]) -> list[Order]:
        """Batch-fetch orders by primary key UUIDs."""
        if not order_ids:
            return []
        stmt = select(Order).where(Order.id.in_(order_ids))
        result = await self._session.execute(stmt)
        return list(result.scalars().all())

    async def list_recent_for_customer(
        self,
        customer_id: UUID,
        *,
        limit: int = 5,
    ) -> list[Order]:
        """Return a customer's most recent orders scoped strictly by `customer_id`."""
        stmt = (
            select(Order)
            .where(Order.customer_id == customer_id)
            .order_by(Order.created_at.desc())
            .limit(limit)
        )
        result = await self._session.execute(stmt)
        return list(result.scalars().all())

    async def get_by_id_for_customer(
        self,
        order_id: UUID,
        customer_id: UUID,
    ) -> Order | None:
        """Fetch an order enforcing customer ownership directly in the SQL predicate."""
        stmt = select(Order).where(
            Order.id == order_id,
            Order.customer_id == customer_id,
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()
