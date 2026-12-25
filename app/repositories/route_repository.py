"""Async PostgreSQL repository for persistent delivery routes and ordered stops."""

from datetime import datetime
from decimal import Decimal
from uuid import UUID, uuid4

from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.route import (
    DeliveryRoute,
    RouteOriginMode,
    RouteStatus,
    RouteStop,
    StopStatus,
    StopType,
)
from app.services.route_batching import PlannedStop

_COORD_QUANT = Decimal("0.000001")
_TEMP_SEQ_OFFSET = 1000


class RouteRepository:
    """Encapsulates locking, creation, resequencing, and lifecycle updates for routes."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_active_route_for_rider_for_update(
        self,
        rider_id: UUID,
    ) -> tuple[DeliveryRoute, list[RouteStop]] | None:
        """Lock a rider's ACTIVE route and its stops in `delivery_routes -> route_stops` order."""
        route_stmt = (
            select(DeliveryRoute)
            .where(
                DeliveryRoute.rider_id == rider_id,
                DeliveryRoute.status == RouteStatus.ACTIVE,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        route = (await self._session.execute(route_stmt)).scalar_one_or_none()
        if route is None:
            return None
        stops = await self._list_stops_for_route_for_update(route.id)
        return route, stops

    async def get_active_route_for_order_for_update(
        self,
        order_id: UUID,
    ) -> tuple[DeliveryRoute, list[RouteStop]] | None:
        """Resolve `route_id` without locking, then lock `delivery_routes -> route_stops`."""
        rid_stmt = (
            select(RouteStop.route_id)
            .join(DeliveryRoute, DeliveryRoute.id == RouteStop.route_id)
            .where(
                RouteStop.order_id == order_id,
                DeliveryRoute.status == RouteStatus.ACTIVE,
            )
            .limit(1)
        )
        route_id = (await self._session.execute(rid_stmt)).scalar_one_or_none()
        if route_id is None:
            return None

        route_stmt = (
            select(DeliveryRoute)
            .where(
                DeliveryRoute.id == route_id,
                DeliveryRoute.status == RouteStatus.ACTIVE,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        route = (await self._session.execute(route_stmt)).scalar_one_or_none()
        if route is None:
            return None
        stops = await self._list_stops_for_route_for_update(route.id)
        return route, stops

    async def _list_stops_for_route_for_update(self, route_id: UUID) -> list[RouteStop]:
        stmt = (
            select(RouteStop)
            .where(RouteStop.route_id == route_id)
            .order_by(RouteStop.sequence.asc())
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def get_pending_stops_for_order(self, order_id: UUID) -> list[RouteStop]:
        """Return ordered PENDING stops for the active route containing `order_id`."""
        rid_stmt = (
            select(RouteStop.route_id)
            .join(DeliveryRoute, DeliveryRoute.id == RouteStop.route_id)
            .where(
                RouteStop.order_id == order_id,
                DeliveryRoute.status == RouteStatus.ACTIVE,
            )
            .limit(1)
        )
        route_id = (await self._session.execute(rid_stmt)).scalar_one_or_none()
        if route_id is None:
            return []
        stmt = (
            select(RouteStop)
            .where(
                RouteStop.route_id == route_id,
                RouteStop.status == StopStatus.PENDING,
            )
            .order_by(RouteStop.sequence.asc())
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def get_pending_stops_for_rider(self, rider_id: UUID) -> list[RouteStop]:
        """Return ordered PENDING stops for a rider's active route in one query."""
        stmt = (
            select(RouteStop)
            .join(DeliveryRoute, DeliveryRoute.id == RouteStop.route_id)
            .where(
                DeliveryRoute.rider_id == rider_id,
                DeliveryRoute.status == RouteStatus.ACTIVE,
                RouteStop.status == StopStatus.PENDING,
            )
            .order_by(RouteStop.sequence.asc())
        )
        return list((await self._session.execute(stmt)).scalars().all())

    async def get_completed_pickup_times_by_orders(
        self,
        order_ids: list[UUID],
    ) -> dict[UUID, datetime]:
        """Batch-fetch completed PICKUP timestamps for active orders."""
        if not order_ids:
            return {}
        stmt = select(RouteStop.order_id, RouteStop.completed_at).where(
            RouteStop.order_id.in_(order_ids),
            RouteStop.stop_type == StopType.PICKUP,
            RouteStop.status == StopStatus.COMPLETED,
            RouteStop.completed_at.is_not(None),
        )
        result = await self._session.execute(stmt)
        return {
            order_id: completed_at
            for order_id, completed_at in result.all()
            if completed_at is not None
        }

    async def get_distinct_order_counts_by_active_rider_ids(
        self,
        rider_ids: list[UUID],
    ) -> dict[UUID, int]:
        """Count distinct active or delivered (non-cancelled) orders on each rider's ACTIVE route."""
        if not rider_ids:
            return {}
        stmt = (
            select(DeliveryRoute.rider_id, func.count(func.distinct(RouteStop.order_id)))
            .join(RouteStop, RouteStop.route_id == DeliveryRoute.id)
            .where(
                DeliveryRoute.rider_id.in_(rider_ids),
                DeliveryRoute.status == RouteStatus.ACTIVE,
                or_(
                    RouteStop.status == StopStatus.PENDING,
                    and_(
                        RouteStop.stop_type == StopType.DROPOFF,
                        RouteStop.status == StopStatus.COMPLETED,
                    ),
                ),
            )
            .group_by(DeliveryRoute.rider_id)
        )
        result = await self._session.execute(stmt)
        return {rider_id: int(count) for rider_id, count in result.all()}

    async def create_route_with_stops(
        self,
        *,
        rider_id: UUID,
        origin_mode: RouteOriginMode,
        stops: list[PlannedStop],
    ) -> DeliveryRoute:
        """Persist a new ACTIVE route and all its initial stops in one transaction."""
        route = DeliveryRoute(
            id=uuid4(),
            rider_id=rider_id,
            status=RouteStatus.ACTIVE,
            origin_mode=origin_mode,
        )
        self._session.add(route)
        await self._session.flush()
        for idx, planned in enumerate(stops, start=1):
            self._session.add(
                RouteStop(
                    id=uuid4(),
                    route_id=route.id,
                    order_id=planned.order_id,
                    stop_type=planned.stop_type,
                    sequence=idx,
                    status=StopStatus.PENDING,
                    latitude=Decimal(str(planned.latitude)).quantize(_COORD_QUANT),
                    longitude=Decimal(str(planned.longitude)).quantize(_COORD_QUANT),
                )
            )
        await self._session.flush()
        return route

    async def add_order_stops_and_resequence(
        self,
        *,
        route: DeliveryRoute,
        existing_stops: list[RouteStop],
        candidate_order_id: UUID,
        planned_pending_stops: list[PlannedStop],
    ) -> list[RouteStop]:
        """Promote `route` to BATCHED, append candidate stops, and resequence PENDING stops safely."""
        route.origin_mode = RouteOriginMode.BATCHED
        fixed_stops = [s for s in existing_stops if s.status != StopStatus.PENDING]
        pending_existing = [s for s in existing_stops if s.status == StopStatus.PENDING]

        # Shift pending sequences upward before writing final contiguous values to satisfy unique index.
        max_seq = max((s.sequence for s in existing_stops), default=0)
        offset = max_seq + _TEMP_SEQ_OFFSET
        for idx, stop in enumerate(pending_existing, start=1):
            stop.sequence = offset + idx
        await self._session.flush()

        pending_by_key: dict[tuple[UUID, StopType], RouteStop] = {
            (stop.order_id, stop.stop_type): stop for stop in pending_existing
        }

        next_temp_seq = offset + len(pending_existing) + 1
        for planned in planned_pending_stops:
            if planned.order_id != candidate_order_id:
                continue
            key = (planned.order_id, planned.stop_type)
            if key in pending_by_key:
                continue
            new_stop = RouteStop(
                id=uuid4(),
                route_id=route.id,
                order_id=planned.order_id,
                stop_type=planned.stop_type,
                sequence=next_temp_seq,
                status=StopStatus.PENDING,
                latitude=Decimal(str(planned.latitude)).quantize(_COORD_QUANT),
                longitude=Decimal(str(planned.longitude)).quantize(_COORD_QUANT),
            )
            self._session.add(new_stop)
            pending_by_key[key] = new_stop
            next_temp_seq += 1
        await self._session.flush()

        # Assign final contiguous sequence numbers starting strictly after completed/cancelled stops.
        start_seq = max((s.sequence for s in fixed_stops), default=0) + 1
        ordered_pending: list[RouteStop] = []
        used_keys: set[tuple[UUID, StopType]] = set()
        for offset_idx, planned in enumerate(planned_pending_stops):
            key = (planned.order_id, planned.stop_type)
            stop = pending_by_key.get(key)
            if stop is None or key in used_keys:
                continue
            stop.sequence = start_seq + offset_idx
            ordered_pending.append(stop)
            used_keys.add(key)

        await self._session.flush()
        return ordered_pending

    async def mark_stop_completed(
        self,
        *,
        route: DeliveryRoute,
        stops: list[RouteStop],
        order_id: UUID,
        stop_type: StopType,
        now: datetime,
    ) -> tuple[DeliveryRoute, list[UUID]]:
        """Complete one stop, close the route when no PENDING stops remain, and return sibling IDs."""
        for stop in stops:
            if (
                stop.order_id == order_id
                and stop.stop_type == stop_type
                and stop.status == StopStatus.PENDING
            ):
                stop.status = StopStatus.COMPLETED
                stop.completed_at = now
                break

        remaining_pending = [s for s in stops if s.status == StopStatus.PENDING]
        surviving_order_ids = list({s.order_id for s in remaining_pending if s.order_id != order_id})

        if not remaining_pending:
            route.status = RouteStatus.COMPLETED
            route.completed_at = now

        await self._session.flush()
        return route, surviving_order_ids

    async def cancel_order_stops(
        self,
        *,
        route: DeliveryRoute,
        stops: list[RouteStop],
        order_id: UUID,
        now: datetime,
    ) -> tuple[DeliveryRoute, list[UUID]]:
        """Cancel PENDING stops for `order_id`, preserve sibling order(s), and reconcile route."""
        for stop in stops:
            if stop.order_id == order_id and stop.status == StopStatus.PENDING:
                stop.status = StopStatus.CANCELLED
                stop.completed_at = now

        remaining_pending = [s for s in stops if s.status == StopStatus.PENDING]
        surviving_order_ids = list({s.order_id for s in remaining_pending if s.order_id != order_id})

        if not remaining_pending:
            has_other_completed_dropoff = any(
                s.order_id != order_id
                and s.stop_type == StopType.DROPOFF
                and s.status == StopStatus.COMPLETED
                for s in stops
            )
            route.status = (
                RouteStatus.COMPLETED if has_other_completed_dropoff else RouteStatus.CANCELLED
            )
            route.completed_at = now
        elif len({s.order_id for s in remaining_pending}) == 1:
            route.origin_mode = RouteOriginMode.SINGLE

        await self._session.flush()
        return route, surviving_order_ids
