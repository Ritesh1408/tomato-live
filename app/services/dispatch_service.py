"""Asynchronous rider dispatch, offer expiration, and race-safe offer acceptance service."""

from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
import logging
from uuid import UUID

from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.errors import ConflictError, ForbiddenError, NotFoundError
from app.core.config import Settings
from app.models.dispatch import DispatchJobStatus, OfferStatus, RiderOffer
from app.models.order import Order, OrderStatus, PaymentStatus
from app.models.restaurant_profile import RestaurantProfile
from app.models.route import RouteOriginMode, StopStatus, StopType
from app.models.user import User, UserRole
from app.repositories.dispatch_queue import DispatchQueue
from app.repositories.dispatch_repository import DispatchRepository, OfferRepository
from app.repositories.order_repository import OrderRepository
from app.repositories.restaurant_repository import RestaurantRepository
from app.repositories.rider_location_repository import RiderLocationRepository
from app.repositories.rider_repository import RiderRepository
from app.repositories.route_repository import RouteRepository
from app.schemas.dispatch import AcceptOfferResponse, RiderOfferResponse
from app.schemas.tracking import TrackingEventName
from app.services.eta_service import RouteStopPoint
from app.services.route_batching import (
    BatchOrderCandidate,
    evaluate_batch_compatibility,
    max_batch_size,
    plan_solo_route_stops,
)
from app.services.surge_service import (
    SurgeDecision,
    SurgeLevel,
    SurgeService,
    compute_fair_distance_km,
    compute_order_dispatch_priority,
    grid_cell_id,
)
from app.services.tracking_service import OrderTrackingPublisher

logger = logging.getLogger(__name__)

_DIST_QUANT = Decimal("0.001")


@dataclass(frozen=True, slots=True)
class DispatchOutcome:
    """Structured result returned by `DispatchService.process_dispatch_job`."""

    result: str
    order_id: UUID
    offer_id: UUID | None = None
    rider_id: UUID | None = None


class DispatchService:
    """Coordinates durable dispatch, rider selection, expiry sweeps, and offer acceptance.

    Global deadlock-free lock acquisition order:
        `orders` -> `rider_profiles` -> `dispatch_jobs` -> `rider_offers` -> `delivery_routes`
    """

    def __init__(
        self,
        *,
        session: AsyncSession,
        orders: OrderRepository,
        riders: RiderRepository,
        restaurants: RestaurantRepository,
        locations: RiderLocationRepository,
        dispatch_jobs: DispatchRepository,
        offers: OfferRepository,
        queue: DispatchQueue | None,
        settings: Settings,
        tracking_publisher: OrderTrackingPublisher | None = None,
        surge_service: SurgeService | None = None,
        routes: RouteRepository | None = None,
    ) -> None:
        self._session = session
        self._orders = orders
        self._riders = riders
        self._restaurants = restaurants
        self._locations = locations
        self._dispatch_jobs = dispatch_jobs
        self._offers = offers
        self._queue = queue
        self._settings = settings
        self._tracking_publisher = tracking_publisher
        self._surge = surge_service
        self._routes = routes

    async def process_dispatch_job(self, *, order_id: UUID) -> DispatchOutcome:
        """Process one dispatch cycle for `order_id` idempotently under row locks."""
        order = await self._orders.get_by_id_for_update(order_id)
        if order is None:
            await self._session.rollback()
            return DispatchOutcome(result="order_missing", order_id=order_id)

        order_status = order.status
        payment_status = order.payment_status
        assigned_rider_id = order.assigned_rider_id
        restaurant_id = order.restaurant_id

        job = await self._dispatch_jobs.get_by_order_id_for_update(order_id)
        if job is None:
            await self._session.rollback()
            return DispatchOutcome(result="job_missing", order_id=order_id)

        db_now = await self._dispatch_jobs.db_now()

        if order_status != OrderStatus.READY or payment_status != PaymentStatus.PAID:
            await self._offers.cancel_pending_offers_for_order(order_id=order_id, now=db_now)
            job.status = (
                DispatchJobStatus.ASSIGNED
                if assigned_rider_id is not None
                else DispatchJobStatus.CANCELLED
            )
            job.last_error = f"ORDER_{order_status.value}"
            await self._session.commit()
            return DispatchOutcome(result="order_ineligible", order_id=order_id)

        if assigned_rider_id is not None:
            await self._offers.cancel_pending_offers_for_order(order_id=order_id, now=db_now)
            job.status = DispatchJobStatus.ASSIGNED
            job.last_error = None
            await self._session.commit()
            return DispatchOutcome(
                result="already_assigned",
                order_id=order_id,
                rider_id=assigned_rider_id,
            )

        if job.status in {
            DispatchJobStatus.ASSIGNED,
            DispatchJobStatus.CANCELLED,
            DispatchJobStatus.NO_RIDER_AVAILABLE,
            DispatchJobStatus.MISSING_RESTAURANT_LOCATION,
        }:
            await self._session.commit()
            return DispatchOutcome(result=f"terminal_{job.status.value.lower()}", order_id=order_id)

        pending_offer = await self._offers.get_pending_for_order_for_update(order_id)
        if pending_offer is not None:
            if pending_offer.expires_at > db_now:
                job.status = DispatchJobStatus.AWAITING_OFFER
                job.next_run_at = pending_offer.expires_at
                offer_id = pending_offer.id
                rider_id = pending_offer.rider_id
                await self._session.commit()
                return DispatchOutcome(
                    result="awaiting_offer",
                    order_id=order_id,
                    offer_id=offer_id,
                    rider_id=rider_id,
                )
            expired_offer_id = pending_offer.id
            expired_rider_id = pending_offer.rider_id
            pending_offer.status = OfferStatus.EXPIRED
            pending_offer.responded_at = db_now
            await self._session.flush()
            logger.info(
                "rider_offer_expired offer_id=%s order_id=%s rider_id=%s",
                expired_offer_id,
                order_id,
                expired_rider_id,
            )

        # Resolve the restaurant's pickup coordinates; never fall back to delivery coordinates.
        restaurant_profile = await self._restaurants.get_active_profile_by_user_id(
            restaurant_id
        )
        if (
            restaurant_profile is None
            or restaurant_profile.pickup_latitude is None
            or restaurant_profile.pickup_longitude is None
        ):
            await self._offers.cancel_pending_offers_for_order(order_id=order_id, now=db_now)
            job.status = DispatchJobStatus.MISSING_RESTAURANT_LOCATION
            job.last_error = "RESTAURANT_LOCATION_MISSING"
            await self._session.commit()
            logger.warning(
                "dispatch_missing_restaurant_location order_id=%s restaurant_id=%s",
                order_id,
                restaurant_id,
            )
            return DispatchOutcome(
                result="missing_restaurant_location",
                order_id=order_id,
            )

        origin_lat = float(restaurant_profile.pickup_latitude)
        origin_lng = float(restaurant_profile.pickup_longitude)
        batching_enabled = self._settings.route_batching_enabled and self._routes is not None
        candidate_order = (
            self._to_batch_candidate(order=order, restaurant_profile=restaurant_profile)
            if batching_enabled
            else None
        )

        if not self._locations.is_configured:
            return await self._schedule_retry_or_fail(
                job=job,
                db_now=db_now,
                reason="REDIS_UNCONFIGURED",
            )

        if self._surge is not None:
            surge_decision = await self._surge.resolve_decision(
                lat=origin_lat,
                lng=origin_lng,
                now_epoch=db_now.timestamp(),
            )
        else:
            surge_decision = SurgeDecision(
                cell_id="-",
                level=SurgeLevel.NORMAL,
                demand=None,
                supply=None,
                ratio=None,
                multiplier=1.0,
                effective_radius_km=self._settings.dispatch_radius_km,
                ranking_mode="baseline",
                fallback_reason="flag_disabled",
            )

        offered_rider_ids = await self._offers.list_offered_rider_ids_for_order(order_id)
        selected = None
        selected_rank: tuple[int, int, float, float, str] | None = None
        fallback_selected = None
        fallback_rank: tuple[int, int, float, float, str] | None = None
        candidate_count = 0
        use_surge_ranking = (
            surge_decision.ranking_mode == "surge_fair" and self._surge is not None
        )

        # Expand Redis 5.0 GEORADIUS rings to avoid hiding eligible riders behind closer ineligible ones.
        try:
            async for batch in self._locations.iter_nearby_fresh_rider_batches(
                lat=origin_lat,
                lng=origin_lng,
                radius_km=surge_decision.effective_radius_km,
                now_epoch=db_now.timestamp(),
                freshness_seconds=self._settings.rider_location_freshness_seconds,
            ):
                remaining_ids = [
                    c.rider_id for c in batch if c.rider_id not in offered_rider_ids
                ]
                if not remaining_ids:
                    continue

                profiles = await self._riders.get_available_active_profiles(remaining_ids)
                if not profiles:
                    continue
                profile_ids = list(profiles.keys())
                active_counts = await self._orders.count_active_assignments_by_riders(
                    profile_ids
                )
                pending_counts = await self._offers.count_pending_offers_by_riders(
                    profile_ids,
                    now=db_now,
                )
                active_orders_by_rider: dict[UUID, list[Order]] = {}
                active_rest_profiles: dict[UUID, RestaurantProfile] = {}
                active_pickup_times = {}
                active_route_order_counts: dict[UUID, int] = {}
                if batching_enabled and self._routes is not None:
                    busy_ids = [
                        rid for rid in profile_ids if active_counts.get(rid, 0) >= 1
                    ]
                    if busy_ids:
                        active_orders_by_rider = await self._orders.list_active_orders_by_riders(
                            busy_ids
                        )
                        active_route_order_counts = (
                            await self._routes.get_distinct_order_counts_by_active_rider_ids(
                                busy_ids
                            )
                        )
                        active_order_ids = [
                            o.id for rows in active_orders_by_rider.values() for o in rows
                        ]
                        active_rest_ids = list(
                            {o.restaurant_id for rows in active_orders_by_rider.values() for o in rows}
                        )
                        active_rest_profiles = await self._restaurants.get_profiles_by_user_ids(
                            active_rest_ids
                        )
                        active_pickup_times = await self._routes.get_completed_pickup_times_by_orders(
                            active_order_ids
                        )
                last_offered_epochs = (
                    await self._surge.get_last_offered_epochs(profile_ids)
                    if use_surge_ranking and self._surge is not None
                    else {}
                )

                for candidate in batch:
                    if candidate.rider_id in offered_rider_ids:
                        continue
                    profile = profiles.get(candidate.rider_id)
                    if profile is None:
                        continue
                    active_count = active_counts.get(candidate.rider_id, 0)
                    effective_cap = (
                        max_batch_size(profile.capacity, self._settings.route_max_orders)
                        if batching_enabled
                        else profile.capacity
                    )
                    if active_count >= effective_cap:
                        continue

                    same_rest_penalty = 0
                    if batching_enabled and active_count >= 1 and candidate_order is not None:
                        if active_route_order_counts.get(candidate.rider_id, 0) >= effective_cap:
                            continue
                        existing_models = active_orders_by_rider.get(candidate.rider_id, [])
                        existing_candidates = [
                            self._to_batch_candidate(
                                order=ex_order,
                                restaurant_profile=active_rest_profiles.get(ex_order.restaurant_id),
                                picked_up_at=active_pickup_times.get(ex_order.id)
                                or (ex_order.updated_at if ex_order.status == OrderStatus.PICKED_UP else None),
                            )
                            for ex_order in existing_models
                        ]
                        compat = evaluate_batch_compatibility(
                            existing_orders=existing_candidates,
                            candidate=candidate_order,
                            rider_capacity=profile.capacity,
                            now=db_now,
                            rider_lat=candidate.lat,
                            rider_lng=candidate.lng,
                            max_orders=self._settings.route_max_orders,
                            max_pickup_distance_km=self._settings.route_max_pickup_distance_km,
                            max_detour_km=self._settings.route_max_detour_km,
                            max_detour_minutes=self._settings.route_max_detour_minutes,
                            max_dropoff_separation_km=self._settings.route_max_dropoff_separation_km,
                            max_picked_up_age_seconds=self._settings.route_max_picked_up_age_seconds,
                            avg_speed_kmh=self._settings.eta_avg_speed_kmh,
                            intermediate_dwell_minutes=self._settings.route_intermediate_dwell_minutes,
                        )
                        if not compat.compatible:
                            continue
                        same_rest_penalty = 0 if compat.same_restaurant else 1

                    candidate_count += 1
                    total_load = active_count + pending_counts.get(candidate.rider_id, 0)
                    fair_distance = (
                        compute_fair_distance_km(
                            distance_km=candidate.distance_km,
                            last_offered_epoch=last_offered_epochs.get(candidate.rider_id),
                            now_epoch=db_now.timestamp(),
                            bonus_km_per_min=self._settings.surge_idle_bonus_km_per_min,
                            bonus_cap_km=self._settings.surge_idle_bonus_cap_km,
                        )
                        if use_surge_ranking
                        else candidate.distance_km
                    )
                    rank = (
                        total_load,
                        same_rest_penalty,
                        fair_distance,
                        candidate.distance_km,
                        str(candidate.rider_id),
                    )
                    if total_load < effective_cap:
                        if selected_rank is None or rank < selected_rank:
                            selected = candidate
                            selected_rank = rank
                    elif fallback_rank is None or rank < fallback_rank:
                        fallback_selected = candidate
                        fallback_rank = rank
                if selected is not None:
                    break
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "dispatch_geo_query_failed order_id=%s error_type=%s surge_level=%s "
                "effective_radius_km=%s fallback_reason=%s ranking_mode=%s",
                order_id,
                type(exc).__name__,
                surge_decision.level.value,
                surge_decision.effective_radius_km,
                surge_decision.fallback_reason,
                surge_decision.ranking_mode,
            )
            return await self._schedule_retry_or_fail(
                job=job,
                db_now=db_now,
                reason="LOCATION_STORE_UNAVAILABLE",
            )

        if selected is None:
            selected = fallback_selected

        if selected is None:
            logger.info(
                "dispatch_no_eligible_riders order_id=%s surge_level=%s demand=%s supply=%s "
                "effective_radius_km=%s candidate_count=%s fallback_reason=%s ranking_mode=%s",
                order_id,
                surge_decision.level.value,
                surge_decision.demand,
                surge_decision.supply,
                surge_decision.effective_radius_km,
                candidate_count,
                surge_decision.fallback_reason,
                surge_decision.ranking_mode,
            )
            return await self._schedule_retry_or_fail(
                job=job,
                db_now=db_now,
                reason="NO_ELIGIBLE_RIDERS",
            )

        expires_at = db_now + timedelta(
            seconds=self._settings.dispatch_offer_timeout_seconds
        )
        offer = await self._offers.create_offer(
            dispatch_job_id=job.id,
            order_id=order_id,
            rider_id=selected.rider_id,
            distance_km=Decimal(str(selected.distance_km)).quantize(_DIST_QUANT),
            expires_at=expires_at,
        )
        job.status = DispatchJobStatus.AWAITING_OFFER
        job.next_run_at = expires_at
        job.last_error = None
        job.attempt_count += 1
        offer_id = offer.id
        selected_rider_id = selected.rider_id
        selected_distance = offer.distance_km
        await self._session.commit()

        # Update fairness timestamp only after offer commits; Redis failure never fails offer persistence.
        if self._surge is not None and self._surge.is_enabled:
            await self._surge.record_rider_offered(
                rider_id=selected_rider_id,
                offered_at=db_now,
            )

        logger.info(
            "rider_offer_created offer_id=%s order_id=%s rider_id=%s distance_km=%s "
            "surge_level=%s demand=%s supply=%s effective_radius_km=%s "
            "candidate_count=%s fallback_reason=%s ranking_mode=%s",
            offer_id,
            order_id,
            selected_rider_id,
            selected_distance,
            surge_decision.level.value,
            surge_decision.demand,
            surge_decision.supply,
            surge_decision.effective_radius_km,
            candidate_count,
            surge_decision.fallback_reason,
            surge_decision.ranking_mode,
        )
        return DispatchOutcome(
            result="offer_created",
            order_id=order_id,
            offer_id=offer_id,
            rider_id=selected_rider_id,
        )

    async def _schedule_retry_or_fail(
        self,
        *,
        job: object,
        db_now: object,
        reason: str,
    ) -> DispatchOutcome:
        """Apply bounded backoff retry or transition job to terminal NO_RIDER_AVAILABLE."""
        order_id: UUID = job.order_id  # type: ignore[attr-defined]
        job.attempt_count += 1  # type: ignore[attr-defined]
        job.last_error = reason  # type: ignore[attr-defined]

        if job.attempt_count >= job.max_attempts:  # type: ignore[attr-defined]
            job.status = DispatchJobStatus.NO_RIDER_AVAILABLE  # type: ignore[attr-defined]
            await self._session.commit()
            logger.warning(
                "dispatch_job_exhausted order_id=%s attempts=%s reason=%s",
                order_id,
                job.attempt_count,  # type: ignore[attr-defined]
                reason,
            )
            return DispatchOutcome(result="no_rider_terminal", order_id=order_id)

        backoff_seconds = min(30, 2 ** min(job.attempt_count, 5))  # type: ignore[attr-defined]
        job.status = DispatchJobStatus.PENDING  # type: ignore[attr-defined]
        job.published_at = None  # type: ignore[attr-defined]
        job.next_run_at = db_now + timedelta(seconds=backoff_seconds)  # type: ignore[operator]
        await self._session.commit()
        logger.info(
            "dispatch_job_retry_scheduled order_id=%s attempts=%s backoff_s=%s reason=%s",
            order_id,
            job.attempt_count,  # type: ignore[attr-defined]
            backoff_seconds,
            reason,
        )
        return DispatchOutcome(result="retry_scheduled", order_id=order_id)

    async def relay_pending_jobs(
        self,
        *,
        limit: int = 20,
        order_ids: frozenset[UUID] | None = None,
    ) -> int:
        """Publish unpublished due PENDING outbox jobs to the Redis Stream."""
        if self._queue is None or not self._queue.is_configured:
            return 0
        if order_ids is not None and not order_ids:
            return 0
        await self._queue.ensure_group()
        db_now = await self._dispatch_jobs.db_now()
        if self._surge is not None and self._surge.is_enabled:
            job_rows = await self._dispatch_jobs.list_unpublished_ready_jobs_with_coords(
                now=db_now,
                limit=limit,
                order_ids=order_ids,
            )
            if not job_rows:
                await self._session.commit()
                return 0
            cell_ids = {
                grid_cell_id(lat, lng, self._settings.surge_cell_size_deg)
                for _job, lat, lng in job_rows
                if lat is not None and lng is not None
            }
            cell_levels = await self._surge.get_cell_levels(
                cell_ids,
                now_epoch=db_now.timestamp(),
            )
            now_epoch = db_now.timestamp()
            scored_jobs: list[tuple[float, object]] = []
            for job, lat, lng in job_rows:
                cell_level = (
                    cell_levels.get(
                        grid_cell_id(lat, lng, self._settings.surge_cell_size_deg),
                        SurgeLevel.NORMAL,
                    )
                    if lat is not None and lng is not None
                    else SurgeLevel.NORMAL
                )
                wait_seconds = max(0.0, now_epoch - job.created_at.timestamp())
                priority = compute_order_dispatch_priority(
                    wait_seconds=wait_seconds,
                    surge_level=cell_level,
                    age_boost_per_min=self._settings.surge_order_age_boost_per_min,
                    age_boost_cap=self._settings.surge_order_age_boost_cap,
                )
                scored_jobs.append((priority, job))
            scored_jobs.sort(
                key=lambda item: (
                    -item[0],
                    item[1].created_at,  # type: ignore[attr-defined]
                    str(item[1].order_id),  # type: ignore[attr-defined]
                )
            )
            jobs = [item[1] for item in scored_jobs]
        else:
            jobs = await self._dispatch_jobs.list_unpublished_ready_jobs(
                now=db_now,
                limit=limit,
                order_ids=order_ids,
            )
            if not jobs:
                await self._session.commit()
                return 0

        published = 0
        for job in jobs:
            try:
                await self._queue.publish(
                    dispatch_job_id=job.id,  # type: ignore[attr-defined]
                    order_id=job.order_id,  # type: ignore[attr-defined]
                )
                job.published_at = db_now  # type: ignore[attr-defined]
                published += 1
            except (RedisError, OSError, TimeoutError) as exc:
                logger.warning(
                    "dispatch_outbox_publish_failed job_id=%s error_type=%s",
                    job.id,  # type: ignore[attr-defined]
                    type(exc).__name__,
                )
                break
        await self._session.commit()
        return published

    async def sweep_expired_offers(
        self,
        *,
        limit: int = 50,
        order_ids: frozenset[UUID] | None = None,
    ) -> int:
        """Expire overdue PENDING offers and mark their dispatch jobs ready for redispatch."""
        if order_ids is not None and not order_ids:
            return 0
        db_now = await self._dispatch_jobs.db_now()
        expired_order_ids = await self._offers.list_expired_pending_order_ids(
            now=db_now,
            limit=limit,
            order_ids=order_ids,
        )
        await self._session.commit()

        expired_count = 0
        for order_id in expired_order_ids:
            order = await self._orders.get_by_id_for_update(order_id)
            if order is None:
                await self._session.rollback()
                continue
            job = await self._dispatch_jobs.get_by_order_id_for_update(order_id)
            pending_offer = await self._offers.get_pending_for_order_for_update(order_id)
            now_locked = await self._dispatch_jobs.db_now()

            if pending_offer is not None and pending_offer.expires_at <= now_locked:
                exp_offer_id = pending_offer.id
                exp_rider_id = pending_offer.rider_id
                pending_offer.status = OfferStatus.EXPIRED
                pending_offer.responded_at = now_locked
                expired_count += 1
                if (
                    job is not None
                    and job.status == DispatchJobStatus.AWAITING_OFFER
                    and order.status == OrderStatus.READY
                    and order.payment_status == PaymentStatus.PAID
                    and order.assigned_rider_id is None
                ):
                    job.status = DispatchJobStatus.PENDING
                    job.published_at = None
                    job.next_run_at = now_locked
                await self._session.commit()
                logger.info(
                    "rider_offer_swept_expired offer_id=%s order_id=%s rider_id=%s",
                    exp_offer_id,
                    order_id,
                    exp_rider_id,
                )
            else:
                await self._session.commit()

        return expired_count

    async def list_rider_offers(
        self,
        *,
        rider_id: UUID,
        actor: User,
        limit: int = 100,
        offset: int = 0,
    ) -> list[RiderOfferResponse]:
        """Return bounded offers for `rider_id` enforcing self-or-ADMIN authorization."""
        if actor.role == UserRole.RIDER and actor.id != rider_id:
            raise ForbiddenError(
                message="You cannot view another rider's offers.",
                code="RIDER_ACCESS_DENIED",
            )
        if actor.role not in {UserRole.RIDER, UserRole.ADMIN}:
            raise ForbiddenError(
                message="You do not have permission to view rider offers.",
                code="INSUFFICIENT_ROLE",
            )

        rows = await self._offers.list_for_rider(
            rider_id,
            limit=limit,
            offset=offset,
        )
        await self._session.commit()
        return [RiderOfferResponse.from_model(offer) for offer in rows]

    async def accept_offer(
        self,
        *,
        rider_id: UUID,
        offer_id: UUID,
        actor: User,
    ) -> AcceptOfferResponse:
        """Atomically validate and accept a rider offer without exceeding capacity.

        Lock order: `orders` -> `rider_profiles` -> `dispatch_jobs` -> `rider_offers`.
        Acceptance assigns `order.assigned_rider_id` while leaving `order.status == READY`
        so physical pickup remains a distinct step.
        """
        if actor.role != UserRole.RIDER:
            raise ForbiddenError(
                message="Only riders may accept delivery offers.",
                code="INSUFFICIENT_ROLE",
            )
        if actor.id != rider_id:
            raise ForbiddenError(
                message="You cannot accept another rider's offer.",
                code="RIDER_ACCESS_DENIED",
            )

        # Non-locking scalar lookup to resolve order_id without loading a stale ORM row.
        routing = await self._offers.get_routing_fields(offer_id)
        if routing is None:
            await self._session.rollback()
            raise NotFoundError(message="Offer not found.", code="OFFER_NOT_FOUND")
        order_id, discovered_rider_id = routing
        if discovered_rider_id != rider_id:
            await self._session.rollback()
            raise ForbiddenError(
                message="You cannot accept another rider's offer.",
                code="OFFER_ACCESS_DENIED",
            )

        # Read rider GPS snapshot best-effort before acquiring DB locks so Redis outages never stall or fail acceptance.
        pre_rider_snapshot = None
        if self._locations.is_configured:
            try:
                pre_rider_snapshot = await self._locations.get_location_snapshot(rider_id)
            except (RedisError, OSError, TimeoutError):
                pre_rider_snapshot = None

        # Acquire locks strictly in global order: orders -> rider_profiles -> dispatch_jobs -> rider_offers -> delivery_routes.
        order = await self._orders.get_by_id_for_update(order_id)
        if order is None:
            await self._session.rollback()
            raise NotFoundError(message="Order not found.", code="ORDER_NOT_FOUND")

        rider_profile = await self._riders.get_active_profile_for_update(rider_id)
        job = await self._dispatch_jobs.get_by_order_id_for_update(order_id)
        offer = await self._offers.get_by_id_for_update(offer_id)
        db_now = await self._dispatch_jobs.db_now()

        if offer is None:
            await self._session.rollback()
            raise NotFoundError(message="Offer not found.", code="OFFER_NOT_FOUND")
        if offer.rider_id != rider_id:
            await self._session.rollback()
            raise ForbiddenError(
                message="You cannot accept another rider's offer.",
                code="OFFER_ACCESS_DENIED",
            )

        if offer.status != OfferStatus.PENDING:
            offer_status_val = offer.status.value
            await self._session.rollback()
            raise ConflictError(
                message=f"Offer cannot be accepted from '{offer_status_val}' status.",
                code=f"OFFER_{offer_status_val}",
            )

        if offer.expires_at <= db_now:
            offer.status = OfferStatus.EXPIRED
            offer.responded_at = db_now
            publish_job_id: UUID | None = None
            if (
                job is not None
                and order.status == OrderStatus.READY
                and order.assigned_rider_id is None
            ):
                job.status = DispatchJobStatus.PENDING
                job.published_at = None
                job.next_run_at = db_now
                publish_job_id = job.id
            await self._session.commit()
            if publish_job_id is not None:
                await self._try_publish_job(publish_job_id, order_id)
            raise ConflictError(
                message="Offer has expired.",
                code="OFFER_EXPIRED",
            )

        if order.status != OrderStatus.READY or order.payment_status != PaymentStatus.PAID:
            order_status_val = order.status.value
            offer.status = OfferStatus.CANCELLED
            offer.responded_at = db_now
            if job is not None and job.status in {
                DispatchJobStatus.PENDING,
                DispatchJobStatus.AWAITING_OFFER,
            }:
                job.status = (
                    DispatchJobStatus.ASSIGNED
                    if order.assigned_rider_id is not None
                    else DispatchJobStatus.CANCELLED
                )
            await self._session.commit()
            raise ConflictError(
                message=f"Order in '{order_status_val}' state is not eligible for assignment.",
                code="ORDER_NOT_ELIGIBLE",
            )

        if order.assigned_rider_id is not None:
            offer.status = OfferStatus.CANCELLED
            offer.responded_at = db_now
            if job is not None:
                job.status = DispatchJobStatus.ASSIGNED
            await self._session.commit()
            raise ConflictError(
                message="Order has already been assigned to another rider.",
                code="ORDER_ALREADY_ASSIGNED",
            )

        if rider_profile is None or not rider_profile.is_available:
            await self._session.rollback()
            raise ConflictError(
                message="Rider is not currently available to accept offers.",
                code="RIDER_UNAVAILABLE",
            )

        batching_enabled = self._settings.route_batching_enabled and self._routes is not None
        active_route_bundle = None
        if batching_enabled and self._routes is not None:
            active_route_bundle = await self._routes.get_active_route_for_rider_for_update(
                rider_id
            )

        active_count = await self._orders.count_active_assignments_for_rider(rider_id)
        effective_cap = (
            max_batch_size(rider_profile.capacity, self._settings.route_max_orders)
            if batching_enabled
            else rider_profile.capacity
        )
        if active_count >= effective_cap:
            await self._session.rollback()
            raise ConflictError(
                message="Rider has reached maximum active order capacity.",
                code="RIDER_AT_CAPACITY",
            )

        sibling_order_ids: list[UUID] = []
        planned_pending_stops: list[RouteStopPoint] | None = None
        if batching_enabled and self._routes is not None:
            restaurant_profile = await self._restaurants.get_active_profile_by_user_id(
                order.restaurant_id
            )
            candidate_order = self._to_batch_candidate(
                order=order,
                restaurant_profile=restaurant_profile,
            )
            if active_count == 0:
                if (
                    candidate_order.pickup_lat is None
                    or candidate_order.pickup_lng is None
                ):
                    await self._reject_incompatible_offer(
                        order=order,
                        job=job,
                        offer=offer,
                        db_now=db_now,
                        reason="MISSING_COORDINATES",
                    )
                solo_stops = plan_solo_route_stops(candidate_order)
                await self._routes.create_route_with_stops(
                    rider_id=rider_id,
                    origin_mode=RouteOriginMode.SINGLE,
                    stops=solo_stops,
                )
                planned_pending_stops = [
                    RouteStopPoint(
                        order_id=s.order_id,
                        stop_type=s.stop_type,
                        sequence=s.sequence,
                        latitude=s.latitude,
                        longitude=s.longitude,
                    )
                    for s in solo_stops
                ]
            else:
                # Count only active or delivered orders so cancelled orders release batching capacity.
                if active_route_bundle is not None:
                    non_cancelled_route_orders = {
                        s.order_id
                        for s in active_route_bundle[1]
                        if s.status == StopStatus.PENDING
                        or (
                            s.stop_type == StopType.DROPOFF
                            and s.status == StopStatus.COMPLETED
                        )
                    }
                    if (
                        order_id not in non_cancelled_route_orders
                        and len(non_cancelled_route_orders) >= effective_cap
                    ):
                        await self._reject_incompatible_offer(
                            order=order,
                            job=job,
                            offer=offer,
                            db_now=db_now,
                            reason="MAX_BATCH_SIZE_REACHED",
                        )
                # Non-locking read AFTER locking delivery_routes avoids sibling deadlock and sees committed cancellations.
                existing_orders = await self._orders.list_active_orders_for_rider(rider_id)
                existing_rest_profiles = await self._restaurants.get_profiles_by_user_ids(
                    list({o.restaurant_id for o in existing_orders})
                )
                pickup_times_by_order: dict[UUID, object] = {}
                if active_route_bundle is not None:
                    for stop in active_route_bundle[1]:
                        if (
                            stop.stop_type == StopType.PICKUP
                            and stop.status == StopStatus.COMPLETED
                            and stop.completed_at is not None
                        ):
                            pickup_times_by_order[stop.order_id] = stop.completed_at
                existing_candidates = [
                    self._to_batch_candidate(
                        order=ex,
                        restaurant_profile=existing_rest_profiles.get(ex.restaurant_id),
                        picked_up_at=pickup_times_by_order.get(ex.id)  # type: ignore[arg-type]
                        or (ex.updated_at if ex.status == OrderStatus.PICKED_UP else None),
                    )
                    for ex in existing_orders
                ]
                fresh_rider_lat = None
                fresh_rider_lng = None
                if pre_rider_snapshot is not None:
                    age_s = db_now.timestamp() - pre_rider_snapshot.last_seen_epoch
                    if -5.0 <= age_s <= float(self._settings.rider_location_freshness_seconds):
                        fresh_rider_lat = pre_rider_snapshot.lat
                        fresh_rider_lng = pre_rider_snapshot.lng
                compat = evaluate_batch_compatibility(
                    existing_orders=existing_candidates,
                    candidate=candidate_order,
                    rider_capacity=rider_profile.capacity,
                    now=db_now,
                    rider_lat=fresh_rider_lat,
                    rider_lng=fresh_rider_lng,
                    max_orders=self._settings.route_max_orders,
                    max_pickup_distance_km=self._settings.route_max_pickup_distance_km,
                    max_detour_km=self._settings.route_max_detour_km,
                    max_detour_minutes=self._settings.route_max_detour_minutes,
                    max_dropoff_separation_km=self._settings.route_max_dropoff_separation_km,
                    max_picked_up_age_seconds=self._settings.route_max_picked_up_age_seconds,
                    avg_speed_kmh=self._settings.eta_avg_speed_kmh,
                    intermediate_dwell_minutes=self._settings.route_intermediate_dwell_minutes,
                )
                if not compat.compatible:
                    await self._reject_incompatible_offer(
                        order=order,
                        job=job,
                        offer=offer,
                        db_now=db_now,
                        reason=compat.reason,
                    )

                sibling_order_ids = [ex.id for ex in existing_orders if ex.id != order_id]
                if active_route_bundle is not None:
                    ordered_stops = await self._routes.add_order_stops_and_resequence(
                        route=active_route_bundle[0],
                        existing_stops=active_route_bundle[1],
                        candidate_order_id=order_id,
                        planned_pending_stops=compat.stops,
                    )
                    planned_pending_stops = [
                        RouteStopPoint(
                            order_id=s.order_id,
                            stop_type=s.stop_type,
                            sequence=s.sequence,
                            latitude=float(s.latitude),
                            longitude=float(s.longitude),
                        )
                        for s in ordered_stops
                    ]
                else:
                    await self._routes.create_route_with_stops(
                        rider_id=rider_id,
                        origin_mode=RouteOriginMode.BATCHED,
                        stops=compat.stops,
                    )
                    planned_pending_stops = [
                        RouteStopPoint(
                            order_id=s.order_id,
                            stop_type=s.stop_type,
                            sequence=s.sequence,
                            latitude=s.latitude,
                            longitude=s.longitude,
                        )
                        for s in compat.stops
                    ]

        # Atomic assignment: keep order.status == READY (separate from physical pickup).
        order.assigned_rider_id = rider_id
        order.assigned_at = db_now
        offer.status = OfferStatus.ACCEPTED
        offer.responded_at = db_now
        await self._offers.cancel_pending_offers_for_order(
            order_id=order_id,
            now=db_now,
            exclude_offer_id=offer.id,
        )
        if job is not None:
            job.status = DispatchJobStatus.ASSIGNED
            job.last_error = None

        await self._session.commit()
        logger.info(
            "rider_offer_accepted offer_id=%s order_id=%s rider_id=%s batched=%s",
            offer_id,
            order_id,
            rider_id,
            bool(sibling_order_ids),
        )
        if self._tracking_publisher is not None and self._tracking_publisher.is_configured:
            try:
                restaurant_profile = await self._restaurants.get_active_profile_by_user_id(
                    order.restaurant_id
                )
                await self._tracking_publisher.publish_order_event(
                    order=order,
                    event_name=TrackingEventName.RIDER_ASSIGNED,
                    restaurant_profile=restaurant_profile,
                    rider_snapshot=pre_rider_snapshot,
                    now=db_now,
                    pending_stops=planned_pending_stops,
                    dwell_minutes=self._settings.route_intermediate_dwell_minutes,
                )
                if sibling_order_ids and planned_pending_stops:
                    siblings = await self._orders.list_by_ids(sibling_order_ids)
                    sib_profiles = await self._restaurants.get_profiles_by_user_ids(
                        list({s.restaurant_id for s in siblings})
                    )
                    for sibling in siblings:
                        if sibling.status in {OrderStatus.DELIVERED, OrderStatus.CANCELLED}:
                            continue
                        await self._tracking_publisher.publish_order_event(
                            order=sibling,
                            event_name=TrackingEventName.RIDER_LOCATION_UPDATED,
                            restaurant_profile=sib_profiles.get(sibling.restaurant_id),
                            rider_snapshot=pre_rider_snapshot,
                            now=db_now,
                            pending_stops=planned_pending_stops,
                            dwell_minutes=self._settings.route_intermediate_dwell_minutes,
                        )
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "dispatch_tracking_publish_failed order_id=%s error_type=%s",
                    order_id,
                    type(exc).__name__,
                )
        return AcceptOfferResponse(
            offer_id=offer_id,
            order_id=order_id,
            rider_id=rider_id,
            offer_status=OfferStatus.ACCEPTED,
            order_status=OrderStatus.READY,
            assigned_rider_id=rider_id,
            assigned_at=db_now,
        )

    async def reject_offer(
        self,
        *,
        rider_id: UUID,
        offer_id: UUID,
    ) -> RiderOffer:
        """Mark a rider's pending offer REJECTED and immediately re-queue dispatch."""
        # Non-locking scalar lookup to resolve order_id without loading a stale ORM row.
        routing = await self._offers.get_routing_fields(offer_id)
        if routing is None:
            await self._session.rollback()
            raise NotFoundError(message="Offer not found.", code="OFFER_NOT_FOUND")
        order_id, discovered_rider_id = routing
        if discovered_rider_id != rider_id:
            await self._session.rollback()
            raise ForbiddenError(
                message="You cannot reject another rider's offer.",
                code="OFFER_ACCESS_DENIED",
            )

        order = await self._orders.get_by_id_for_update(order_id)
        job = await self._dispatch_jobs.get_by_order_id_for_update(order_id)
        offer = await self._offers.get_by_id_for_update(offer_id)
        db_now = await self._dispatch_jobs.db_now()

        if offer is None or offer.status != OfferStatus.PENDING:
            await self._session.rollback()
            raise ConflictError(
                message="Only pending offers can be rejected.",
                code="OFFER_NOT_PENDING",
            )

        offer.status = OfferStatus.REJECTED
        offer.responded_at = db_now
        publish_job_id: UUID | None = None
        if (
            order is not None
            and job is not None
            and order.status == OrderStatus.READY
            and order.assigned_rider_id is None
        ):
            job.status = DispatchJobStatus.PENDING
            job.published_at = None
            job.next_run_at = db_now
            publish_job_id = job.id

        await self._session.commit()
        if publish_job_id is not None:
            await self._try_publish_job(publish_job_id, order_id)
        logger.info(
            "rider_offer_rejected offer_id=%s order_id=%s rider_id=%s",
            offer_id,
            order_id,
            rider_id,
        )
        return offer

    @staticmethod
    def _to_batch_candidate(
        *,
        order: Order,
        restaurant_profile: RestaurantProfile | None,
        picked_up_at: object | None = None,
    ) -> BatchOrderCandidate:
        pickup_lat = (
            float(restaurant_profile.pickup_latitude)
            if restaurant_profile is not None and restaurant_profile.pickup_latitude is not None
            else None
        )
        pickup_lng = (
            float(restaurant_profile.pickup_longitude)
            if restaurant_profile is not None and restaurant_profile.pickup_longitude is not None
            else None
        )
        return BatchOrderCandidate(
            order_id=order.id,
            restaurant_id=order.restaurant_id,
            status=order.status,
            payment_status=order.payment_status,
            assigned_rider_id=order.assigned_rider_id,
            pickup_lat=pickup_lat,
            pickup_lng=pickup_lng,
            delivery_lat=float(order.delivery_latitude),
            delivery_lng=float(order.delivery_longitude),
            pickup_completed=order.status == OrderStatus.PICKED_UP,
            picked_up_at=picked_up_at,  # type: ignore[arg-type]
        )

    async def _reject_incompatible_offer(
        self,
        *,
        order: Order,
        job: object | None,
        offer: RiderOffer,
        db_now: object,
        reason: str,
    ) -> None:
        """Cancel an incompatible pending offer, re-queue dispatch safely, and raise 409."""
        offer.status = OfferStatus.CANCELLED
        offer.responded_at = db_now  # type: ignore[assignment]
        publish_job_id: UUID | None = None
        if (
            job is not None
            and order.status == OrderStatus.READY
            and order.assigned_rider_id is None
        ):
            job.status = DispatchJobStatus.PENDING  # type: ignore[attr-defined]
            job.published_at = None  # type: ignore[attr-defined]
            job.next_run_at = db_now  # type: ignore[attr-defined]
            job.last_error = f"BATCH_INCOMPATIBLE:{reason}"  # type: ignore[attr-defined]
            publish_job_id = job.id  # type: ignore[attr-defined]
        await self._session.commit()
        if publish_job_id is not None:
            await self._try_publish_job(publish_job_id, order.id)
        logger.info(
            "rider_offer_batch_incompatible offer_id=%s order_id=%s reason=%s",
            offer.id,
            order.id,
            reason,
        )
        raise ConflictError(
            message=f"Proposed route batch is no longer compatible ({reason}).",
            code="BATCH_INCOMPATIBLE",
        )

    async def _try_publish_job(self, job_id: UUID, order_id: UUID) -> None:
        """Best-effort fast-path publish to Redis Stream after DB commit."""
        if self._queue is None or not self._queue.is_configured:
            return
        try:
            await self._queue.ensure_group()
            await self._queue.publish(dispatch_job_id=job_id, order_id=order_id)
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "dispatch_fast_publish_failed order_id=%s error_type=%s",
                order_id,
                type(exc).__name__,
            )
