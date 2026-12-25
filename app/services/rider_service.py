"""Service encapsulating rider location updates and 60-second availability semantics."""

from datetime import datetime, timezone
import logging
from uuid import UUID

from redis.exceptions import RedisError

from app.api.errors import ForbiddenError, NotFoundError, ServiceUnavailableError
from app.core.config import Settings
from app.models.user import User, UserRole
from app.repositories.order_repository import OrderRepository
from app.repositories.restaurant_repository import RestaurantRepository
from app.repositories.rider_location_repository import (
    RiderLocationRepository,
    StoredRiderLocation,
)
from app.repositories.rider_repository import RiderRepository
from app.repositories.route_repository import RouteRepository
from app.schemas.rider import (
    RiderAvailabilityStatus,
    RiderLocationResponse,
    UpdateRiderLocationRequest,
)
from app.schemas.tracking import TrackingEventName
from app.services.eta_service import RouteStopPoint
from app.services.tracking_service import OrderTrackingPublisher

logger = logging.getLogger(__name__)


def evaluate_rider_online_status(
    *,
    is_available: bool,
    last_seen_epoch: float | None,
    now_epoch: float,
    freshness_seconds: int = 60,
) -> bool:
    """Compute effective online status from preference and Redis last-seen freshness.

    Boundary rule: a rider with `is_available=True` and a location whose age is
    `<= freshness_seconds` (default 60.0s) is considered online; any age
    `> freshness_seconds` or a missing location is effectively offline.
    """
    if not is_available or last_seen_epoch is None:
        return False
    age_seconds = now_epoch - last_seen_epoch
    if age_seconds < -5.0:
        return False
    return age_seconds <= float(freshness_seconds)


class RiderService:
    """Coordinates rider location writes to Redis and effective availability reads."""

    def __init__(
        self,
        *,
        riders: RiderRepository,
        locations: RiderLocationRepository,
        settings: Settings,
        orders: OrderRepository | None = None,
        restaurants: RestaurantRepository | None = None,
        tracking_publisher: OrderTrackingPublisher | None = None,
        routes: RouteRepository | None = None,
    ) -> None:
        self._riders = riders
        self._locations = locations
        self._settings = settings
        self._orders = orders
        self._restaurants = restaurants
        self._tracking_publisher = tracking_publisher
        self._routes = routes

    async def update_location(
        self,
        *,
        rider_id: UUID,
        payload: UpdateRiderLocationRequest,
        actor: User,
        now: datetime | None = None,
    ) -> RiderLocationResponse:
        """Authorize caller, verify rider profile, and store GPS update atomically in Redis."""
        if actor.role == UserRole.RIDER and actor.id != rider_id:
            raise ForbiddenError(
                message="You cannot update another rider's location.",
                code="RIDER_ACCESS_DENIED",
            )
        if actor.role not in {UserRole.RIDER, UserRole.ADMIN}:
            raise ForbiddenError(
                message="You do not have permission to update rider locations.",
                code="INSUFFICIENT_ROLE",
            )

        profile = await self._riders.get_active_profile_by_user_id(rider_id)
        if profile is None:
            raise NotFoundError(
                message="Rider profile not found.",
                code="RIDER_NOT_FOUND",
            )

        if not self._locations.is_configured:
            raise ServiceUnavailableError(
                message="Rider location service is not configured.",
                code="REDIS_UNCONFIGURED",
            )

        recorded_at = now.astimezone(timezone.utc) if now is not None else datetime.now(tz=timezone.utc)
        is_available = profile.is_available
        capacity = profile.capacity

        try:
            stored = await self._locations.update_location(
                rider_id=rider_id,
                lat=payload.lat,
                lng=payload.lng,
                recorded_at=recorded_at,
                is_available=is_available,
                capacity=capacity,
                accuracy=payload.accuracy,
            )
        except (RedisError, OSError, TimeoutError) as exc:
            # Never log Redis URLs, credentials, raw driver errors, or GPS coordinates.
            logger.error(
                "rider_location_store_failed rider_id=%s error_type=%s",
                rider_id,
                type(exc).__name__,
            )
            raise ServiceUnavailableError(
                message="Rider location service is temporarily unavailable.",
                code="LOCATION_STORE_UNAVAILABLE",
            ) from exc

        # Best-effort tracking fan-out only when this update wasn't rejected as out-of-order.
        if (
            stored
            and self._tracking_publisher is not None
            and self._tracking_publisher.is_configured
            and self._orders is not None
        ):
            await self._publish_tracking_updates(
                rider_id=rider_id,
                payload=payload,
                recorded_at=recorded_at,
                is_available=is_available,
                capacity=capacity,
            )

        is_online = evaluate_rider_online_status(
            is_available=is_available,
            last_seen_epoch=recorded_at.timestamp(),
            now_epoch=recorded_at.timestamp(),
            freshness_seconds=self._settings.rider_location_freshness_seconds,
        )
        logger.info(
            "rider_location_updated rider_id=%s actor_id=%s role=%s is_available=%s is_online=%s",
            rider_id,
            actor.id,
            actor.role.value,
            is_available,
            is_online,
        )
        return RiderLocationResponse(
            rider_id=rider_id,
            lat=payload.lat,
            lng=payload.lng,
            accuracy=payload.accuracy,
            recorded_at=recorded_at,
            is_available=is_available,
            is_online=is_online,
            freshness_seconds=self._settings.rider_location_freshness_seconds,
        )

    async def _publish_tracking_updates(
        self,
        *,
        rider_id: UUID,
        payload: UpdateRiderLocationRequest,
        recorded_at: datetime,
        is_available: bool,
        capacity: int,
    ) -> None:
        """Publish best-effort location tracking updates strictly to active assigned orders."""
        assert self._orders is not None and self._tracking_publisher is not None
        try:
            active_orders = await self._orders.list_active_orders_for_rider(rider_id)
            if not active_orders:
                return
            profiles = {}
            if self._restaurants is not None:
                restaurant_ids = list({order.restaurant_id for order in active_orders})
                profiles = await self._restaurants.get_profiles_by_user_ids(restaurant_ids)
            pending_stop_rows = (
                await self._routes.get_pending_stops_for_rider(rider_id)
                if self._routes is not None
                else []
            )
            pending_stops = (
                [
                    RouteStopPoint(
                        order_id=stop.order_id,
                        stop_type=stop.stop_type,
                        sequence=stop.sequence,
                        latitude=float(stop.latitude),
                        longitude=float(stop.longitude),
                    )
                    for stop in pending_stop_rows
                ]
                if pending_stop_rows
                else None
            )
            rider_snapshot = StoredRiderLocation(
                rider_id=rider_id,
                lat=payload.lat,
                lng=payload.lng,
                last_seen_epoch=recorded_at.timestamp(),
                recorded_at_iso=recorded_at.isoformat(),
                is_available_cached=is_available,
                capacity_cached=capacity,
                accuracy=payload.accuracy,
            )
            for order in active_orders:
                await self._tracking_publisher.publish_order_event(
                    order=order,
                    event_name=TrackingEventName.RIDER_LOCATION_UPDATED,
                    restaurant_profile=profiles.get(order.restaurant_id),
                    rider_snapshot=rider_snapshot,
                    now=recorded_at,
                    pending_stops=pending_stops,
                    dwell_minutes=self._settings.route_intermediate_dwell_minutes,
                )
        except Exception as exc:  # noqa: BLE001
            # Tracking fan-out must never fail or block rider GPS ingestion.
            logger.warning(
                "rider_tracking_fanout_failed rider_id=%s error_type=%s",
                rider_id,
                type(exc).__name__,
            )

    async def get_effective_availability(
        self,
        *,
        rider_id: UUID,
        now: datetime | None = None,
    ) -> RiderAvailabilityStatus:
        """Evaluate a rider's effective online status from DB preference and Redis freshness."""
        profile = await self._riders.get_active_profile_by_user_id(rider_id)
        if profile is None:
            raise NotFoundError(
                message="Rider profile not found.",
                code="RIDER_NOT_FOUND",
            )

        if not self._locations.is_configured:
            raise ServiceUnavailableError(
                message="Rider location service is not configured.",
                code="REDIS_UNCONFIGURED",
            )

        try:
            snapshot = await self._locations.get_location_snapshot(rider_id)
        except (RedisError, OSError, TimeoutError) as exc:
            logger.error(
                "rider_location_read_failed rider_id=%s error_type=%s",
                rider_id,
                type(exc).__name__,
            )
            raise ServiceUnavailableError(
                message="Rider location service is temporarily unavailable.",
                code="LOCATION_STORE_UNAVAILABLE",
            ) from exc

        now_epoch = (
            now.astimezone(timezone.utc).timestamp()
            if now is not None
            else datetime.now(tz=timezone.utc).timestamp()
        )
        last_seen_epoch = snapshot.last_seen_epoch if snapshot is not None else None
        is_online = evaluate_rider_online_status(
            is_available=profile.is_available,
            last_seen_epoch=last_seen_epoch,
            now_epoch=now_epoch,
            freshness_seconds=self._settings.rider_location_freshness_seconds,
        )
        last_seen_at = (
            datetime.fromtimestamp(last_seen_epoch, tz=timezone.utc)
            if last_seen_epoch is not None
            else None
        )
        return RiderAvailabilityStatus(
            rider_id=rider_id,
            is_available=profile.is_available,
            has_location=snapshot is not None,
            is_online=is_online,
            last_seen_at=last_seen_at,
            lat=snapshot.lat if snapshot is not None else None,
            lng=snapshot.lng if snapshot is not None else None,
            capacity=profile.capacity,
        )
