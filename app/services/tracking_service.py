"""Real-time order tracking snapshot builder, event publisher, and SSE streamer."""

import asyncio
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timezone
import json
import logging
import time
from uuid import UUID

from fastapi import Request
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.api.errors import NotFoundError
from app.core.config import Settings
from app.models.order import Order, OrderStatus
from app.models.restaurant_profile import RestaurantProfile
from app.models.user import User, UserRole
from app.repositories.order_repository import OrderRepository
from app.repositories.restaurant_repository import RestaurantRepository
from app.repositories.rider_location_repository import (
    RiderLocationRepository,
    StoredRiderLocation,
)
from app.repositories.route_repository import RouteRepository
from app.repositories.tracking_repository import (
    StoredTrackingEvent,
    TrackingEventRepository,
    parse_stream_id,
)
from app.schemas.tracking import (
    RiderCoordinates,
    TrackingEventName,
    TrackingEventPayload,
    TrackingHeartbeatPayload,
    TrackingStatus,
    derive_tracking_status,
)
from app.services.eta_service import EtaService, RouteStopPoint
from app.services.tracking_hub import HubMessage, OrderTrackingHub

logger = logging.getLogger(__name__)

_TERMINAL_ORDER_STATUSES = frozenset({OrderStatus.DELIVERED, OrderStatus.CANCELLED})
_TERMINAL_EVENT_NAMES = frozenset(
    {
        TrackingEventName.ORDER_COMPLETED.value,
        TrackingEventName.ORDER_CANCELLED.value,
    }
)


def format_sse_frame(
    *,
    event_name: str,
    data_json: str,
    event_id: str | None = None,
) -> str:
    """Format a single Server-Sent Events frame compliant with the EventSource protocol."""
    lines: list[str] = []
    if event_id is not None:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event_name}")
    # Ensure single-line JSON data never breaks SSE framing.
    safe_data = data_json.replace("\r", "").replace("\n", "")
    lines.append(f"data: {safe_data}")
    return "\n".join(lines) + "\n\n"


def _sanitize_event_payload(
    *,
    payload_json: str,
    now_epoch: float,
    freshness_seconds: int,
) -> tuple[str, bool, OrderStatus | None, float | None, TrackingStatus | None]:
    """Strip stale/terminal coordinates & ETAs from stored tracking event payloads.

    Returns `(json_str, is_terminal, order_status, fresh_location_epoch, tracking_status)`.
    """
    try:
        parsed = json.loads(payload_json)
    except (ValueError, TypeError):
        return payload_json, False, None, None, None

    if not isinstance(parsed, dict):
        return payload_json, False, None, None, None

    order_status: OrderStatus | None = None
    raw_order_status = parsed.get("order_status")
    if isinstance(raw_order_status, str):
        try:
            order_status = OrderStatus(raw_order_status)
        except ValueError:
            order_status = None

    tracking_status: TrackingStatus | None = None
    raw_tracking_status = parsed.get("tracking_status")
    if isinstance(raw_tracking_status, str):
        try:
            tracking_status = TrackingStatus(raw_tracking_status)
        except ValueError:
            tracking_status = None

    is_terminal = order_status in _TERMINAL_ORDER_STATUSES
    if is_terminal:
        changed = False
        for key in ("rider_location", "location_timestamp", "eta_minutes", "eta_basis", "stops_ahead"):
            if parsed.get(key) is not None:
                parsed[key] = None
                changed = True
        out_json = json.dumps(parsed, separators=(",", ":")) if changed else payload_json
        return out_json, True, order_status, None, tracking_status

    raw_ts = parsed.get("location_timestamp")
    loc_epoch: float | None = None
    if isinstance(raw_ts, str):
        try:
            loc_epoch = datetime.fromisoformat(raw_ts.replace("Z", "+00:00")).timestamp()
        except ValueError:
            loc_epoch = None

    if loc_epoch is not None:
        age = now_epoch - loc_epoch
        if age < -5.0 or age > float(freshness_seconds):
            parsed["rider_location"] = None
            parsed["location_timestamp"] = None
            parsed["eta_minutes"] = None
            parsed["eta_basis"] = None
            parsed["stops_ahead"] = None
            if tracking_status == TrackingStatus.EN_ROUTE_TO_PICKUP:
                tracking_status = TrackingStatus.RIDER_ASSIGNED
                parsed["tracking_status"] = tracking_status.value
            return (
                json.dumps(parsed, separators=(",", ":")),
                False,
                order_status,
                None,
                tracking_status,
            )

    return payload_json, False, order_status, loc_epoch, tracking_status


def build_tracking_payload(
    *,
    order: Order,
    restaurant_profile: RestaurantProfile | None,
    rider_snapshot: StoredRiderLocation | None,
    eta_service: EtaService,
    freshness_seconds: int,
    now: datetime,
    pending_stops: list[RouteStopPoint] | None = None,
    dwell_minutes: float = 2.0,
) -> TrackingEventPayload:
    """Construct a customer-safe tracking payload with freshness-gated rider location and ETA."""
    now_utc = now.astimezone(timezone.utc)
    now_epoch = now_utc.timestamp()

    is_active = order.status not in _TERMINAL_ORDER_STATUSES
    rider_lat: float | None = None
    rider_lng: float | None = None
    rider_last_seen: float | None = None
    rider_coords: RiderCoordinates | None = None
    location_timestamp: datetime | None = None

    if is_active and order.assigned_rider_id is not None and rider_snapshot is not None:
        age = now_epoch - rider_snapshot.last_seen_epoch
        if -5.0 <= age <= float(freshness_seconds):
            rider_lat = rider_snapshot.lat
            rider_lng = rider_snapshot.lng
            rider_last_seen = rider_snapshot.last_seen_epoch
            rider_coords = RiderCoordinates(lat=rider_lat, lng=rider_lng)
            location_timestamp = datetime.fromtimestamp(rider_last_seen, tz=timezone.utc)

    restaurant_lat = (
        float(restaurant_profile.pickup_latitude)
        if restaurant_profile is not None and restaurant_profile.pickup_latitude is not None
        else None
    )
    restaurant_lng = (
        float(restaurant_profile.pickup_longitude)
        if restaurant_profile is not None and restaurant_profile.pickup_longitude is not None
        else None
    )

    stops_ahead: int | None = None
    if pending_stops:
        batched_eta = eta_service.estimate_batched(
            order_status=order.status,
            target_order_id=order.id,
            pending_stops=pending_stops,
            rider_lat=rider_lat,
            rider_lng=rider_lng,
            rider_last_seen_epoch=rider_last_seen,
            now_epoch=now_epoch,
            dwell_minutes=dwell_minutes,
        )
        eta_minutes = batched_eta.eta_minutes
        stops_ahead = batched_eta.stops_ahead
    else:
        eta = eta_service.estimate(
            order_status=order.status,
            delivery_lat=float(order.delivery_latitude),
            delivery_lng=float(order.delivery_longitude),
            restaurant_lat=restaurant_lat,
            restaurant_lng=restaurant_lng,
            rider_lat=rider_lat,
            rider_lng=rider_lng,
            rider_last_seen_epoch=rider_last_seen,
            now_epoch=now_epoch,
        )
        eta_minutes = eta.eta_minutes

    tracking_status = derive_tracking_status(
        order_status=order.status,
        has_assigned_rider=order.assigned_rider_id is not None,
        has_fresh_rider_location=rider_coords is not None,
    )
    return TrackingEventPayload(
        order_id=order.id,
        order_status=order.status,
        tracking_status=tracking_status,
        rider_location=rider_coords,
        location_timestamp=location_timestamp,
        eta_minutes=eta_minutes,
        eta_basis="haversine_straight_line" if eta_minutes is not None else None,
        stops_ahead=stops_ahead,
        event_timestamp=now_utc,
    )


class OrderTrackingPublisher:
    """Best-effort publisher writing order tracking events to Redis Streams + Pub/Sub."""

    def __init__(
        self,
        *,
        tracking_repo: TrackingEventRepository,
        eta_service: EtaService,
        freshness_seconds: int,
    ) -> None:
        self._tracking_repo = tracking_repo
        self._eta_service = eta_service
        self._freshness_seconds = freshness_seconds

    @property
    def is_configured(self) -> bool:
        """Return True when Redis tracking storage is attached."""
        return self._tracking_repo.is_configured

    async def publish_order_event(
        self,
        *,
        order: Order,
        event_name: TrackingEventName,
        restaurant_profile: RestaurantProfile | None,
        rider_snapshot: StoredRiderLocation | None,
        now: datetime | None = None,
        pending_stops: list[RouteStopPoint] | None = None,
        dwell_minutes: float = 2.0,
    ) -> str | None:
        """Build and publish a customer-safe tracking event without failing callers on Redis errors."""
        if not self._tracking_repo.is_configured:
            return None
        payload = build_tracking_payload(
            order=order,
            restaurant_profile=restaurant_profile,
            rider_snapshot=rider_snapshot,
            eta_service=self._eta_service,
            freshness_seconds=self._freshness_seconds,
            now=now or datetime.now(tz=timezone.utc),
            pending_stops=pending_stops,
            dwell_minutes=dwell_minutes,
        )
        try:
            return await self._tracking_repo.append_and_notify(
                order_id=order.id,
                event_name=event_name.value,
                payload_json=payload.model_dump_json(),
            )
        except (RedisError, OSError, TimeoutError) as exc:
            logger.warning(
                "tracking_event_publish_failed order_id=%s event=%s error_type=%s",
                order.id,
                event_name.value,
                type(exc).__name__,
            )
            return None


def event_name_for_order_status(status: OrderStatus) -> TrackingEventName:
    """Map an order status transition to its SSE tracking event name."""
    if status == OrderStatus.DELIVERED:
        return TrackingEventName.ORDER_COMPLETED
    if status == OrderStatus.CANCELLED:
        return TrackingEventName.ORDER_CANCELLED
    return TrackingEventName.ORDER_STATUS_UPDATED


class OrderTrackingService:
    """Coordinates authorized tracking snapshot reads and multiplexed SSE event streaming."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        locations: RiderLocationRepository,
        tracking_repo: TrackingEventRepository,
        tracking_hub: OrderTrackingHub,
        eta_service: EtaService,
        settings: Settings,
    ) -> None:
        self._session_factory = session_factory
        self._locations = locations
        self._tracking_repo = tracking_repo
        self._tracking_hub = tracking_hub
        self._eta_service = eta_service
        self._settings = settings

    async def authorize_order_for_tracking(self, *, order_id: UUID, actor: User) -> None:
        """Authorize caller for tracking `order_id` using a short-lived DB session.

        Returns `404 ORDER_NOT_FOUND` for both nonexistent orders and orders not owned
        by the calling `CUSTOMER` to prevent order ID enumeration.
        """
        async with self._session_factory() as session:
            order = await OrderRepository(session).get_by_id(order_id)
            if order is None:
                raise NotFoundError(message="Order not found.", code="ORDER_NOT_FOUND")
            if actor.role == UserRole.CUSTOMER and order.customer_id != actor.id:
                raise NotFoundError(message="Order not found.", code="ORDER_NOT_FOUND")

    async def authorize_and_subscribe(
        self,
        *,
        order_id: UUID,
        actor: User,
    ) -> asyncio.Queue[HubMessage]:
        """Authorize caller and pre-subscribe before returning HTTP 200 (surfaces 503 cleanly)."""
        await self.authorize_order_for_tracking(order_id=order_id, actor=actor)
        return await self._tracking_hub.subscribe(order_id)

    async def _load_snapshot_payload(self, order_id: UUID) -> TrackingEventPayload | None:
        async with self._session_factory() as session:
            order = await OrderRepository(session).get_by_id(order_id)
            if order is None:
                return None
            restaurant_profile = await RestaurantRepository(
                session
            ).get_active_profile_by_user_id(order.restaurant_id)
            pending_stop_rows = (
                await RouteRepository(session).get_pending_stops_for_order(order_id)
                if order.status not in _TERMINAL_ORDER_STATUSES
                else []
            )
            assigned_rider_id = order.assigned_rider_id
            order_status = order.status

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

        rider_snapshot: StoredRiderLocation | None = None
        if (
            order_status not in _TERMINAL_ORDER_STATUSES
            and assigned_rider_id is not None
            and self._locations.is_configured
        ):
            try:
                rider_snapshot = await self._locations.get_location_snapshot(assigned_rider_id)
            except (RedisError, OSError, TimeoutError) as exc:
                logger.warning(
                    "tracking_snapshot_rider_location_failed order_id=%s error_type=%s",
                    order_id,
                    type(exc).__name__,
                )

        return build_tracking_payload(
            order=order,
            restaurant_profile=restaurant_profile,
            rider_snapshot=rider_snapshot,
            eta_service=self._eta_service,
            freshness_seconds=self._settings.rider_location_freshness_seconds,
            now=datetime.now(tz=timezone.utc),
            pending_stops=pending_stops,
            dwell_minutes=self._settings.route_intermediate_dwell_minutes,
        )

    async def stream_order_events(
        self,
        *,
        order_id: UUID,
        request: Request,
        last_event_id: str | None = None,
        token_expires_at: datetime | None = None,
        pre_subscribed_queue: asyncio.Queue[HubMessage] | None = None,
        stop_check: Callable[[], bool] | None = None,
    ) -> AsyncIterator[str]:
        """Yield SSE frames for `order_id` with snapshot/replay, stale invalidation, and cleanup."""
        queue = (
            pre_subscribed_queue
            if pre_subscribed_queue is not None
            else await self._tracking_hub.subscribe(order_id)
        )
        last_sent_id: tuple[int, int] | None = None
        last_location_epoch: float | None = None
        stale_notified_for_epoch: float | None = None
        last_order_status: OrderStatus = OrderStatus.PLACED
        last_tracking_status: TrackingStatus = TrackingStatus.AWAITING_RESTAURANT

        monotonic_now = time.monotonic()
        deadline = monotonic_now + self._settings.tracking_max_connection_seconds
        if token_expires_at is not None:
            token_remaining = max(
                0.0,
                (token_expires_at.astimezone(timezone.utc) - datetime.now(tz=timezone.utc)).total_seconds(),
            )
            deadline = min(deadline, monotonic_now + token_remaining)

        def _record_and_format(event: StoredTrackingEvent) -> tuple[str | None, bool]:
            nonlocal last_sent_id, last_location_epoch, stale_notified_for_epoch
            nonlocal last_order_status, last_tracking_status

            parsed_id = parse_stream_id(event.event_id)
            if parsed_id is None:
                return None, False
            if last_sent_id is not None and parsed_id <= last_sent_id:
                return None, False

            sanitized_json, is_term_payload, ev_order_status, fresh_loc_epoch, ev_trk_status = (
                _sanitize_event_payload(
                    payload_json=event.payload_json,
                    now_epoch=time.time(),
                    freshness_seconds=self._settings.rider_location_freshness_seconds,
                )
            )

            # Never emit stale out-of-order rider coordinates over a newer timestamp.
            if (
                event.event_name == TrackingEventName.RIDER_LOCATION_UPDATED.value
                and fresh_loc_epoch is not None
                and last_location_epoch is not None
                and fresh_loc_epoch < last_location_epoch
            ):
                last_sent_id = parsed_id
                return None, False

            if fresh_loc_epoch is not None:
                if last_location_epoch is None or fresh_loc_epoch > last_location_epoch:
                    last_location_epoch = fresh_loc_epoch
                    stale_notified_for_epoch = None
            if ev_order_status is not None:
                last_order_status = ev_order_status
            if ev_trk_status is not None:
                last_tracking_status = ev_trk_status

            last_sent_id = parsed_id
            frame = format_sse_frame(
                event_name=event.event_name,
                data_json=sanitized_json,
                event_id=event.event_id,
            )
            is_terminal = event.event_name in _TERMINAL_EVENT_NAMES or is_term_payload
            return frame, is_terminal

        async def _emit_snapshot() -> tuple[str | None, bool]:
            nonlocal last_sent_id, last_location_epoch, stale_notified_for_epoch
            nonlocal last_order_status, last_tracking_status

            anchor_id: str | None = None
            if self._tracking_repo.is_configured:
                try:
                    anchor_id = await self._tracking_repo.get_latest_event_id(order_id)
                except (RedisError, OSError, TimeoutError):
                    anchor_id = None
            snapshot = await self._load_snapshot_payload(order_id)
            if snapshot is None:
                return None, True
            if anchor_id is not None:
                parsed_anchor = parse_stream_id(anchor_id)
                if parsed_anchor is not None and (
                    last_sent_id is None or parsed_anchor > last_sent_id
                ):
                    last_sent_id = parsed_anchor
            last_order_status = snapshot.order_status
            last_tracking_status = snapshot.tracking_status
            if snapshot.location_timestamp is not None:
                snap_epoch = snapshot.location_timestamp.timestamp()
                if last_location_epoch is None or snap_epoch > last_location_epoch:
                    last_location_epoch = snap_epoch
                    stale_notified_for_epoch = None
            frame = format_sse_frame(
                event_name=TrackingEventName.SNAPSHOT.value,
                data_json=snapshot.model_dump_json(),
                event_id=anchor_id,
            )
            return frame, snapshot.order_status in _TERMINAL_ORDER_STATUSES

        async def _handle_stale_expiry() -> tuple[str | None, bool]:
            nonlocal stale_notified_for_epoch, last_location_epoch
            nonlocal last_order_status, last_tracking_status

            latest_snap = await self._load_snapshot_payload(order_id)
            if latest_snap is not None:
                if latest_snap.order_status in _TERMINAL_ORDER_STATUSES:
                    anchor_id: str | None = None
                    if self._tracking_repo.is_configured:
                        try:
                            anchor_id = await self._tracking_repo.get_latest_event_id(order_id)
                        except (RedisError, OSError, TimeoutError):
                            anchor_id = None
                    return (
                        format_sse_frame(
                            event_name=TrackingEventName.SNAPSHOT.value,
                            data_json=latest_snap.model_dump_json(),
                            event_id=anchor_id,
                        ),
                        True,
                    )
                if (
                    latest_snap.location_timestamp is not None
                    and last_location_epoch is not None
                    and latest_snap.location_timestamp.timestamp() > last_location_epoch
                ):
                    # A newer fresh location arrived in Redis; never invalidate it.
                    anchor_id = None
                    if self._tracking_repo.is_configured:
                        try:
                            anchor_id = await self._tracking_repo.get_latest_event_id(order_id)
                        except (RedisError, OSError, TimeoutError):
                            anchor_id = None
                    last_location_epoch = latest_snap.location_timestamp.timestamp()
                    stale_notified_for_epoch = None
                    last_order_status = latest_snap.order_status
                    last_tracking_status = latest_snap.tracking_status
                    return (
                        format_sse_frame(
                            event_name=TrackingEventName.SNAPSHOT.value,
                            data_json=latest_snap.model_dump_json(),
                            event_id=anchor_id,
                        ),
                        False,
                    )
                last_order_status = latest_snap.order_status
                downgraded_status = latest_snap.tracking_status
            else:
                has_rider = last_tracking_status in {
                    TrackingStatus.RIDER_ASSIGNED,
                    TrackingStatus.EN_ROUTE_TO_PICKUP,
                    TrackingStatus.OUT_FOR_DELIVERY,
                }
                downgraded_status = derive_tracking_status(
                    order_status=last_order_status,
                    has_assigned_rider=has_rider,
                    has_fresh_rider_location=False,
                )

            stale_notified_for_epoch = last_location_epoch
            last_tracking_status = downgraded_status
            stale_payload = TrackingEventPayload(
                order_id=order_id,
                order_status=last_order_status,
                tracking_status=downgraded_status,
                rider_location=None,
                location_timestamp=None,
                eta_minutes=None,
                eta_basis=None,
                event_timestamp=datetime.now(tz=timezone.utc),
            )
            # Ephemeral invalidation event (no id:) so stream cursor stays anchored.
            return (
                format_sse_frame(
                    event_name=TrackingEventName.RIDER_LOCATION_STALE.value,
                    data_json=stale_payload.model_dump_json(),
                ),
                False,
            )

        try:
            parsed_cursor = parse_stream_id(last_event_id)
            if parsed_cursor is not None and self._tracking_repo.is_configured:
                # Check authoritative DB status first so terminal orders never replay stale active GPS.
                current = await self._load_snapshot_payload(order_id)
                if current is None:
                    return
                if current.order_status in _TERMINAL_ORDER_STATUSES:
                    anchor_id = None
                    try:
                        anchor_id = await self._tracking_repo.get_latest_event_id(order_id)
                    except (RedisError, OSError, TimeoutError):
                        anchor_id = None
                    yield format_sse_frame(
                        event_name=TrackingEventName.SNAPSHOT.value,
                        data_json=current.model_dump_json(),
                        event_id=anchor_id,
                    )
                    return

                replayed: list[StoredTrackingEvent] = []
                cursor_found = False
                try:
                    replayed, cursor_found = await self._tracking_repo.read_events_after(
                        order_id=order_id,
                        last_event_id=last_event_id.strip(),  # type: ignore[union-attr]
                        limit=self._settings.tracking_stream_maxlen,
                    )
                except (RedisError, OSError, TimeoutError) as exc:
                    logger.warning(
                        "tracking_replay_failed order_id=%s error_type=%s",
                        order_id,
                        type(exc).__name__,
                    )

                if not cursor_found:
                    frame, is_terminal = await _emit_snapshot()
                    if frame is not None:
                        yield frame
                    if is_terminal:
                        return
                else:
                    last_sent_id = parsed_cursor
                    last_order_status = current.order_status
                    last_tracking_status = current.tracking_status
                    if current.location_timestamp is not None:
                        last_location_epoch = current.location_timestamp.timestamp()
                    for ev in replayed:
                        frame, is_terminal = _record_and_format(ev)
                        if frame is not None:
                            yield frame
                        if is_terminal:
                            return
            else:
                frame, is_terminal = await _emit_snapshot()
                if frame is not None:
                    yield frame
                if is_terminal:
                    return

            while time.monotonic() < deadline:
                if stop_check is not None and stop_check():
                    return
                if await request.is_disconnected():
                    return

                remaining = deadline - time.monotonic()
                wait_timeout = min(self._settings.tracking_heartbeat_seconds, max(0.01, remaining))
                waiting_for_stale = False
                if (
                    last_location_epoch is not None
                    and stale_notified_for_epoch != last_location_epoch
                    and last_order_status not in _TERMINAL_ORDER_STATUSES
                ):
                    remaining_fresh = (
                        float(self._settings.rider_location_freshness_seconds)
                        - (time.time() - last_location_epoch)
                        + 0.02
                    )
                    if remaining_fresh <= 0.0:
                        stale_frame, is_terminal = await _handle_stale_expiry()
                        if stale_frame is not None:
                            yield stale_frame
                        if is_terminal:
                            return
                        continue
                    if remaining_fresh <= wait_timeout:
                        wait_timeout = remaining_fresh
                        waiting_for_stale = True

                try:
                    msg: HubMessage = await asyncio.wait_for(
                        queue.get(),
                        timeout=wait_timeout,
                    )
                except TimeoutError:
                    if await request.is_disconnected():
                        return
                    if waiting_for_stale:
                        stale_frame, is_terminal = await _handle_stale_expiry()
                        if stale_frame is not None:
                            yield stale_frame
                        if is_terminal:
                            return
                        continue
                    heartbeat = TrackingHeartbeatPayload(
                        order_id=order_id,
                        timestamp=datetime.now(tz=timezone.utc),
                    )
                    yield format_sse_frame(
                        event_name=TrackingEventName.HEARTBEAT.value,
                        data_json=heartbeat.model_dump_json(),
                    )
                    continue

                if msg.kind == "resync":
                    if not self._tracking_repo.is_configured:
                        continue
                    cursor_str = (
                        f"{last_sent_id[0]}-{last_sent_id[1]}"
                        if last_sent_id is not None
                        else "0-0"
                    )
                    try:
                        missed, cursor_found = await self._tracking_repo.read_events_after(
                            order_id=order_id,
                            last_event_id=cursor_str,
                            limit=self._settings.tracking_stream_maxlen,
                        )
                    except (RedisError, OSError, TimeoutError):
                        continue
                    if (last_sent_id is not None and not cursor_found) or (
                        last_sent_id is None and not missed
                    ):
                        frame, is_terminal = await _emit_snapshot()
                        if frame is not None:
                            yield frame
                        if is_terminal:
                            return
                    else:
                        for ev in missed:
                            frame, is_terminal = _record_and_format(ev)
                            if frame is not None:
                                yield frame
                            if is_terminal:
                                return
                    continue

                if msg.event is not None:
                    frame, is_terminal = _record_and_format(msg.event)
                    if frame is not None:
                        yield frame
                    if is_terminal:
                        return
        except asyncio.CancelledError:
            raise
        finally:
            await self._tracking_hub.unsubscribe(order_id, queue)
