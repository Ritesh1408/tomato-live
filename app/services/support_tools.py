"""Strict allowlist of read-only backend tools callable during AI support chat."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import logging
import time
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ValidationError
from redis.exceptions import RedisError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.integrations.llm_provider import LLMToolDefinition
from app.models.order import Order, OrderStatus
from app.models.user import User, UserRole
from app.repositories.dispatch_repository import DispatchRepository
from app.repositories.order_repository import OrderRepository
from app.repositories.restaurant_repository import RestaurantRepository
from app.repositories.rider_location_repository import (
    RiderLocationRepository,
    StoredRiderLocation,
)
from app.repositories.tracking_repository import TrackingEventRepository
from app.repositories.user_repository import UserRepository
from app.schemas.support import (
    CustomerOrderSummary,
    DelayClassification,
    DelayClassificationOutput,
    GetCustomerOrdersArgs,
    OrderDetailsOutput,
    OrderIdToolArgs,
    OrderTrackingOutput,
    PaymentStatusOutput,
    RestaurantInfoOutput,
    SupportToolSource,
)
from app.services.delay_classifier import DelayClassifier, LocationSample
from app.services.eta_service import EtaService
from app.services.tracking_service import build_tracking_payload

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ToolExecutionResult:
    """Outcome of one executed (or rejected) backend support tool call."""

    tool_name: str
    ok: bool
    payload_json: str
    source: SupportToolSource | None
    duration_ms: float
    classification: DelayClassification | None = None
    escalation_required: bool = False


@dataclass(frozen=True, slots=True)
class _RegisteredTool:
    name: str
    description: str
    args_model: type[BaseModel]
    source_description: str
    handler: Callable[[BaseModel], Awaitable[tuple[Any, DelayClassification | None, bool]]]


class SupportToolExecutor:
    """Executes only explicitly registered, Pydantic-validated, read-only support tools.

    Enforces customer ownership inside PostgreSQL queries using the verified JWT `actor`.
    Never accepts `customer_id`, arbitrary SQL, shell commands, Python, or URLs.
    """

    def __init__(
        self,
        *,
        actor: User,
        session: AsyncSession,
        orders: OrderRepository,
        users: UserRepository,
        restaurants: RestaurantRepository,
        dispatch_jobs: DispatchRepository,
        locations: RiderLocationRepository,
        tracking_repo: TrackingEventRepository,
        eta_service: EtaService,
        delay_classifier: DelayClassifier,
        settings: Settings,
    ) -> None:
        self._actor = actor
        self._session = session
        self._orders = orders
        self._users = users
        self._restaurants = restaurants
        self._dispatch_jobs = dispatch_jobs
        self._locations = locations
        self._tracking_repo = tracking_repo
        self._eta_service = eta_service
        self._delay_classifier = delay_classifier
        self._settings = settings

        self._registry: dict[str, _RegisteredTool] = {
            "get_customer_orders": _RegisteredTool(
                name="get_customer_orders",
                description="List the authenticated customer's most recent orders.",
                args_model=GetCustomerOrdersArgs,
                source_description="Recent customer orders from PostgreSQL",
                handler=self._get_customer_orders,
            ),
            "get_order_details": _RegisteredTool(
                name="get_order_details",
                description="Retrieve customer-safe details for a specific authorized order ID.",
                args_model=OrderIdToolArgs,
                source_description="Authorized order record from PostgreSQL",
                handler=self._get_order_details,
            ),
            "get_order_tracking": _RegisteredTool(
                name="get_order_tracking",
                description="Retrieve live tracking status, fresh rider location, and straight-line ETA.",
                args_model=OrderIdToolArgs,
                source_description="Live order tracking and straight-line Haversine ETA service",
                handler=self._get_order_tracking,
            ),
            "get_payment_status": _RegisteredTool(
                name="get_payment_status",
                description="Retrieve authoritative payment settlement status for an authorized order.",
                args_model=OrderIdToolArgs,
                source_description="Authoritative payment status from PostgreSQL orders table",
                handler=self._get_payment_status,
            ),
            "classify_delivery_delay": _RegisteredTool(
                name="classify_delivery_delay",
                description="Deterministically classify delivery delay causes using timestamps and dispatch evidence.",
                args_model=OrderIdToolArgs,
                source_description="Deterministic delivery delay classifier (orders, dispatch, tracking)",
                handler=self._classify_delivery_delay,
            ),
            "get_restaurant_information": _RegisteredTool(
                name="get_restaurant_information",
                description="Retrieve safe existing restaurant name and pickup address for an authorized order.",
                args_model=OrderIdToolArgs,
                source_description="Restaurant profile from PostgreSQL",
                handler=self._get_restaurant_information,
            ),
        }

    def definitions(self) -> list[LLMToolDefinition]:
        """Return JSON-Schema tool definitions for the LLM provider."""
        return [
            LLMToolDefinition(
                name=tool.name,
                description=tool.description,
                parameters=tool.args_model.model_json_schema(),
            )
            for tool in self._registry.values()
        ]

    async def execute(self, *, name: str, raw_arguments: dict[str, Any]) -> ToolExecutionResult:
        """Validate tool name and arguments, enforce timeout, and return structured JSON output."""
        started = time.perf_counter()
        tool = self._registry.get(name)
        if tool is None:
            logger.warning("support_tool_rejected reason=unknown_tool tool=%s", name[:64])
            return ToolExecutionResult(
                tool_name=name,
                ok=False,
                payload_json=json.dumps({"error": "UNKNOWN_TOOL"}),
                source=None,
                duration_ms=(time.perf_counter() - started) * 1000.0,
            )

        try:
            validated_args = tool.args_model.model_validate(raw_arguments)
        except ValidationError:
            logger.warning("support_tool_rejected reason=invalid_args tool=%s", tool.name)
            return ToolExecutionResult(
                tool_name=tool.name,
                ok=False,
                payload_json=json.dumps({"error": "INVALID_TOOL_ARGUMENTS"}),
                source=None,
                duration_ms=(time.perf_counter() - started) * 1000.0,
            )

        try:
            output, classification, escalation = await asyncio.wait_for(
                tool.handler(validated_args),
                timeout=self._settings.support_tool_timeout_seconds,
            )
        except TimeoutError:
            logger.warning("support_tool_timeout tool=%s", tool.name)
            return ToolExecutionResult(
                tool_name=tool.name,
                ok=False,
                payload_json=json.dumps({"error": "TOOL_TIMEOUT"}),
                source=None,
                duration_ms=(time.perf_counter() - started) * 1000.0,
            )
        except LookupError:
            return ToolExecutionResult(
                tool_name=tool.name,
                ok=False,
                payload_json=json.dumps({"error": "ORDER_NOT_FOUND"}),
                source=None,
                duration_ms=(time.perf_counter() - started) * 1000.0,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "support_tool_failed tool=%s error_type=%s",
                tool.name,
                type(exc).__name__,
            )
            return ToolExecutionResult(
                tool_name=tool.name,
                ok=False,
                payload_json=json.dumps({"error": "TOOL_EXECUTION_FAILED"}),
                source=None,
                duration_ms=(time.perf_counter() - started) * 1000.0,
            )

        if isinstance(output, BaseModel):
            payload_json = output.model_dump_json()
        elif isinstance(output, list):
            payload_json = json.dumps(
                [item.model_dump(mode="json") if isinstance(item, BaseModel) else item for item in output],
                separators=(",", ":"),
            )
        else:
            payload_json = json.dumps(output, separators=(",", ":"), default=str)

        return ToolExecutionResult(
            tool_name=tool.name,
            ok=True,
            payload_json=payload_json,
            source=SupportToolSource(tool=tool.name, description=tool.source_description),
            duration_ms=(time.perf_counter() - started) * 1000.0,
            classification=classification,
            escalation_required=escalation,
        )

    async def _load_authorized_order(self, order_id: UUID) -> Order:
        if self._actor.role == UserRole.ADMIN:
            order = await self._orders.get_by_id(order_id)
        else:
            order = await self._orders.get_by_id_for_customer(order_id, self._actor.id)
        if order is None:
            raise LookupError("Order not found.")
        return order

    async def _load_rider_snapshot(self, order: Order) -> StoredRiderLocation | None:
        if (
            order.assigned_rider_id is None
            or order.status in {OrderStatus.DELIVERED, OrderStatus.CANCELLED}
            or not self._locations.is_configured
        ):
            return None
        try:
            return await self._locations.get_location_snapshot(order.assigned_rider_id)
        except (RedisError, OSError, TimeoutError):
            return None

    async def _get_customer_orders(
        self,
        args: BaseModel,
    ) -> tuple[list[CustomerOrderSummary], None, bool]:
        assert isinstance(args, GetCustomerOrdersArgs)
        if self._actor.role == UserRole.ADMIN:
            return [], None, False
        rows = await self._orders.list_recent_for_customer(self._actor.id, limit=args.limit)
        restaurant_ids = list({order.restaurant_id for order in rows})
        restaurants_by_id = await self._users.get_by_ids(restaurant_ids)
        summaries: list[CustomerOrderSummary] = []
        for order in rows:
            restaurant = restaurants_by_id.get(order.restaurant_id)
            summaries.append(
                CustomerOrderSummary(
                    order_id=order.id,
                    status=order.status,
                    payment_status=order.payment_status,
                    restaurant_name=restaurant.full_name if restaurant is not None else "Unknown Restaurant",
                    total=order.total,
                    currency=order.currency,
                    created_at=order.created_at,
                )
            )
        return summaries, None, False

    async def _get_order_details(
        self,
        args: BaseModel,
    ) -> tuple[OrderDetailsOutput, None, bool]:
        assert isinstance(args, OrderIdToolArgs)
        order = await self._load_authorized_order(args.order_id)
        restaurant = await self._users.get_by_id(order.restaurant_id)
        return (
            OrderDetailsOutput(
                order_id=order.id,
                status=order.status,
                payment_status=order.payment_status,
                restaurant_name=restaurant.full_name if restaurant is not None else "Unknown Restaurant",
                total=order.total,
                currency=order.currency,
                delivery_address=order.delivery_address,
                has_assigned_rider=order.assigned_rider_id is not None,
                created_at=order.created_at,
                updated_at=order.updated_at,
            ),
            None,
            False,
        )

    async def _get_order_tracking(
        self,
        args: BaseModel,
    ) -> tuple[OrderTrackingOutput, None, bool]:
        assert isinstance(args, OrderIdToolArgs)
        order = await self._load_authorized_order(args.order_id)
        restaurant_profile = await self._restaurants.get_active_profile_by_user_id(
            order.restaurant_id
        )
        rider_snapshot = await self._load_rider_snapshot(order)
        tracking = build_tracking_payload(
            order=order,
            restaurant_profile=restaurant_profile,
            rider_snapshot=rider_snapshot,
            eta_service=self._eta_service,
            freshness_seconds=self._settings.rider_location_freshness_seconds,
            now=datetime.now(tz=timezone.utc),
        )
        return (
            OrderTrackingOutput(
                order_id=tracking.order_id,
                order_status=tracking.order_status,
                tracking_status=tracking.tracking_status,
                rider_location=tracking.rider_location,
                location_timestamp=tracking.location_timestamp,
                eta_minutes=tracking.eta_minutes,
                eta_basis=tracking.eta_basis,
            ),
            None,
            False,
        )

    async def _get_payment_status(
        self,
        args: BaseModel,
    ) -> tuple[PaymentStatusOutput, None, bool]:
        assert isinstance(args, OrderIdToolArgs)
        order = await self._load_authorized_order(args.order_id)
        return (
            PaymentStatusOutput(
                order_id=order.id,
                payment_status=order.payment_status,
                total=order.total,
                currency=order.currency,
            ),
            None,
            False,
        )

    async def _classify_delivery_delay(
        self,
        args: BaseModel,
    ) -> tuple[DelayClassificationOutput, DelayClassification, bool]:
        assert isinstance(args, OrderIdToolArgs)
        order = await self._load_authorized_order(args.order_id)
        dispatch_job = await self._dispatch_jobs.get_by_order_id(order.id)
        restaurant_profile = await self._restaurants.get_active_profile_by_user_id(
            order.restaurant_id
        )
        rider_snapshot = await self._load_rider_snapshot(order)
        now = datetime.now(tz=timezone.utc)

        tracking = build_tracking_payload(
            order=order,
            restaurant_profile=restaurant_profile,
            rider_snapshot=rider_snapshot,
            eta_service=self._eta_service,
            freshness_seconds=self._settings.rider_location_freshness_seconds,
            now=now,
        )

        location_samples: list[LocationSample] = []
        picked_up_at: datetime | None = None
        if self._tracking_repo.is_configured:
            try:
                recent_events = await self._tracking_repo.read_recent_events(
                    order_id=order.id,
                    count=50,
                )
            except (RedisError, OSError, TimeoutError):
                recent_events = []
            for ev in recent_events:
                try:
                    parsed = json.loads(ev.payload_json)
                except ValueError:
                    continue
                if not isinstance(parsed, dict):
                    continue
                if (
                    picked_up_at is None
                    and parsed.get("order_status") == OrderStatus.PICKED_UP.value
                    and isinstance(parsed.get("event_timestamp"), str)
                ):
                    try:
                        picked_up_at = datetime.fromisoformat(
                            parsed["event_timestamp"].replace("Z", "+00:00")
                        )
                    except ValueError:
                        pass
                loc = parsed.get("rider_location")
                raw_ts = parsed.get("location_timestamp")
                if (
                    isinstance(loc, dict)
                    and isinstance(loc.get("lat"), (int, float))
                    and isinstance(loc.get("lng"), (int, float))
                    and isinstance(raw_ts, str)
                ):
                    try:
                        ts = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
                        location_samples.append(
                            LocationSample(
                                lat=float(loc["lat"]),
                                lng=float(loc["lng"]),
                                timestamp=ts,
                            )
                        )
                    except ValueError:
                        continue

        result = self._delay_classifier.classify(
            order=order,
            dispatch_job=dispatch_job,
            rider_snapshot=rider_snapshot,
            location_samples=location_samples,
            picked_up_at=picked_up_at,
            current_eta_minutes=tracking.eta_minutes,
            now=now,
        )
        return result, result.classification, result.escalation_required

    async def _get_restaurant_information(
        self,
        args: BaseModel,
    ) -> tuple[RestaurantInfoOutput, None, bool]:
        assert isinstance(args, OrderIdToolArgs)
        order = await self._load_authorized_order(args.order_id)
        restaurant = await self._users.get_by_id(order.restaurant_id)
        profile = await self._restaurants.get_active_profile_by_user_id(order.restaurant_id)
        return (
            RestaurantInfoOutput(
                restaurant_name=restaurant.full_name if restaurant is not None else "Unknown Restaurant",
                pickup_address=profile.pickup_address if profile is not None else None,
                has_pickup_location=(
                    profile is not None
                    and profile.pickup_latitude is not None
                    and profile.pickup_longitude is not None
                ),
            ),
            None,
            False,
        )
