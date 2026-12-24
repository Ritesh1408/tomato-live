"""Evaluator actor provisioning service gated strictly by `EVAL_ACTORS_ENABLED`."""

from datetime import datetime, timezone
from decimal import Decimal
import logging
import math
import secrets
from uuid import UUID, uuid4

from redis.exceptions import RedisError
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.errors import NotFoundError, ServiceUnavailableError
from app.core.config import Settings
from app.core.security import create_access_token, hash_password_async
from app.models.restaurant_profile import RestaurantProfile
from app.models.rider_profile import RiderProfile
from app.models.user import User, UserRole
from app.repositories.rider_location_repository import RiderLocationRepository
from app.schemas.eval import (
    EvalActorsRequest,
    EvalActorsResponse,
    EvalActorWithToken,
    EvalRiderActor,
)

logger = logging.getLogger(__name__)

_COORD_QUANT = Decimal("0.000001")
_KM_PER_DEG_LAT = 111.32


def _nearby_rider_point(
    *,
    center_lat: float,
    center_lng: float,
    index: int,
    total: int,
) -> tuple[float, float]:
    """Deterministically spread riders around `center` within ~0.15-1.2 km (inside 5 km radius)."""
    ring_fraction = ((index % 10) + 1) / 10.0
    distance_km = 0.15 + 1.05 * ring_fraction
    angle_rad = (2.0 * math.pi * index) / max(1, total)

    delta_lat = (distance_km * math.cos(angle_rad)) / _KM_PER_DEG_LAT
    cos_lat = max(0.05, abs(math.cos(math.radians(center_lat))))
    delta_lng = (distance_km * math.sin(angle_rad)) / (_KM_PER_DEG_LAT * cos_lat)

    lat = max(-90.0, min(90.0, center_lat + delta_lat))
    lng = center_lng + delta_lng
    if lng > 180.0:
        lng -= 360.0
    elif lng < -180.0:
        lng += 360.0
    lng = max(-180.0, min(180.0, lng))
    return round(lat, 6), round(lng, 6)


class EvalService:
    """Provisions evaluator actor batches atomically using existing models and JWT auth.

    Disabled by default (`EVAL_ACTORS_ENABLED=false`). Each invocation creates a new
    set of unique actor records (repeated calls are intentionally not idempotent).
    """

    def __init__(
        self,
        *,
        session: AsyncSession,
        locations: RiderLocationRepository,
        settings: Settings,
    ) -> None:
        self._session = session
        self._locations = locations
        self._settings = settings

    async def provision_actors(self, payload: EvalActorsRequest) -> EvalActorsResponse:
        """Create riders, restaurants, and customers atomically and seed nearby Redis GEO coords."""
        if not self._settings.eval_actors_enabled:
            raise NotFoundError(
                message="Evaluator actor provisioning is disabled.",
                code="EVAL_ACTORS_DISABLED",
            )

        if payload.riders > 0:
            if not self._locations.is_configured:
                raise ServiceUnavailableError(
                    message="Rider location service is not configured.",
                    code="REDIS_UNCONFIGURED",
                )
            try:
                await self._locations.ping()
            except (RedisError, OSError, TimeoutError) as exc:
                logger.error(
                    "eval_actor_redis_preflight_failed error_type=%s",
                    type(exc).__name__,
                )
                raise ServiceUnavailableError(
                    message="Rider location service is temporarily unavailable.",
                    code="LOCATION_STORE_UNAVAILABLE",
                ) from exc

        # Verify JWT signing secret is available before inserting rows.
        self._settings.require_jwt_secret_key()

        # Single cryptographically random unusable password per batch hashed once with Argon2id
        # (never returned, never logged, never hardcoded). Actors authenticate via minted JWTs.
        batch_id = uuid4().hex[:10]
        unusable_hash = await hash_password_async(f"!eval-no-login-{secrets.token_urlsafe(32)}")

        rider_ids: list[UUID] = []
        restaurant_ids: list[UUID] = []
        customer_ids: list[UUID] = []
        new_rows: list[object] = []

        rest_lat = Decimal(str(payload.near.lat)).quantize(_COORD_QUANT)
        rest_lng = Decimal(str(payload.near.lng)).quantize(_COORD_QUANT)

        for idx in range(payload.riders):
            uid = uuid4()
            rider_ids.append(uid)
            new_rows.append(
                User(
                    id=uid,
                    email=f"eval-rider-{batch_id}-{idx}@eval.example.com",
                    full_name=f"Eval Rider {idx + 1}",
                    password_hash=unusable_hash,
                    role=UserRole.RIDER,
                    is_active=True,
                )
            )
            new_rows.append(
                RiderProfile(
                    user_id=uid,
                    is_available=True,
                    capacity=payload.rider_capacity,
                )
            )

        for idx in range(payload.restaurants):
            uid = uuid4()
            restaurant_ids.append(uid)
            new_rows.append(
                User(
                    id=uid,
                    email=f"eval-restaurant-{batch_id}-{idx}@eval.example.com",
                    full_name=f"Eval Restaurant {idx + 1}",
                    password_hash=unusable_hash,
                    role=UserRole.RESTAURANT,
                    is_active=True,
                )
            )
            new_rows.append(
                RestaurantProfile(
                    user_id=uid,
                    pickup_latitude=rest_lat,
                    pickup_longitude=rest_lng,
                    pickup_address=f"Eval Kitchen {idx + 1}",
                )
            )

        for idx in range(payload.customers):
            uid = uuid4()
            customer_ids.append(uid)
            new_rows.append(
                User(
                    id=uid,
                    email=f"eval-customer-{batch_id}-{idx}@eval.example.com",
                    full_name=f"Eval Customer {idx + 1}",
                    password_hash=unusable_hash,
                    role=UserRole.CUSTOMER,
                    is_active=True,
                )
            )

        try:
            self._session.add_all(new_rows)
            await self._session.commit()
        except Exception:
            await self._session.rollback()
            raise

        created_user_ids = [*rider_ids, *restaurant_ids, *customer_ids]
        seeded_rider_ids: list[UUID] = []

        # Seed nearby rider GPS locations in Redis and mint JWTs; run scoped compensating
        # cleanup on any failure so partial actor batches and usable tokens are never returned.
        try:
            if rider_ids:
                now = datetime.now(tz=timezone.utc)
                for idx, rid in enumerate(rider_ids):
                    lat, lng = _nearby_rider_point(
                        center_lat=payload.near.lat,
                        center_lng=payload.near.lng,
                        index=idx,
                        total=len(rider_ids),
                    )
                    # Record ID before write so a timeout after server execution is still cleaned up.
                    seeded_rider_ids.append(rid)
                    await self._locations.update_location(
                        rider_id=rid,
                        lat=lat,
                        lng=lng,
                        recorded_at=now,
                        is_available=True,
                        capacity=payload.rider_capacity,
                    )

            riders_out = [
                EvalRiderActor(
                    id=rid,
                    token=create_access_token(
                        subject=rid,
                        role=UserRole.RIDER.value,
                        settings=self._settings,
                    )[0],
                    capacity=payload.rider_capacity,
                )
                for rid in rider_ids
            ]
            restaurants_out = [
                EvalActorWithToken(
                    id=rid,
                    token=create_access_token(
                        subject=rid,
                        role=UserRole.RESTAURANT.value,
                        settings=self._settings,
                    )[0],
                )
                for rid in restaurant_ids
            ]
            customers_out = [
                EvalActorWithToken(
                    id=cid,
                    token=create_access_token(
                        subject=cid,
                        role=UserRole.CUSTOMER.value,
                        settings=self._settings,
                    )[0],
                )
                for cid in customer_ids
            ]
        except (RedisError, OSError, TimeoutError) as exc:
            logger.error(
                "eval_actor_location_seed_failed batch_id=%s error_type=%s",
                batch_id,
                type(exc).__name__,
            )
            await self._compensate_failed_batch(
                batch_id=batch_id,
                created_user_ids=created_user_ids,
                seeded_rider_ids=seeded_rider_ids,
            )
            raise ServiceUnavailableError(
                message="Rider location service is temporarily unavailable.",
                code="LOCATION_STORE_UNAVAILABLE",
            ) from exc
        except Exception:
            await self._compensate_failed_batch(
                batch_id=batch_id,
                created_user_ids=created_user_ids,
                seeded_rider_ids=seeded_rider_ids,
            )
            raise

        logger.info(
            "eval_actors_provisioned batch_id=%s riders=%s restaurants=%s customers=%s capacity=%s",
            batch_id,
            len(riders_out),
            len(restaurants_out),
            len(customers_out),
            payload.rider_capacity,
        )
        return EvalActorsResponse(
            riders=riders_out,
            restaurants=restaurants_out,
            customers=customers_out,
        )

    async def _compensate_failed_batch(
        self,
        *,
        batch_id: str,
        created_user_ids: list[UUID],
        seeded_rider_ids: list[UUID],
    ) -> None:
        """Best-effort cleanup strictly scoped to IDs created by the failed invocation."""
        if seeded_rider_ids:
            try:
                await self._locations.remove_rider_locations(seeded_rider_ids)
            except Exception as cleanup_exc:  # noqa: BLE001
                logger.error(
                    "eval_actor_redis_compensation_failed batch_id=%s error_type=%s",
                    batch_id,
                    type(cleanup_exc).__name__,
                )
        if created_user_ids:
            try:
                await self._session.rollback()
                # Foreign keys on rider_profiles and restaurant_profiles use ON DELETE CASCADE.
                await self._session.execute(
                    delete(User).where(User.id.in_(created_user_ids))
                )
                await self._session.commit()
            except Exception as cleanup_exc:  # noqa: BLE001
                await self._session.rollback()
                logger.error(
                    "eval_actor_db_compensation_failed batch_id=%s error_type=%s",
                    batch_id,
                    type(cleanup_exc).__name__,
                )
