"""Async PostgreSQL repository for RestaurantProfile pickup coordinates."""

from decimal import Decimal
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.restaurant_profile import RestaurantProfile
from app.models.user import User, UserRole


class RestaurantRepository:
    """Encapsulates SQLAlchemy queries and atomic upserts for `restaurant_profiles`."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create_profile(self, profile: RestaurantProfile) -> RestaurantProfile:
        """Persist a new RestaurantProfile row within the active transaction."""
        self._session.add(profile)
        await self._session.flush()
        await self._session.refresh(profile)
        return profile

    async def get_active_restaurant_user(self, restaurant_id: UUID) -> User | None:
        """Return the active RESTAURANT user matching `restaurant_id`, if any."""
        stmt = select(User).where(
            User.id == restaurant_id,
            User.is_active.is_(True),
            User.role == UserRole.RESTAURANT,
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_active_profile_by_user_id(
        self,
        restaurant_id: UUID,
    ) -> RestaurantProfile | None:
        """Fetch a restaurant profile when its linked user exists, is active, and is a RESTAURANT."""
        stmt = (
            select(RestaurantProfile)
            .join(User, User.id == RestaurantProfile.user_id)
            .where(
                RestaurantProfile.user_id == restaurant_id,
                User.is_active.is_(True),
                User.role == UserRole.RESTAURANT,
            )
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_profiles_by_user_ids(
        self,
        restaurant_ids: list[UUID],
    ) -> dict[UUID, RestaurantProfile]:
        """Batch-fetch active restaurant profiles keyed by `user_id`."""
        if not restaurant_ids:
            return {}
        stmt = (
            select(RestaurantProfile)
            .join(User, User.id == RestaurantProfile.user_id)
            .where(
                RestaurantProfile.user_id.in_(restaurant_ids),
                User.is_active.is_(True),
                User.role == UserRole.RESTAURANT,
            )
        )
        result = await self._session.execute(stmt)
        return {profile.user_id: profile for profile in result.scalars().all()}

    async def upsert_pickup_location(
        self,
        *,
        restaurant_id: UUID,
        pickup_latitude: Decimal,
        pickup_longitude: Decimal,
        update_address: bool = False,
        pickup_address: str | None = None,
    ) -> RestaurantProfile:
        """Atomically create or update a restaurant's pickup coordinates."""
        insert_values: dict[str, object] = {
            "user_id": restaurant_id,
            "pickup_latitude": pickup_latitude,
            "pickup_longitude": pickup_longitude,
        }
        update_values: dict[str, object] = {
            "pickup_latitude": pickup_latitude,
            "pickup_longitude": pickup_longitude,
            "updated_at": func.now(),
        }
        if update_address:
            insert_values["pickup_address"] = pickup_address
            update_values["pickup_address"] = pickup_address

        stmt = (
            pg_insert(RestaurantProfile)
            .values(**insert_values)
            .on_conflict_do_update(
                index_elements=["user_id"],
                set_=update_values,
            )
            .returning(RestaurantProfile)
            .execution_options(populate_existing=True)
        )
        result = await self._session.execute(stmt)
        profile = result.scalar_one()
        await self._session.flush()
        return profile
