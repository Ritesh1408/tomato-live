"""Async PostgreSQL repository for RiderProfile metadata."""

from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.rider_profile import RiderProfile
from app.models.user import User, UserRole


class RiderRepository:
    """Encapsulates SQLAlchemy queries for `rider_profiles`."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create_profile(self, profile: RiderProfile) -> RiderProfile:
        """Persist a new RiderProfile row within the active transaction."""
        self._session.add(profile)
        await self._session.flush()
        await self._session.refresh(profile)
        return profile

    async def get_active_profile_by_user_id(self, rider_id: UUID) -> RiderProfile | None:
        """Fetch a rider profile only when its linked user exists, is active, and is a RIDER."""
        stmt = (
            select(RiderProfile)
            .join(User, User.id == RiderProfile.user_id)
            .where(
                RiderProfile.user_id == rider_id,
                User.is_active.is_(True),
                User.role == UserRole.RIDER,
            )
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_active_profile_for_update(self, rider_id: UUID) -> RiderProfile | None:
        """Fetch and lock a rider profile row `FOR UPDATE` for atomic capacity checks."""
        stmt = (
            select(RiderProfile)
            .join(User, User.id == RiderProfile.user_id)
            .where(
                RiderProfile.user_id == rider_id,
                User.is_active.is_(True),
                User.role == UserRole.RIDER,
            )
            .with_for_update(of=RiderProfile)
            .execution_options(populate_existing=True)
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_available_active_profiles(
        self,
        rider_ids: list[UUID],
    ) -> dict[UUID, RiderProfile]:
        """Return PostgreSQL-authoritative available active RIDER profiles by user_id."""
        if not rider_ids:
            return {}
        stmt = (
            select(RiderProfile)
            .join(User, User.id == RiderProfile.user_id)
            .where(
                RiderProfile.user_id.in_(rider_ids),
                RiderProfile.is_available.is_(True),
                User.is_active.is_(True),
                User.role == UserRole.RIDER,
            )
        )
        result = await self._session.execute(stmt)
        return {profile.user_id: profile for profile in result.scalars().all()}
