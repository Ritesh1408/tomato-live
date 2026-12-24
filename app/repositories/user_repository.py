"""Async persistence repository for User accounts."""

from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.user import User


class UserRepository:
    """Encapsulates SQLAlchemy queries for `users`."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, user_id: UUID) -> User | None:
        """Fetch a user by primary key UUID."""
        stmt = select(User).where(User.id == user_id)
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_by_ids(self, user_ids: list[UUID]) -> dict[UUID, User]:
        """Batch-fetch users by primary key UUIDs keyed by `id`."""
        if not user_ids:
            return {}
        stmt = select(User).where(User.id.in_(user_ids))
        result = await self._session.execute(stmt)
        return {user.id: user for user in result.scalars().all()}

    async def get_by_email(self, email: str) -> User | None:
        """Fetch a user by normalized lowercase email address."""
        stmt = select(User).where(User.email == email)
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def create(self, user: User) -> User:
        """Persist a new user row and flush so server defaults are populated."""
        self._session.add(user)
        await self._session.flush()
        await self._session.refresh(user)
        return user
