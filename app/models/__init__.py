"""SQLAlchemy ORM models package.

Import future domain model modules here so Alembic autogenerate discovers them
through `Base.metadata`.
"""

from app.models.base import Base, TimestampMixin

__all__ = ["Base", "TimestampMixin"]
