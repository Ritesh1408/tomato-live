"""Async persistence repository for payment webhook events with atomic idempotency."""

from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.payment_webhook_event import PaymentWebhookEvent, WebhookEventOutcome


class PaymentWebhookEventRepository:
    """Encapsulates SQLAlchemy queries and atomic inserts for `payment_webhook_events`."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_provider_event_id(
        self,
        provider_event_id: str,
    ) -> PaymentWebhookEvent | None:
        """Fetch a persisted webhook event record by provider event ID."""
        stmt = select(PaymentWebhookEvent).where(
            PaymentWebhookEvent.provider_event_id == provider_event_id
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def insert_event_idempotent(
        self,
        *,
        provider_event_id: str,
        event_type: str,
        payload_sha256: str,
        outcome: WebhookEventOutcome,
        provider_timestamp: int,
        order_id: UUID | None = None,
    ) -> PaymentWebhookEvent | None:
        """Atomically claim a unique provider event ID or return None on conflict."""
        stmt = (
            pg_insert(PaymentWebhookEvent)
            .values(
                id=uuid4(),
                provider_event_id=provider_event_id,
                event_type=event_type,
                order_id=order_id,
                amount=None,
                payload_sha256=payload_sha256,
                outcome=outcome,
                provider_timestamp=provider_timestamp,
            )
            .on_conflict_do_nothing(
                index_elements=["provider_event_id"],
            )
            .returning(PaymentWebhookEvent)
        )
        result = await self._session.execute(stmt)
        return result.scalar_one_or_none()

    async def flush_and_refresh(
        self,
        event: PaymentWebhookEvent,
    ) -> PaymentWebhookEvent:
        """Flush pending ORM mutations within the active transaction and refresh."""
        await self._session.flush()
        await self._session.refresh(event)
        return event
