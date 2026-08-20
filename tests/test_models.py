from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError, StatementError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Delivery, DeliveryAttempt, DeliveryStatus, Event, Subscription


async def test_naive_datetimes_are_rejected_at_the_column(db: AsyncSession) -> None:
    """UTCDateTime refuses naive values so timezone bugs fail loudly.

    SQLAlchemy may wrap the TypeDecorator's ValueError in a StatementError
    during flush; either is acceptable as long as the naive datetime never
    reaches the database.
    """
    event = Event(event_type="order.created", payload={"id": 1})
    event.received_at = datetime(2026, 8, 20, 12, 0)  # no tzinfo
    db.add(event)
    with pytest.raises((ValueError, StatementError), match="Naive datetimes"):
        await db.flush()


async def test_idempotency_key_is_unique(db: AsyncSession) -> None:
    db.add(Event(event_type="a", payload={}, idempotency_key="k1"))
    await db.commit()
    db.add(Event(event_type="b", payload={}, idempotency_key="k1"))
    with pytest.raises(IntegrityError):
        await db.commit()


async def test_attempt_numbers_are_unique_per_delivery(db: AsyncSession) -> None:
    """A double-recorded attempt must be a database error, not a data bug."""
    sub = Subscription(name="s", target_url="https://x.test/hook", secret="sec")
    event = Event(event_type="a", payload={})
    db.add_all([sub, event])
    await db.flush()
    delivery = Delivery(event_id=event.id, subscription_id=sub.id)
    db.add(delivery)
    await db.flush()
    db.add(DeliveryAttempt(delivery_id=delivery.id, attempt_number=1, duration_ms=5))
    await db.commit()
    db.add(DeliveryAttempt(delivery_id=delivery.id, attempt_number=1, duration_ms=7))
    with pytest.raises(IntegrityError):
        await db.commit()


async def test_delivery_defaults_to_pending_with_zero_attempts(
    db: AsyncSession,
) -> None:
    sub = Subscription(name="s", target_url="https://x.test/hook", secret="sec")
    event = Event(event_type="a", payload={})
    db.add_all([sub, event])
    await db.flush()
    db.add(Delivery(event_id=event.id, subscription_id=sub.id))
    await db.commit()

    delivery = (await db.execute(select(Delivery))).scalar_one()
    assert delivery.status is DeliveryStatus.PENDING
    assert delivery.attempt_count == 0
    assert delivery.completed_at is None
    assert delivery.created_at.tzinfo is not None


async def test_json_payload_round_trips_nested_structures(db: AsyncSession) -> None:
    payload = {"order": {"id": 7, "lines": [1, 2, 3]}, "ok": True}
    db.add(Event(event_type="order.created", payload=payload))
    await db.commit()
    stored = (await db.execute(select(Event))).scalar_one()
    assert stored.payload == payload


async def test_event_types_wildcard_is_stored_as_a_json_array(
    db: AsyncSession,
) -> None:
    db.add(
        Subscription(
            name="all", target_url="https://x.test/h", secret="s", event_types=["*"]
        )
    )
    await db.commit()
    sub = (await db.execute(select(Subscription))).scalar_one()
    assert sub.event_types == ["*"]


async def test_next_attempt_at_accepts_a_future_utc_instant(db: AsyncSession) -> None:
    sub = Subscription(name="s", target_url="https://x.test/hook", secret="sec")
    event = Event(event_type="a", payload={})
    db.add_all([sub, event])
    await db.flush()
    when = datetime.now(UTC) + timedelta(seconds=30)
    db.add(Delivery(event_id=event.id, subscription_id=sub.id, next_attempt_at=when))
    await db.commit()
    delivery = (await db.execute(select(Delivery))).scalar_one()
    assert delivery.next_attempt_at is not None
    assert delivery.next_attempt_at.tzinfo is not None
