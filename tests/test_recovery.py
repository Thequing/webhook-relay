"""The recovery sweep.

Two things can strand work: a worker killed mid-delivery, and a scheduled
retry lost with the broker. Both are recoverable from the database alone,
which is the point of keeping delivery state in Postgres rather than Redis.
"""

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Delivery, DeliveryStatus, Event, Subscription


def _recover() -> dict[str, int]:
    from app.database import SyncSessionLocal
    from app.tasks import _recover as run

    with SyncSessionLocal() as session:
        return run(session)


@pytest.fixture(autouse=True)
def _no_broker(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Capture re-enqueues instead of reaching for a broker.

    Every test in this file cares about which rows the sweep decided to
    requeue, never about Celery. Tests that assert on the calls take the
    ``scheduled`` fixture; the rest simply stay off the network.
    """
    calls: list[int] = []
    monkeypatch.setattr(
        "app.tasks._schedule_retry",
        lambda delivery_id, delay: calls.append(delivery_id),
    )
    return calls


@pytest.fixture
def scheduled(_no_broker: list[int]) -> list[int]:
    return _no_broker


@pytest.fixture
async def event(db: AsyncSession) -> Event:
    row = Event(event_type="order.created", payload={})
    db.add(row)
    await db.commit()
    await db.refresh(row)
    return row


async def test_a_stranded_in_flight_delivery_returns_to_pending(
    db: AsyncSession, event: Event, subscription: Subscription
) -> None:
    """The worker was killed mid-delivery; nothing else would free this row."""
    stale = Delivery(
        event_id=event.id,
        subscription_id=subscription.id,
        status=DeliveryStatus.IN_FLIGHT,
        created_at=datetime.now(UTC) - timedelta(hours=1),
    )
    db.add(stale)
    await db.commit()

    assert _recover()["unstalled"] == 1

    await db.refresh(stale)
    assert stale.status is DeliveryStatus.PENDING


async def test_an_unstalled_delivery_is_also_put_back_on_the_queue(
    db: AsyncSession, event: Event, subscription: Subscription, scheduled: list[int]
) -> None:
    """Freeing the row is only half the job — something must run it."""
    stale = Delivery(
        event_id=event.id,
        subscription_id=subscription.id,
        status=DeliveryStatus.IN_FLIGHT,
        created_at=datetime.now(UTC) - timedelta(hours=1),
    )
    db.add(stale)
    await db.commit()

    assert _recover() == {"unstalled": 1, "requeued": 1}
    assert scheduled == [stale.id]


async def test_a_recently_in_flight_delivery_is_left_alone(
    db: AsyncSession, event: Event, subscription: Subscription, scheduled: list[int]
) -> None:
    fresh = Delivery(
        event_id=event.id,
        subscription_id=subscription.id,
        status=DeliveryStatus.IN_FLIGHT,
    )
    db.add(fresh)
    await db.commit()

    assert _recover()["unstalled"] == 0
    assert scheduled == []

    await db.refresh(fresh)
    assert fresh.status is DeliveryStatus.IN_FLIGHT


async def test_an_overdue_pending_delivery_is_requeued(
    db: AsyncSession, event: Event, subscription: Subscription, scheduled: list[int]
) -> None:
    """The scheduled task vanished with the broker; the row is the backup."""
    overdue = Delivery(
        event_id=event.id,
        subscription_id=subscription.id,
        status=DeliveryStatus.PENDING,
        attempt_count=1,
        next_attempt_at=datetime.now(UTC) - timedelta(minutes=5),
    )
    db.add(overdue)
    await db.commit()

    assert _recover()["requeued"] == 1
    assert scheduled == [overdue.id]


async def test_a_future_pending_delivery_is_not_requeued(
    db: AsyncSession, event: Event, subscription: Subscription, scheduled: list[int]
) -> None:
    future = Delivery(
        event_id=event.id,
        subscription_id=subscription.id,
        status=DeliveryStatus.PENDING,
        attempt_count=1,
        next_attempt_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    db.add(future)
    await db.commit()

    assert _recover()["requeued"] == 0
    assert scheduled == []


async def test_a_pending_delivery_with_no_schedule_is_not_requeued(
    db: AsyncSession, event: Event, subscription: Subscription, scheduled: list[int]
) -> None:
    """A freshly ingested row already has a task in flight from the request."""
    just_created = Delivery(
        event_id=event.id,
        subscription_id=subscription.id,
        status=DeliveryStatus.PENDING,
    )
    db.add(just_created)
    await db.commit()

    assert _recover() == {"unstalled": 0, "requeued": 0}
    assert scheduled == []


async def test_completed_deliveries_are_never_touched(
    db: AsyncSession, event: Event, subscription: Subscription, scheduled: list[int]
) -> None:
    done = Delivery(
        event_id=event.id,
        subscription_id=subscription.id,
        status=DeliveryStatus.SUCCEEDED,
        completed_at=datetime.now(UTC),
    )
    dead = Delivery(
        event_id=event.id,
        subscription_id=subscription.id,
        status=DeliveryStatus.DEAD,
        attempt_count=5,
        completed_at=datetime.now(UTC) - timedelta(hours=2),
    )
    db.add_all([done, dead])
    await db.commit()

    assert _recover() == {"unstalled": 0, "requeued": 0}
    assert scheduled == []
