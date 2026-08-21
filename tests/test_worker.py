import httpx
import pytest
import respx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Delivery, DeliveryAttempt, DeliveryStatus, Event, Subscription

TARGET = "https://subscriber.test/hook"


@pytest.fixture
async def delivery(db: AsyncSession, subscription: Subscription) -> Delivery:
    event = Event(event_type="order.created", payload={"id": 1})
    db.add(event)
    await db.flush()
    row = Delivery(event_id=event.id, subscription_id=subscription.id)
    db.add(row)
    await db.commit()
    await db.refresh(row)
    return row


def _run(delivery_id: int) -> DeliveryStatus:
    """Drive the sync core the way the Celery task does."""
    from app.database import SyncSessionLocal
    from app.tasks import perform_delivery

    with SyncSessionLocal() as session:
        return perform_delivery(session, delivery_id)


@respx.mock
async def test_a_2xx_marks_the_delivery_succeeded(
    db: AsyncSession, delivery: Delivery
) -> None:
    respx.post(TARGET).mock(return_value=httpx.Response(200))

    assert _run(delivery.id) is DeliveryStatus.SUCCEEDED

    await db.refresh(delivery)
    assert delivery.status is DeliveryStatus.SUCCEEDED
    assert delivery.attempt_count == 1
    assert delivery.completed_at is not None
    attempts = (await db.execute(select(DeliveryAttempt))).scalars().all()
    assert len(attempts) == 1
    assert attempts[0].status_code == 200


@respx.mock
async def test_the_request_is_signed_and_carries_correlation_headers(
    db: AsyncSession, delivery: Delivery, subscription: Subscription
) -> None:
    route = respx.post(TARGET).mock(return_value=httpx.Response(200))

    _run(delivery.id)

    sent = route.calls[0].request
    assert sent.headers["X-Delivery-Id"] == str(delivery.id)
    assert sent.headers["X-Event-Id"] == str(delivery.event_id)
    from app.services.signing import verify

    assert verify(subscription.secret, sent.content, sent.headers["X-Signature"])


@respx.mock
async def test_a_500_schedules_a_retry(db: AsyncSession, delivery: Delivery) -> None:
    respx.post(TARGET).mock(return_value=httpx.Response(500))

    assert _run(delivery.id) is DeliveryStatus.PENDING

    await db.refresh(delivery)
    assert delivery.status is DeliveryStatus.PENDING
    assert delivery.attempt_count == 1
    assert delivery.next_attempt_at is not None
    assert delivery.completed_at is None


@respx.mock
async def test_a_422_dies_immediately_without_burning_the_budget(
    db: AsyncSession, delivery: Delivery
) -> None:
    respx.post(TARGET).mock(return_value=httpx.Response(422))

    assert _run(delivery.id) is DeliveryStatus.DEAD

    await db.refresh(delivery)
    assert delivery.status is DeliveryStatus.DEAD
    assert delivery.attempt_count == 1, "one attempt, not five"
    assert delivery.completed_at is not None


@respx.mock
async def test_exhausting_the_budget_lands_in_dead(
    db: AsyncSession, delivery: Delivery
) -> None:
    respx.post(TARGET).mock(return_value=httpx.Response(503))

    from app.config import settings

    for _ in range(settings.max_attempts):
        _run(delivery.id)

    await db.refresh(delivery)
    assert delivery.status is DeliveryStatus.DEAD
    assert delivery.attempt_count == settings.max_attempts
    attempts = (await db.execute(select(DeliveryAttempt))).scalars().all()
    assert len(attempts) == settings.max_attempts
    assert [a.attempt_number for a in attempts] == list(
        range(1, settings.max_attempts + 1)
    )


@respx.mock
async def test_a_timeout_is_recorded_as_an_error_and_retried(
    db: AsyncSession, delivery: Delivery
) -> None:
    respx.post(TARGET).mock(side_effect=httpx.ConnectTimeout("timed out"))

    assert _run(delivery.id) is DeliveryStatus.PENDING

    attempt = (await db.execute(select(DeliveryAttempt))).scalars().one()
    assert attempt.status_code is None
    assert "timed out" in attempt.error


@respx.mock
async def test_retry_after_overrides_the_backoff_curve(
    db: AsyncSession, delivery: Delivery
) -> None:
    respx.post(TARGET).mock(
        return_value=httpx.Response(429, headers={"Retry-After": "30"})
    )

    _run(delivery.id)

    await db.refresh(delivery)
    from datetime import UTC, datetime

    gap = (delivery.next_attempt_at - datetime.now(UTC)).total_seconds()
    assert 25 < gap <= 31, "30s honored, not the ~1s first-attempt curve"


@respx.mock
async def test_an_already_completed_delivery_is_not_re_sent(
    db: AsyncSession, delivery: Delivery
) -> None:
    """At-least-once delivery means duplicate tasks happen; they must be inert."""
    route = respx.post(TARGET).mock(return_value=httpx.Response(200))
    _run(delivery.id)
    _run(delivery.id)
    assert route.call_count == 1
