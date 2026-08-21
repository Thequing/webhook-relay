"""The delivery worker.

``perform_delivery`` holds all the behaviour and knows nothing about Celery,
so it can be tested by calling it. ``deliver`` is the thin Celery wrapper.
"""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime, timedelta

import httpx
from sqlalchemy.orm import Session

from app.celery_app import celery_app
from app.config import settings
from app.database import SyncSessionLocal
from app.models import Delivery, DeliveryAttempt, DeliveryStatus, Event, Subscription
from app.services.retry import Decision, backoff_seconds, classify, parse_retry_after
from app.services.signing import sign

logger = logging.getLogger(__name__)

TERMINAL = {DeliveryStatus.SUCCEEDED, DeliveryStatus.DEAD}


def perform_delivery(session: Session, delivery_id: int) -> DeliveryStatus:
    """Attempt one delivery and record the outcome.

    Returns the delivery's status afterwards: SUCCEEDED, DEAD, or PENDING when
    another attempt is scheduled.
    """
    delivery = session.get(Delivery, delivery_id)
    if delivery is None:
        logger.warning("Delivery %s vanished before it could be sent", delivery_id)
        return DeliveryStatus.DEAD
    if delivery.status in TERMINAL:
        # Duplicate task. At-least-once delivery makes these routine, so they
        # must be inert rather than a second POST to the subscriber.
        return delivery.status

    event = session.get(Event, delivery.event_id)
    subscription = session.get(Subscription, delivery.subscription_id)
    if event is None or subscription is None:
        delivery.status = DeliveryStatus.DEAD
        delivery.completed_at = datetime.now(UTC)
        session.commit()
        return DeliveryStatus.DEAD

    delivery.status = DeliveryStatus.IN_FLIGHT
    attempt_number = delivery.attempt_count + 1
    session.commit()

    body = httpx.Request("POST", subscription.target_url, json=event.payload).content
    headers = {
        "Content-Type": "application/json",
        "X-Event-Id": str(event.id),
        "X-Delivery-Id": str(delivery.id),
        "X-Event-Type": event.event_type,
        "X-Signature": sign(subscription.secret, body),
    }

    started = time.perf_counter()
    status_code: int | None = None
    error: str | None = None
    retry_after: int | None = None

    try:
        with httpx.Client(timeout=settings.delivery_timeout_seconds) as http:
            response = http.post(subscription.target_url, content=body, headers=headers)
        status_code = response.status_code
        retry_after = parse_retry_after(response.headers.get("Retry-After"))
        decision = classify(status_code)
    except httpx.HTTPError as exc:
        error = f"{type(exc).__name__}: {exc}"
        decision = classify(None, exception=True)

    duration_ms = int((time.perf_counter() - started) * 1000)
    session.add(
        DeliveryAttempt(
            delivery_id=delivery.id,
            attempt_number=attempt_number,
            status_code=status_code,
            error=error,
            duration_ms=duration_ms,
        )
    )
    delivery.attempt_count = attempt_number

    if decision is Decision.SUCCESS:
        delivery.status = DeliveryStatus.SUCCEEDED
        delivery.completed_at = datetime.now(UTC)
        delivery.next_attempt_at = None
        session.commit()
    elif decision is Decision.DEAD or attempt_number >= settings.max_attempts:
        # Either the subscriber rejected the payload on its merits, or the
        # budget is spent. Keep the row and its attempts: a dead letter that
        # cannot be inspected is just a deleted one.
        delivery.status = DeliveryStatus.DEAD
        delivery.completed_at = datetime.now(UTC)
        delivery.next_attempt_at = None
        session.commit()
    else:
        delay = float(retry_after) if retry_after else backoff_seconds(attempt_number)
        delivery.status = DeliveryStatus.PENDING
        delivery.next_attempt_at = datetime.now(UTC) + timedelta(seconds=delay)
        # Persist next_attempt_at before touching the broker: if apply_async
        # fails, the row is still on the books for Task 11's recovery sweep
        # to find, so a flaky broker never silently loses a delivery.
        session.commit()
        _schedule_retry(delivery.id, delay)

    return delivery.status


def _schedule_retry(delivery_id: int, delay: float) -> None:
    """Re-enqueue with a countdown, tolerating an absent or unreachable broker.

    The row's ``next_attempt_at`` is already committed by the time this runs,
    so a broker failure here loses a prompt retry, not the delivery itself:
    the recovery sweep in Task 11 re-enqueues anything overdue.
    """
    try:
        deliver.apply_async(args=[delivery_id], countdown=delay)
    except Exception:
        logger.exception("Could not enqueue retry for delivery %s", delivery_id)


@celery_app.task(name="app.tasks.deliver", bind=True, max_retries=None)
def deliver(self, delivery_id: int) -> str:
    with SyncSessionLocal() as session:
        return perform_delivery(session, delivery_id).value


@celery_app.task(name="app.tasks.recover_stalled")
def recover_stalled() -> dict[str, int]:
    """Implemented in Task 11."""
    return {"unstalled": 0, "requeued": 0}
