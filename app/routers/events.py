from __future__ import annotations

from fastapi import APIRouter, Depends, Header, Response, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.deps import require_api_key
from app.errors import NotFoundError
from app.models import Delivery, Event, Subscription
from app.queue import enqueue_delivery
from app.schemas.event import EventCreate, EventRead

router = APIRouter(
    prefix="/events", tags=["events"], dependencies=[Depends(require_api_key)]
)


async def _load_with_deliveries(db: AsyncSession, event_id: int) -> EventRead:
    event = await db.get(Event, event_id)
    if event is None:
        raise NotFoundError(f"No event with id {event_id}.")
    deliveries = (
        (await db.execute(select(Delivery).where(Delivery.event_id == event_id)))
        .scalars()
        .all()
    )
    return EventRead(
        id=event.id,
        event_type=event.event_type,
        payload=event.payload,
        received_at=event.received_at,
        deliveries=list(deliveries),
    )


@router.post("", response_model=EventRead, status_code=status.HTTP_202_ACCEPTED)
async def ingest_event(
    body: EventCreate,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    db: AsyncSession = Depends(get_db),
) -> EventRead:
    """Persist the event, fan it out, and return before anything is delivered.

    202 rather than 201: the work has been accepted, not completed. Whether the
    subscriber ever receives it is decided later, by the worker.
    """
    event = Event(
        event_type=body.event_type,
        payload=body.payload,
        idempotency_key=idempotency_key,
    )
    db.add(event)
    try:
        await db.flush()
    except IntegrityError:
        # Another request with this key won the race. Let the unique constraint
        # be the arbiter rather than a SELECT-then-INSERT that can interleave.
        await db.rollback()
        if idempotency_key is None:
            # A NULL idempotency key can never collide under the unique
            # constraint (NULLs are not equal to one another), so this
            # IntegrityError has some other cause. Don't misattribute it to a
            # duplicate — let it surface as an unhandled error.
            raise
        existing = (
            await db.execute(
                select(Event).where(Event.idempotency_key == idempotency_key)
            )
        ).scalar_one_or_none()
        if existing is None:
            # The insert failed for some reason other than a duplicate key
            # (e.g. a different constraint). Re-selecting found nothing, so
            # don't fabricate a response — surface the original failure.
            raise
        return await _load_with_deliveries(db, existing.id)

    subscriptions = (await db.execute(select(Subscription))).scalars().all()
    deliveries = [
        Delivery(event_id=event.id, subscription_id=sub.id)
        for sub in subscriptions
        if sub.matches(body.event_type)
    ]
    db.add_all(deliveries)
    await db.commit()

    for delivery in deliveries:
        enqueue_delivery(delivery.id)

    return await _load_with_deliveries(db, event.id)


@router.get("/{event_id}", response_model=EventRead)
async def get_event(event_id: int, db: AsyncSession = Depends(get_db)) -> EventRead:
    return await _load_with_deliveries(db, event_id)
