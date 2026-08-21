from __future__ import annotations

from fastapi import APIRouter, Depends, Query, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.database import get_db
from app.deps import require_api_key
from app.errors import NotFoundError
from app.models import Delivery, DeliveryStatus
from app.queue import enqueue_delivery
from app.schemas.delivery import DeliveryDetail, DeliveryRead

router = APIRouter(
    prefix="/deliveries", tags=["deliveries"], dependencies=[Depends(require_api_key)]
)


@router.get("", response_model=list[DeliveryRead])
async def list_deliveries(
    status_filter: DeliveryStatus | None = Query(default=None, alias="status"),
    subscription_id: int | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: AsyncSession = Depends(get_db),
) -> list[Delivery]:
    query = select(Delivery).order_by(Delivery.id.desc())
    if status_filter is not None:
        query = query.where(Delivery.status == status_filter)
    if subscription_id is not None:
        query = query.where(Delivery.subscription_id == subscription_id)
    result = await db.execute(query.limit(limit).offset(offset))
    return list(result.scalars().all())


@router.get("/{delivery_id}", response_model=DeliveryDetail)
async def get_delivery(
    delivery_id: int, db: AsyncSession = Depends(get_db)
) -> Delivery:
    result = await db.execute(
        select(Delivery)
        .where(Delivery.id == delivery_id)
        .options(selectinload(Delivery.attempts))
    )
    delivery = result.scalar_one_or_none()
    if delivery is None:
        raise NotFoundError(f"No delivery with id {delivery_id}.")
    return delivery


@router.post(
    "/{delivery_id}/replay",
    response_model=DeliveryRead,
    status_code=status.HTTP_201_CREATED,
)
async def replay_delivery(
    delivery_id: int, db: AsyncSession = Depends(get_db)
) -> Delivery:
    """Clone the (event, subscription) pair into a fresh delivery.

    The original row and its attempt history are left untouched. Resetting the
    dead delivery in place would be cheaper, and would erase the record of what
    went wrong at exactly the moment someone is trying to understand it.
    """
    original = await db.get(Delivery, delivery_id)
    if original is None:
        raise NotFoundError(f"No delivery with id {delivery_id}.")

    replacement = Delivery(
        event_id=original.event_id, subscription_id=original.subscription_id
    )
    db.add(replacement)
    await db.commit()
    await db.refresh(replacement)

    enqueue_delivery(replacement.id)
    return replacement
