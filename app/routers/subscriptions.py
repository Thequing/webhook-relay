from __future__ import annotations

from fastapi import APIRouter, Depends, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.deps import require_api_key
from app.errors import NotFoundError
from app.models import Subscription
from app.schemas.subscription import (
    SubscriptionCreate,
    SubscriptionCreated,
    SubscriptionRead,
    SubscriptionUpdate,
)
from app.services.signing import generate_secret

router = APIRouter(
    prefix="/subscriptions",
    tags=["subscriptions"],
    dependencies=[Depends(require_api_key)],
)


async def _get_or_404(db: AsyncSession, subscription_id: int) -> Subscription:
    subscription = await db.get(Subscription, subscription_id)
    if subscription is None:
        raise NotFoundError(f"No subscription with id {subscription_id}.")
    return subscription


@router.post(
    "", response_model=SubscriptionCreated, status_code=status.HTTP_201_CREATED
)
async def create_subscription(
    body: SubscriptionCreate, db: AsyncSession = Depends(get_db)
) -> Subscription:
    subscription = Subscription(**body.model_dump(), secret=generate_secret())
    db.add(subscription)
    await db.commit()
    await db.refresh(subscription)
    return subscription


@router.get("", response_model=list[SubscriptionRead])
async def list_subscriptions(db: AsyncSession = Depends(get_db)) -> list[Subscription]:
    result = await db.execute(select(Subscription).order_by(Subscription.id))
    return list(result.scalars().all())


@router.patch("/{subscription_id}", response_model=SubscriptionRead)
async def update_subscription(
    subscription_id: int,
    body: SubscriptionUpdate,
    db: AsyncSession = Depends(get_db),
) -> Subscription:
    subscription = await _get_or_404(db, subscription_id)
    for field, value in body.model_dump(exclude_unset=True).items():
        setattr(subscription, field, value)
    await db.commit()
    await db.refresh(subscription)
    return subscription


@router.delete(
    "/{subscription_id}", status_code=status.HTTP_204_NO_CONTENT, response_model=None
)
async def delete_subscription(
    subscription_id: int, db: AsyncSession = Depends(get_db)
) -> None:
    subscription = await _get_or_404(db, subscription_id)
    await db.delete(subscription)
    await db.commit()
