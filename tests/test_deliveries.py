import pytest
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Delivery, DeliveryAttempt, DeliveryStatus, Event, Subscription


@pytest.fixture
async def dead_delivery(db: AsyncSession, subscription: Subscription) -> Delivery:
    event = Event(event_type="order.created", payload={"id": 1})
    db.add(event)
    await db.flush()
    row = Delivery(
        event_id=event.id,
        subscription_id=subscription.id,
        status=DeliveryStatus.DEAD,
        attempt_count=5,
    )
    db.add(row)
    await db.flush()
    db.add_all(
        [
            DeliveryAttempt(
                delivery_id=row.id, attempt_number=n, status_code=503, duration_ms=12
            )
            for n in range(1, 6)
        ]
    )
    await db.commit()
    await db.refresh(row)
    return row


async def test_detail_includes_the_full_attempt_history(
    client: AsyncClient, api_headers: dict[str, str], dead_delivery: Delivery
) -> None:
    response = await client.get(f"/deliveries/{dead_delivery.id}", headers=api_headers)
    assert response.status_code == 200
    assert len(response.json()["attempts"]) == 5
    assert response.json()["attempts"][0]["attempt_number"] == 1


async def test_list_filters_by_status(
    client: AsyncClient, api_headers: dict[str, str], dead_delivery: Delivery
) -> None:
    dead = await client.get("/deliveries?status=dead", headers=api_headers)
    pending = await client.get("/deliveries?status=pending", headers=api_headers)
    assert len(dead.json()) == 1
    assert pending.json() == []


async def test_replay_creates_a_new_delivery_and_preserves_the_dead_one(
    client: AsyncClient,
    api_headers: dict[str, str],
    db: AsyncSession,
    dead_delivery: Delivery,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recovering from an incident must not destroy the evidence of it."""
    calls: list[int] = []
    monkeypatch.setattr(
        "app.routers.deliveries.enqueue_delivery",
        lambda delivery_id, **kwargs: calls.append(delivery_id),
    )

    response = await client.post(
        f"/deliveries/{dead_delivery.id}/replay", headers=api_headers
    )
    assert response.status_code == 201
    new_id = response.json()["id"]
    assert new_id != dead_delivery.id
    assert calls == [new_id]

    # attribute_names must list "attempts" explicitly: a bare refresh() only
    # reloads column attributes, and touching an unloaded relationship
    # afterwards would be a lazy load outside the async greenlet context,
    # which raises MissingGreenlet rather than silently working.
    await db.refresh(
        dead_delivery, attribute_names=["status", "attempt_count", "attempts"]
    )
    assert dead_delivery.status is DeliveryStatus.DEAD
    assert len(dead_delivery.attempts) == 5

    fresh = await db.get(Delivery, new_id)
    assert fresh.status is DeliveryStatus.PENDING
    assert fresh.attempt_count == 0
    assert fresh.event_id == dead_delivery.event_id


async def test_replaying_a_missing_delivery_is_404(
    client: AsyncClient, api_headers: dict[str, str]
) -> None:
    response = await client.post("/deliveries/9999/replay", headers=api_headers)
    assert response.status_code == 404
