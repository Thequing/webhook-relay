import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Delivery, Event, Subscription


@pytest.fixture
def enqueued(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Record enqueue calls instead of needing a live broker."""
    calls: list[int] = []
    monkeypatch.setattr(
        "app.routers.events.enqueue_delivery",
        lambda delivery_id, **kwargs: calls.append(delivery_id),
    )
    return calls


async def test_ingest_returns_202_without_delivering(
    client: AsyncClient,
    api_headers: dict[str, str],
    subscription: Subscription,
    enqueued: list[int],
) -> None:
    """No outbound HTTP on the request thread. That is the whole thesis."""
    response = await client.post(
        "/events",
        headers=api_headers,
        json={"event_type": "order.created", "payload": {"id": 1}},
    )
    assert response.status_code == 202
    assert response.json()["id"]
    assert len(enqueued) == 1


async def test_one_delivery_per_matching_subscription(
    client: AsyncClient,
    api_headers: dict[str, str],
    db: AsyncSession,
    subscription: Subscription,
    enqueued: list[int],
) -> None:
    db.add(
        Subscription(
            name="other",
            target_url="https://other.test/h",
            secret="s",
            event_types=["invoice.paid"],
        )
    )
    await db.commit()

    await client.post(
        "/events",
        headers=api_headers,
        json={"event_type": "order.created", "payload": {}},
    )
    deliveries = (await db.execute(select(Delivery))).scalars().all()
    assert len(deliveries) == 1
    assert deliveries[0].subscription_id == subscription.id


async def test_inactive_subscriptions_are_skipped(
    client: AsyncClient,
    api_headers: dict[str, str],
    db: AsyncSession,
    subscription: Subscription,
    enqueued: list[int],
) -> None:
    subscription.is_active = False
    await db.commit()

    await client.post(
        "/events",
        headers=api_headers,
        json={"event_type": "order.created", "payload": {}},
    )
    assert (await db.execute(select(Delivery))).scalars().all() == []
    assert enqueued == []


async def test_repeated_idempotency_key_returns_the_same_event(
    client: AsyncClient,
    api_headers: dict[str, str],
    db: AsyncSession,
    subscription: Subscription,
    enqueued: list[int],
) -> None:
    headers = api_headers | {"Idempotency-Key": "abc-123"}
    body = {"event_type": "order.created", "payload": {"id": 1}}

    first = await client.post("/events", headers=headers, json=body)
    second = await client.post("/events", headers=headers, json=body)

    assert first.json()["id"] == second.json()["id"]
    assert len((await db.execute(select(Event))).scalars().all()) == 1
    assert len((await db.execute(select(Delivery))).scalars().all()) == 1
    assert len(enqueued) == 1, "the duplicate must not re-enqueue"


async def test_get_event_includes_its_deliveries(
    client: AsyncClient,
    api_headers: dict[str, str],
    subscription: Subscription,
    enqueued: list[int],
) -> None:
    created = (
        await client.post(
            "/events",
            headers=api_headers,
            json={"event_type": "order.created", "payload": {}},
        )
    ).json()
    response = await client.get(f"/events/{created['id']}", headers=api_headers)
    assert response.status_code == 200
    assert len(response.json()["deliveries"]) == 1
