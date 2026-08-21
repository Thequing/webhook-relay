import pytest
from httpx import AsyncClient
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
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


@pytest.fixture
def failing_flush(db: AsyncSession, monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the insert fail with an IntegrityError that is NOT a duplicate key."""

    async def boom(*_args: object, **_kwargs: object) -> None:
        raise IntegrityError("INSERT INTO event", {}, Exception("check constraint"))

    monkeypatch.setattr(db, "flush", boom)


async def test_an_integrity_error_without_an_idempotency_key_surfaces(
    db: AsyncSession, client: AsyncClient, api_headers: dict[str, str]
) -> None:
    """A NULL idempotency key cannot collide, so this is some other failure.

    The duplicate branch must not swallow it: returning 202 here would tell the
    caller their event was accepted when nothing was written.

    The pre-existing key-less event is what makes this falsifiable. Without the
    ``idempotency_key is None`` guard the handler would re-select on
    ``idempotency_key == None`` -- rendered as ``IS NULL``, which matches that
    unrelated row -- and hand the caller back somebody else's event id.
    """
    db.add(Event(event_type="unrelated.event", payload={}))
    await db.commit()

    async def boom(*_args: object, **_kwargs: object) -> None:
        raise IntegrityError("INSERT INTO event", {}, Exception("check constraint"))

    original_flush = db.flush
    db.flush = boom  # type: ignore[method-assign]
    try:
        with pytest.raises(IntegrityError):
            await client.post(
                "/events",
                json={"event_type": "order.created", "payload": {}},
                headers=api_headers,
            )
    finally:
        db.flush = original_flush  # type: ignore[method-assign]


async def test_an_integrity_error_with_no_matching_event_surfaces(
    client: AsyncClient, api_headers: dict[str, str], failing_flush: None
) -> None:
    """The key was supplied, but re-selecting finds no prior event.

    So the constraint that fired was not the idempotency one. Don't fabricate a
    response out of a row that does not exist.
    """
    with pytest.raises(IntegrityError):
        await client.post(
            "/events",
            json={"event_type": "order.created", "payload": {}},
            headers=api_headers | {"Idempotency-Key": "never-seen"},
        )
