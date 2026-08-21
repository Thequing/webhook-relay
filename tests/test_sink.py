from httpx import AsyncClient


async def test_sink_records_what_it_received(client: AsyncClient) -> None:
    await client.post("/sink", json={"hello": "world"}, headers={"X-Event-Id": "1"})
    messages = (await client.get("/sink/messages")).json()
    assert messages[0]["body"] == {"hello": "world"}


async def test_sink_needs_no_api_key(client: AsyncClient) -> None:
    """It stands in for a third party, which would not hold our API key."""
    assert (await client.post("/sink", json={})).status_code == 200


async def test_flaky_fails_twice_then_succeeds(client: AsyncClient) -> None:
    headers = {"X-Event-Id": "evt-42"}
    first = await client.post("/sink/flaky", json={}, headers=headers)
    second = await client.post("/sink/flaky", json={}, headers=headers)
    third = await client.post("/sink/flaky", json={}, headers=headers)
    assert [first.status_code, second.status_code, third.status_code] == [503, 503, 200]


async def test_flaky_counts_per_event_not_per_request(client: AsyncClient) -> None:
    """Keying on the event is what makes the count survive retries.

    ``fail_times=1`` is what makes this falsifiable. At the default of 2 a
    counter shared across all requests would also return 503 twice, so the
    test would pass against the very implementation it exists to rule out.
    With a budget of one, a shared counter is spent by event "a" and lets
    event "b" straight through with a 200.
    """
    a = await client.post(
        "/sink/flaky?fail_times=1", json={}, headers={"X-Event-Id": "a"}
    )
    b = await client.post(
        "/sink/flaky?fail_times=1", json={}, headers={"X-Event-Id": "b"}
    )
    assert a.status_code == 503
    assert b.status_code == 503, "a different event starts its own count"


async def test_flaky_fail_times_is_configurable(client: AsyncClient) -> None:
    headers = {"X-Event-Id": "evt-99"}
    first = await client.post("/sink/flaky?fail_times=1", json={}, headers=headers)
    second = await client.post("/sink/flaky?fail_times=1", json={}, headers=headers)
    assert [first.status_code, second.status_code] == [503, 200]


async def test_always_fail_never_succeeds(client: AsyncClient) -> None:
    for _ in range(3):
        assert (await client.post("/sink/always-fail", json={})).status_code == 500
