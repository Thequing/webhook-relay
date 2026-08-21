from httpx import AsyncClient


async def test_missing_api_key_is_rejected(client: AsyncClient) -> None:
    response = await client.get("/subscriptions")
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "NOT_AUTHENTICATED"


async def test_wrong_api_key_is_rejected(client: AsyncClient) -> None:
    response = await client.get("/subscriptions", headers={"X-API-Key": "nope"})
    assert response.status_code == 401


async def test_correct_api_key_is_accepted(
    client: AsyncClient, api_headers: dict[str, str]
) -> None:
    response = await client.get("/subscriptions", headers=api_headers)
    assert response.status_code == 200


async def test_health_needs_no_key(client: AsyncClient) -> None:
    assert (await client.get("/health")).status_code == 200
