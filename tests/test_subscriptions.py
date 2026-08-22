import pytest
from httpx import AsyncClient

from app.config import settings


async def test_create_returns_the_secret_exactly_once(
    client: AsyncClient, api_headers: dict[str, str]
) -> None:
    response = await client.post(
        "/subscriptions",
        headers=api_headers,
        json={"name": "billing", "target_url": "https://x.test/hook"},
    )
    assert response.status_code == 201
    created = response.json()
    assert created["secret"].startswith("whsec_")

    listed = (await client.get("/subscriptions", headers=api_headers)).json()
    assert "secret" not in listed[0]


async def test_event_types_default_to_the_wildcard(
    client: AsyncClient, api_headers: dict[str, str]
) -> None:
    response = await client.post(
        "/subscriptions",
        headers=api_headers,
        json={"name": "all", "target_url": "https://x.test/hook"},
    )
    assert response.json()["event_types"] == ["*"]


async def test_target_url_must_be_http(
    client: AsyncClient, api_headers: dict[str, str]
) -> None:
    response = await client.post(
        "/subscriptions",
        headers=api_headers,
        json={"name": "bad", "target_url": "ftp://x.test/hook"},
    )
    assert response.status_code == 422


async def test_patch_target_url_must_be_http(
    client: AsyncClient, api_headers: dict[str, str]
) -> None:
    created = (
        await client.post(
            "/subscriptions",
            headers=api_headers,
            json={"name": "s", "target_url": "https://x.test/hook"},
        )
    ).json()
    response = await client.patch(
        f"/subscriptions/{created['id']}",
        headers=api_headers,
        json={"target_url": "ftp://x.test/hook"},
    )
    assert response.status_code == 422


async def test_patch_target_url_accepts_valid_url(
    client: AsyncClient, api_headers: dict[str, str]
) -> None:
    created = (
        await client.post(
            "/subscriptions",
            headers=api_headers,
            json={"name": "s", "target_url": "https://x.test/hook"},
        )
    ).json()
    response = await client.patch(
        f"/subscriptions/{created['id']}",
        headers=api_headers,
        json={"target_url": "https://other.test/hook"},
    )
    assert response.status_code == 200
    assert response.json()["target_url"] == "https://other.test/hook"


async def test_deactivate_via_patch(
    client: AsyncClient, api_headers: dict[str, str]
) -> None:
    created = (
        await client.post(
            "/subscriptions",
            headers=api_headers,
            json={"name": "s", "target_url": "https://x.test/hook"},
        )
    ).json()
    response = await client.patch(
        f"/subscriptions/{created['id']}",
        headers=api_headers,
        json={"is_active": False},
    )
    assert response.status_code == 200
    assert response.json()["is_active"] is False


async def test_delete_then_fetch_is_404(
    client: AsyncClient, api_headers: dict[str, str]
) -> None:
    created = (
        await client.post(
            "/subscriptions",
            headers=api_headers,
            json={"name": "s", "target_url": "https://x.test/hook"},
        )
    ).json()
    assert (
        await client.delete(f"/subscriptions/{created['id']}", headers=api_headers)
    ).status_code == 204
    response = await client.patch(
        f"/subscriptions/{created['id']}", headers=api_headers, json={"is_active": True}
    )
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "NOT_FOUND"


class TestTargetOriginRestriction:
    """With the API key published, this is what stops an open HTTP relay."""

    @pytest.fixture
    def restricted(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(settings, "allowed_target_origins", "https://ours.test")

    async def test_an_allowed_origin_is_accepted(
        self, client: AsyncClient, api_headers: dict[str, str], restricted: None
    ) -> None:
        response = await client.post(
            "/subscriptions",
            headers=api_headers,
            json={"name": "ok", "target_url": "https://ours.test/sink/flaky"},
        )
        assert response.status_code == 201

    async def test_a_foreign_origin_is_refused(
        self, client: AsyncClient, api_headers: dict[str, str], restricted: None
    ) -> None:
        response = await client.post(
            "/subscriptions",
            headers=api_headers,
            json={"name": "exfiltrate", "target_url": "https://evil.test/collect"},
        )
        assert response.status_code == 422
        assert response.json()["error"]["code"] == "VALIDATION_ERROR"

    async def test_patch_cannot_smuggle_a_foreign_origin_in_later(
        self, client: AsyncClient, api_headers: dict[str, str], restricted: None
    ) -> None:
        """Creating clean and then editing must not be a way around the check."""
        created = (
            await client.post(
                "/subscriptions",
                headers=api_headers,
                json={"name": "ok", "target_url": "https://ours.test/sink"},
            )
        ).json()

        response = await client.patch(
            f"/subscriptions/{created['id']}",
            headers=api_headers,
            json={"target_url": "https://evil.test/collect"},
        )
        assert response.status_code == 422

        unchanged = (await client.get("/subscriptions", headers=api_headers)).json()
        assert unchanged[0]["target_url"] == "https://ours.test/sink"

    async def test_without_an_allowlist_any_origin_is_still_accepted(
        self, client: AsyncClient, api_headers: dict[str, str]
    ) -> None:
        """Local development and private operators are not restricted."""
        assert settings.target_origin_allowlist == ()
        response = await client.post(
            "/subscriptions",
            headers=api_headers,
            json={"name": "anywhere", "target_url": "https://anywhere.test/hook"},
        )
        assert response.status_code == 201
