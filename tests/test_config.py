import pytest

from app.config import Settings


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        (
            "postgresql://u:p@host/db",
            "postgresql+psycopg://u:p@host/db",
        ),
        (
            "postgres://u:p@host/db",
            "postgresql+psycopg://u:p@host/db",
        ),
        (
            "sqlite+aiosqlite:///./test.db",
            "sqlite:///./test.db",
        ),
    ],
)
def test_sync_database_url_swaps_the_driver(given: str, expected: str) -> None:
    """One env var configures both engines; the worker DSN is derived."""
    assert Settings(database_url=given).sync_database_url == expected


def test_async_database_url_is_normalized_to_asyncpg() -> None:
    assert (
        Settings(database_url="postgres://u:p@host/db").database_url
        == "postgresql+asyncpg://u:p@host/db"
    )


class TestTargetOriginAllowlist:
    """The setting is a plain comma-separated string on purpose.

    It is typed into a hosting dashboard by hand, where JSON -- which is what
    pydantic-settings expects for a list field -- is a quoting hazard for no
    benefit.
    """

    def test_it_is_empty_by_default(self) -> None:
        assert Settings().target_origin_allowlist == ()

    def test_it_splits_on_commas_and_normalizes_each_entry(self) -> None:
        settings = Settings(
            allowed_target_origins="https://A.test/ignored, http://b.test:80"
        )
        assert settings.target_origin_allowlist == ("https://a.test", "http://b.test")

    def test_it_drops_blanks_and_unreadable_entries(self) -> None:
        settings = Settings(allowed_target_origins="https://a.test,, ,ftp://b.test")
        assert settings.target_origin_allowlist == ("https://a.test",)
