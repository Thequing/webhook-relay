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
