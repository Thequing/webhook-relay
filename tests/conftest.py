"""Test fixtures.

The suite runs against a file-backed SQLite database rather than
``:memory:``. This project has two engines — async for the web app, sync for
the Celery worker — and an in-memory SQLite database is per-connection, so the
worker would not see rows the web app wrote.
"""

from __future__ import annotations

import os
import tempfile
from collections.abc import AsyncGenerator
from pathlib import Path

_DB_FILE = Path(tempfile.gettempdir()) / "webhook_relay_test.db"

os.environ.setdefault("DATABASE_URL", f"sqlite+aiosqlite:///{_DB_FILE}")
os.environ.setdefault("ENVIRONMENT", "test")
os.environ.setdefault("API_KEY", "test-api-key")
os.environ.setdefault("REDIS_URL", "memory://")

import pytest  # noqa: E402
import pytest_asyncio  # noqa: E402
from httpx import ASGITransport, AsyncClient  # noqa: E402
from sqlalchemy.ext.asyncio import AsyncSession  # noqa: E402

from app.database import SessionLocal, engine, get_db  # noqa: E402
from app.main import app  # noqa: E402
from app.models import Base  # noqa: E402


@pytest.fixture(scope="session")
def anyio_backend() -> str:
    return "asyncio"


@pytest_asyncio.fixture
async def db() -> AsyncGenerator[AsyncSession, None]:
    """A clean schema per test, shared with the app via a dependency override."""
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)

    async with SessionLocal() as session:
        yield session

    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)


@pytest_asyncio.fixture
async def client(db: AsyncSession) -> AsyncGenerator[AsyncClient, None]:
    async def override_get_db() -> AsyncGenerator[AsyncSession, None]:
        yield db

    app.dependency_overrides[get_db] = override_get_db
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
    app.dependency_overrides.clear()


@pytest.fixture
def api_headers() -> dict[str, str]:
    return {"X-API-Key": os.environ["API_KEY"]}


from app.models import Subscription  # noqa: E402


@pytest_asyncio.fixture
async def subscription(db: AsyncSession) -> Subscription:
    row = Subscription(
        name="billing",
        target_url="https://subscriber.test/hook",
        secret="whsec_fixture_secret",
        event_types=["order.created"],
    )
    db.add(row)
    await db.commit()
    await db.refresh(row)
    return row
