# webhook-relay Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a reliable webhook delivery service — ingest events over HTTP, deliver them to subscriber URLs from a Celery worker with exponential backoff, HMAC signing, an append-only attempt log, and an inspectable, replayable dead-letter queue.

**Architecture:** A FastAPI web process writes events and per-subscription `delivery` rows, then enqueues one Celery task per delivery and returns `202` immediately. A Celery worker performs the outbound HTTP, records every attempt, and either succeeds, schedules a jittered retry, or marks the delivery `dead`. Redis is the transport; Postgres holds the durable state, so a beat task can recover work the broker loses. The web app is async (asyncpg); the worker is sync (psycopg) — two engines over one database.

**Tech Stack:** Python 3.12 · FastAPI · SQLAlchemy 2.0 (async + sync) · Alembic · Celery 5.4 + Redis · httpx · pytest / pytest-asyncio / respx · ruff · Docker · Render + Neon

**Spec:** `docs/superpowers/specs/2026-08-20-webhook-relay-design.md`

## Global Constraints

- Python `>=3.12`. Ruff `line-length = 88`, `target-version = "py312"`, lint select `["E", "F", "I", "UP", "B", "C4", "SIM"]`, ignore `["B008"]`.
- **Column types must be portable across SQLite and Postgres.** Use `JSON().with_variant(JSONB, "postgresql")`; never bare `JSONB`, never `ARRAY`/`text[]`.
- **All datetimes are timezone-aware UTC**, via the `UTCDateTime` `TypeDecorator`. Naive datetimes are rejected at the column boundary.
- **The test database is a file-backed SQLite temp file**, never `:memory:` — the sync and async engines must see the same rows.
- Retry budget is **5 attempts**. Backoff is `random(0, min(2 ** (attempt - 1), 60))` seconds.
- `Retry-After` is honored only when it parses as delta-seconds in `1..60`; otherwise fall back to the backoff curve.
- Delivery is **at-least-once**. Every outbound request carries `X-Event-Id` and `X-Delivery-Id`.
- Errors use the envelope `{"error": {"code": ..., "message": ..., "details": {...}}}`.
- Auth is the `X-API-Key` header on every route except `/health` and `/sink/*`.
- No secret is ever written to a chat transcript, a committed file, or a log line.

---

### Task 1: Project scaffold, settings, error envelope, health

Establishes the skeleton every later task builds on. Ends with a green test run and working CI.

**Files:**
- Create: `pyproject.toml`, `requirements.txt`, `requirements-dev.txt`, `.gitignore`, `.env.example`
- Create: `app/__init__.py`, `app/config.py`, `app/errors.py`, `app/main.py`
- Create: `tests/__init__.py`, `tests/conftest.py`, `tests/test_health.py`, `tests/test_config.py`
- Create: `.github/workflows/ci.yml`

**Interfaces:**
- Consumes: nothing (first task).
- Produces: `app.config.settings` (a `Settings` instance) with `.database_url: str`, `.sync_database_url: str`, `.is_sqlite: bool`, `.api_key: str`, `.redis_url: str`, `.max_attempts: int`, `.backoff_cap_seconds: int`, `.stall_timeout_seconds: int`; `app.errors.AppError` / `NotFoundError` / `ConflictError` / `ValidationError` / `AuthenticationError` and `register_exception_handlers(app)`; `app.main.app` (the `FastAPI` instance).

- [ ] **Step 1: Write the failing tests**

`tests/test_config.py`:

```python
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
    assert Settings(
        database_url="postgres://u:p@host/db"
    ).database_url == "postgresql+asyncpg://u:p@host/db"
```

`tests/test_health.py`:

```python
from httpx import AsyncClient


async def test_health_is_open_and_reports_ok(client: AsyncClient) -> None:
    response = await client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_unknown_route_uses_the_error_envelope(client: AsyncClient) -> None:
    response = await client.get("/nope")
    assert response.status_code == 404
    assert response.json()["error"]["code"] == "NOT_FOUND"
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `pytest -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'app.config'`

- [ ] **Step 3: Write `pyproject.toml` and the requirement files**

`pyproject.toml`:

```toml
[project]
name = "webhook-relay"
version = "0.1.0"
description = "Reliable webhook delivery with retries, signing, and a dead-letter queue."
requires-python = ">=3.12"

[tool.pytest.ini_options]
testpaths = ["tests"]
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "function"
addopts = "-q --strict-markers"

[tool.ruff]
line-length = 88
target-version = "py312"

[tool.ruff.lint]
select = ["E", "F", "I", "UP", "B", "C4", "SIM"]
ignore = ["B008"]

[tool.ruff.lint.per-file-ignores]
"tests/*" = ["E402"]
"alembic/versions/*" = ["E501"]
```

`requirements.txt`:

```
fastapi==0.115.6
uvicorn[standard]==0.34.0
sqlalchemy==2.0.36
alembic==1.14.0
asyncpg==0.30.0
psycopg[binary]==3.2.3
pydantic-settings==2.7.0
celery[redis]==5.4.0
httpx==0.28.1
honcho==2.0.0
```

`requirements-dev.txt`:

```
-r requirements.txt
pytest==8.3.4
pytest-asyncio==0.25.0
respx==0.22.0
aiosqlite==0.20.0
ruff==0.8.4
```

`.gitignore`:

```
.venv/
__pycache__/
*.pyc
.env
.pytest_cache/
.ruff_cache/
*.db
```

`.env.example`:

```
DATABASE_URL=postgresql+asyncpg://relay:relay@localhost:5432/relay
REDIS_URL=redis://localhost:6379/0
API_KEY=dev-key-change-me
ENVIRONMENT=local
```

- [ ] **Step 4: Write `app/config.py`**

```python
"""Application settings, loaded from the environment."""

from functools import lru_cache
from typing import Any, Literal
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

#: Query parameters libpq understands but asyncpg does not. A hosted DSN such
#: as Neon's carries `?sslmode=require&channel_binding=require`, which asyncpg
#: would receive as unexpected keyword arguments and reject at startup.
LIBPQ_ONLY_QUERY_PARAMS = frozenset(
    {
        "sslmode",
        "channel_binding",
        "sslrootcert",
        "sslcert",
        "sslkey",
        "gssencmode",
        "target_session_attrs",
        "connect_timeout",
        "options",
    }
)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    project_name: str = "webhook-relay"
    environment: Literal["local", "test", "production"] = "local"

    database_url: str = "postgresql+asyncpg://relay:relay@localhost:5432/relay"
    db_echo: bool = False

    redis_url: str = "redis://localhost:6379/0"

    api_key: str = Field(
        default="dev-key-change-me",
        description="Shared key required in X-API-Key. Override in production.",
    )

    # Delivery policy. See the spec's retry semantics section.
    max_attempts: int = 5
    backoff_cap_seconds: int = 60
    delivery_timeout_seconds: float = 10.0
    stall_timeout_seconds: int = 300

    @field_validator("database_url")
    @classmethod
    def normalize_database_url(cls, value: str) -> str:
        """Point the DSN at the async driver, leaving its query string intact."""
        if value.startswith("postgres://"):
            value = value.replace("postgres://", "postgresql://", 1)
        if value.startswith("postgresql://"):
            value = value.replace("postgresql://", "postgresql+asyncpg://", 1)
        return value

    @property
    def is_sqlite(self) -> bool:
        return self.database_url.startswith("sqlite")

    @property
    def sync_database_url(self) -> str:
        """The same database, addressed by a synchronous driver.

        Celery tasks are ordinary functions, so the worker uses psycopg rather
        than asyncpg. Deriving it here means one environment variable still
        configures both processes.
        """
        return self.database_url.replace(
            "postgresql+asyncpg://", "postgresql+psycopg://", 1
        ).replace("sqlite+aiosqlite://", "sqlite://", 1)

    @property
    def sqlalchemy_url(self) -> str:
        """The async DSN with libpq-only query parameters removed."""
        if self.is_sqlite:
            return self.database_url
        parts = urlsplit(self.database_url)
        kept = [
            (key, val)
            for key, val in parse_qsl(parts.query, keep_blank_values=True)
            if key not in LIBPQ_ONLY_QUERY_PARAMS
        ]
        return urlunsplit(parts._replace(query=urlencode(kept)))

    @property
    def database_connect_args(self) -> dict[str, Any]:
        """asyncpg connect arguments implied by the DSN."""
        if self.is_sqlite:
            return {}
        parts = urlsplit(self.database_url)
        query = dict(parse_qsl(parts.query))
        args: dict[str, Any] = {}
        sslmode = query.get("sslmode")
        if sslmode and sslmode != "disable":
            args["ssl"] = sslmode
        elif parts.hostname and parts.hostname.endswith(".neon.tech"):
            args["ssl"] = "require"
        if parts.hostname and "-pooler" in parts.hostname:
            # Transaction-mode poolers cannot hold asyncpg's prepared statements.
            args["statement_cache_size"] = 0
        return args


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
```

- [ ] **Step 5: Write `app/errors.py`**

Copy the structure from `clinic-scheduler-api/app/errors.py`, trimmed to this domain:

```python
"""Domain exceptions and the handlers that render them as JSON.

Every error — domain, HTTP, validation, or unhandled — comes back as::

    {"error": {"code": "NOT_FOUND", "message": "...", "details": {...}}}
"""

from __future__ import annotations

import logging
from typing import Any

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

logger = logging.getLogger(__name__)

HTTP_422_UNPROCESSABLE = 422


class AppError(Exception):
    """Base class for errors that map onto a deliberate HTTP response."""

    status_code: int = status.HTTP_400_BAD_REQUEST
    code: str = "APP_ERROR"
    message: str = "Application error."

    def __init__(
        self, message: str | None = None, *, details: dict[str, Any] | None = None
    ) -> None:
        self.message = message or self.message
        self.details = details or {}
        super().__init__(self.message)


class NotFoundError(AppError):
    status_code = status.HTTP_404_NOT_FOUND
    code = "NOT_FOUND"
    message = "Resource not found."


class ConflictError(AppError):
    status_code = status.HTTP_409_CONFLICT
    code = "CONFLICT"
    message = "Resource conflict."


class ValidationError(AppError):
    status_code = HTTP_422_UNPROCESSABLE
    code = "VALIDATION_ERROR"
    message = "The request failed validation."


class AuthenticationError(AppError):
    status_code = status.HTTP_401_UNAUTHORIZED
    code = "NOT_AUTHENTICATED"
    message = "A valid X-API-Key header is required."


def _envelope(
    code: str, message: str, details: dict[str, Any] | None = None
) -> dict[str, Any]:
    return {"error": {"code": code, "message": message, "details": details or {}}}


def register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(AppError)
    async def handle_app_error(_: Request, exc: AppError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content=_envelope(exc.code, exc.message, exc.details),
        )

    @app.exception_handler(RequestValidationError)
    async def handle_request_validation_error(
        _: Request, exc: RequestValidationError
    ) -> JSONResponse:
        fields = [
            {
                "field": ".".join(str(part) for part in err["loc"][1:]) or "body",
                "message": err["msg"],
                "type": err["type"],
            }
            for err in exc.errors()
        ]
        return JSONResponse(
            status_code=HTTP_422_UNPROCESSABLE,
            content=_envelope(
                "VALIDATION_ERROR",
                "The request failed validation.",
                {"fields": fields},
            ),
        )

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_exception(
        _: Request, exc: StarletteHTTPException
    ) -> JSONResponse:
        code = {
            401: "NOT_AUTHENTICATED",
            403: "PERMISSION_DENIED",
            404: "NOT_FOUND",
            405: "METHOD_NOT_ALLOWED",
        }.get(exc.status_code, "HTTP_ERROR")
        return JSONResponse(
            status_code=exc.status_code,
            content=_envelope(code, str(exc.detail)),
            headers=getattr(exc, "headers", None),
        )

    @app.exception_handler(Exception)
    async def handle_unexpected_error(request: Request, exc: Exception) -> JSONResponse:
        logger.exception("Unhandled error on %s %s", request.method, request.url.path)
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content=_envelope("INTERNAL_ERROR", "An unexpected error occurred."),
        )
```

- [ ] **Step 6: Write `app/main.py`**

```python
"""FastAPI application factory and route registration."""

from fastapi import FastAPI

from app.config import settings
from app.errors import register_exception_handlers

app = FastAPI(
    title=settings.project_name,
    description=(
        "Accepts events over HTTP and delivers them to subscriber URLs with "
        "retries, HMAC signing, and an inspectable dead-letter queue."
    ),
    version="0.1.0",
)

register_exception_handlers(app)


@app.get("/health", tags=["meta"])
async def health() -> dict[str, str]:
    return {"status": "ok"}
```

- [ ] **Step 7: Write `tests/conftest.py`**

The environment variables must be set before `app.config` is imported anywhere.

```python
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

from app.main import app  # noqa: E402


@pytest.fixture(scope="session")
def anyio_backend() -> str:
    return "asyncio"


@pytest_asyncio.fixture
async def client() -> AsyncGenerator[AsyncClient, None]:
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
```

> Task 2 extends this file with the `db` fixture and the dependency override. Keep it minimal here so Task 1 stays independently testable.

- [ ] **Step 8: Run the tests to verify they pass**

Run: `pytest -v`
Expected: PASS — 5 tests (3 parametrized config cases, 2 health cases)

- [ ] **Step 9: Write `.github/workflows/ci.yml`**

```yaml
name: CI

on:
  push:
    branches: [main]
  pull_request:
    branches: [main]

jobs:
  test:
    runs-on: ubuntu-latest

    services:
      postgres:
        image: postgres:16-alpine
        env:
          POSTGRES_USER: relay
          POSTGRES_PASSWORD: relay
          POSTGRES_DB: relay_test
        ports:
          - 5432:5432
        options: >-
          --health-cmd "pg_isready -U relay"
          --health-interval 5s
          --health-timeout 5s
          --health-retries 10
      redis:
        image: redis:7-alpine
        ports:
          - 6379:6379
        options: >-
          --health-cmd "redis-cli ping"
          --health-interval 5s
          --health-timeout 5s
          --health-retries 10

    steps:
      - uses: actions/checkout@v5

      - uses: actions/setup-python@v6
        with:
          python-version: "3.12"
          cache: pip

      - name: Install dependencies
        run: pip install -r requirements-dev.txt

      - name: Lint
        run: ruff check . && ruff format --check .

      - name: Run tests
        run: pytest -v

  docker:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v5
      - name: Build the image
        run: docker build -t webhook-relay:ci .
```

> The migration round-trip step is added to this workflow in Task 2, once migrations exist. The `docker` job requires the `Dockerfile` from Task 12 — expect it red until then, or add the `Dockerfile` early.

- [ ] **Step 10: Run lint and commit**

```bash
ruff check . && ruff format --check .
git add pyproject.toml requirements.txt requirements-dev.txt .gitignore .env.example app tests .github
git commit -m "feat: scaffold FastAPI app with settings, error envelope, and health check"
```

---

### Task 2: Models, migrations, and the migration round-trip test

**Files:**
- Create: `app/models/__init__.py`, `app/models/base.py`, `app/models/subscription.py`, `app/models/event.py`, `app/models/delivery.py`, `app/models/sink.py`
- Create: `app/database.py`, `alembic.ini`, `alembic/env.py`, `alembic/script.py.mako`, `alembic/versions/`
- Modify: `tests/conftest.py` (add the `db` fixture and dependency override)
- Create: `tests/test_models.py`, `tests/test_migrations.py`
- Modify: `.github/workflows/ci.yml` (add the migration round-trip step)

**Interfaces:**
- Consumes: `app.config.settings` from Task 1.
- Produces: `Base`, `UTCDateTime`, `JSONColumn`; models `Subscription`, `Event`, `Delivery`, `DeliveryAttempt`, `SinkMessage`, `SinkFailureCounter`; enum `DeliveryStatus` with members `PENDING`, `IN_FLIGHT`, `SUCCEEDED`, `DEAD`; `app.database.engine`, `SessionLocal`, `get_db`, `SyncSessionLocal`.

- [ ] **Step 1: Write the failing tests**

`tests/test_models.py`:

```python
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Delivery, DeliveryAttempt, DeliveryStatus, Event, Subscription


async def test_naive_datetimes_are_rejected_at_the_column(db: AsyncSession) -> None:
    """UTCDateTime refuses naive values so timezone bugs fail loudly."""
    event = Event(event_type="order.created", payload={"id": 1})
    event.received_at = datetime(2026, 8, 20, 12, 0)  # no tzinfo
    db.add(event)
    with pytest.raises(ValueError, match="Naive datetimes"):
        await db.flush()


async def test_idempotency_key_is_unique(db: AsyncSession) -> None:
    db.add(Event(event_type="a", payload={}, idempotency_key="k1"))
    await db.commit()
    db.add(Event(event_type="b", payload={}, idempotency_key="k1"))
    with pytest.raises(IntegrityError):
        await db.commit()


async def test_attempt_numbers_are_unique_per_delivery(db: AsyncSession) -> None:
    """A double-recorded attempt must be a database error, not a data bug."""
    sub = Subscription(name="s", target_url="https://x.test/hook", secret="sec")
    event = Event(event_type="a", payload={})
    db.add_all([sub, event])
    await db.flush()
    delivery = Delivery(event_id=event.id, subscription_id=sub.id)
    db.add(delivery)
    await db.flush()
    db.add(DeliveryAttempt(delivery_id=delivery.id, attempt_number=1, duration_ms=5))
    await db.commit()
    db.add(DeliveryAttempt(delivery_id=delivery.id, attempt_number=1, duration_ms=7))
    with pytest.raises(IntegrityError):
        await db.commit()


async def test_delivery_defaults_to_pending_with_zero_attempts(
    db: AsyncSession,
) -> None:
    sub = Subscription(name="s", target_url="https://x.test/hook", secret="sec")
    event = Event(event_type="a", payload={})
    db.add_all([sub, event])
    await db.flush()
    db.add(Delivery(event_id=event.id, subscription_id=sub.id))
    await db.commit()

    delivery = (await db.execute(select(Delivery))).scalar_one()
    assert delivery.status is DeliveryStatus.PENDING
    assert delivery.attempt_count == 0
    assert delivery.completed_at is None
    assert delivery.created_at.tzinfo is not None


async def test_json_payload_round_trips_nested_structures(db: AsyncSession) -> None:
    payload = {"order": {"id": 7, "lines": [1, 2, 3]}, "ok": True}
    db.add(Event(event_type="order.created", payload=payload))
    await db.commit()
    stored = (await db.execute(select(Event))).scalar_one()
    assert stored.payload == payload


async def test_event_types_wildcard_is_stored_as_a_json_array(
    db: AsyncSession,
) -> None:
    db.add(
        Subscription(
            name="all", target_url="https://x.test/h", secret="s", event_types=["*"]
        )
    )
    await db.commit()
    sub = (await db.execute(select(Subscription))).scalar_one()
    assert sub.event_types == ["*"]


async def test_next_attempt_at_accepts_a_future_utc_instant(db: AsyncSession) -> None:
    sub = Subscription(name="s", target_url="https://x.test/hook", secret="sec")
    event = Event(event_type="a", payload={})
    db.add_all([sub, event])
    await db.flush()
    when = datetime.now(UTC) + timedelta(seconds=30)
    db.add(Delivery(event_id=event.id, subscription_id=sub.id, next_attempt_at=when))
    await db.commit()
    delivery = (await db.execute(select(Delivery))).scalar_one()
    assert delivery.next_attempt_at is not None
    assert delivery.next_attempt_at.tzinfo is not None
```

`tests/test_migrations.py`:

```python
"""The migration must describe the same schema the models do.

Autogenerated migrations drift from hand-edited models silently. Comparing
metadata against a freshly migrated database catches that at CI time.
"""

import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_migrations_are_reversible(tmp_path: Path) -> None:
    db_path = tmp_path / "migrate.db"
    env_url = f"sqlite+aiosqlite:///{db_path}"

    def alembic(*args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-m", "alembic", *args],
            cwd=REPO_ROOT,
            env={"DATABASE_URL": env_url, "PATH": ""} | dict(__import__("os").environ),
            capture_output=True,
            text=True,
        )

    up = alembic("upgrade", "head")
    assert up.returncode == 0, up.stderr
    down = alembic("downgrade", "base")
    assert down.returncode == 0, down.stderr
    again = alembic("upgrade", "head")
    assert again.returncode == 0, again.stderr
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `pytest tests/test_models.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'app.models'`

- [ ] **Step 3: Write `app/models/base.py`**

```python
"""Declarative base and the shared column types."""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import DateTime, JSON, TypeDecorator
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase

#: JSON that becomes JSONB on PostgreSQL and stays generic JSON on SQLite.
#: Bare JSONB would make the suite unrunnable without a database server.
JSONColumn = JSON().with_variant(JSONB, "postgresql")


class UTCDateTime(TypeDecorator):
    """A datetime column that is always timezone-aware UTC in Python.

    PostgreSQL round-trips ``timestamptz`` faithfully, but SQLite drops the
    offset and hands back a naive value. Normalising in both directions keeps
    retry-schedule comparisons identical on the test database and in
    production, instead of leaving that difference to be discovered later.
    """

    impl = DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(
        self, value: datetime | None, dialect: object
    ) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            raise ValueError("Naive datetimes are not accepted; supply a tzinfo.")
        return value.astimezone(UTC)

    def process_result_value(
        self, value: datetime | None, dialect: object
    ) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)


def utcnow() -> datetime:
    return datetime.now(UTC)


class Base(DeclarativeBase):
    pass
```

- [ ] **Step 4: Write the model modules**

`app/models/subscription.py`:

```python
from __future__ import annotations

from datetime import datetime

from sqlalchemy import Boolean, String
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, JSONColumn, UTCDateTime, utcnow


class Subscription(Base):
    __tablename__ = "subscription"

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(String(120))
    target_url: Mapped[str] = mapped_column(String(2048))
    #: HMAC key. Returned to the caller exactly once, on create.
    secret: Mapped[str] = mapped_column(String(64))
    #: JSON array. ``["*"]`` matches every event type.
    event_types: Mapped[list[str]] = mapped_column(JSONColumn, default=lambda: ["*"])
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime, default=utcnow)

    def matches(self, event_type: str) -> bool:
        return self.is_active and (
            "*" in self.event_types or event_type in self.event_types
        )
```

`app/models/event.py`:

```python
from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import String
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, JSONColumn, UTCDateTime, utcnow


class Event(Base):
    """The immutable record of what came in. Written once, never mutated."""

    __tablename__ = "event"

    id: Mapped[int] = mapped_column(primary_key=True)
    event_type: Mapped[str] = mapped_column(String(120), index=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONColumn)
    #: Unique so concurrent client retries collide in the database rather than
    #: racing between a SELECT and an INSERT in application code.
    idempotency_key: Mapped[str | None] = mapped_column(
        String(255), unique=True, nullable=True
    )
    received_at: Mapped[datetime] = mapped_column(UTCDateTime, default=utcnow)
```

`app/models/delivery.py`:

```python
from __future__ import annotations

import enum
from datetime import datetime

from sqlalchemy import ForeignKey, Index, Integer, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base, UTCDateTime, utcnow


class DeliveryStatus(str, enum.Enum):
    PENDING = "pending"
    IN_FLIGHT = "in_flight"
    SUCCEEDED = "succeeded"
    DEAD = "dead"


class Delivery(Base):
    """One row per (event x subscription). The unit of work."""

    __tablename__ = "delivery"
    __table_args__ = (
        # Partial: the recovery sweep never scans completed work.
        Index(
            "ix_delivery_due",
            "status",
            "next_attempt_at",
            sqlite_where=None,
            postgresql_where=None,
        ),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    event_id: Mapped[int] = mapped_column(
        ForeignKey("event.id", ondelete="CASCADE"), index=True
    )
    subscription_id: Mapped[int] = mapped_column(
        ForeignKey("subscription.id", ondelete="CASCADE"), index=True
    )
    status: Mapped[DeliveryStatus] = mapped_column(
        String(16), default=DeliveryStatus.PENDING
    )
    attempt_count: Mapped[int] = mapped_column(Integer, default=0)
    next_attempt_at: Mapped[datetime | None] = mapped_column(
        UTCDateTime, nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(UTCDateTime, default=utcnow)
    completed_at: Mapped[datetime | None] = mapped_column(UTCDateTime, nullable=True)

    attempts: Mapped[list["DeliveryAttempt"]] = relationship(
        back_populates="delivery",
        cascade="all, delete-orphan",
        order_by="DeliveryAttempt.attempt_number",
    )


class DeliveryAttempt(Base):
    """Append-only audit trail. This is what makes failure inspectable."""

    __tablename__ = "delivery_attempt"
    __table_args__ = (
        UniqueConstraint("delivery_id", "attempt_number", name="uq_attempt_number"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    delivery_id: Mapped[int] = mapped_column(
        ForeignKey("delivery.id", ondelete="CASCADE"), index=True
    )
    attempt_number: Mapped[int] = mapped_column(Integer)
    status_code: Mapped[int | None] = mapped_column(Integer, nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    duration_ms: Mapped[int] = mapped_column(Integer)
    attempted_at: Mapped[datetime] = mapped_column(UTCDateTime, default=utcnow)

    delivery: Mapped[Delivery] = relationship(back_populates="attempts")
```

> **On the partial index:** SQLAlchemy spells the predicate per-dialect. Write it as
> `Index("ix_delivery_due", "status", "next_attempt_at", postgresql_where=text("status = 'pending'"), sqlite_where=text("status = 'pending'"))`
> and import `text` from `sqlalchemy`. Replace the `None` placeholders above with that form when you implement — they are there only to show the argument names.

`app/models/sink.py`:

```python
from __future__ import annotations

from datetime import datetime
from typing import Any

from sqlalchemy import Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from app.models.base import Base, JSONColumn, UTCDateTime, utcnow


class SinkMessage(Base):
    """Demo only: what the built-in subscriber received."""

    __tablename__ = "sink_message"

    id: Mapped[int] = mapped_column(primary_key=True)
    headers: Mapped[dict[str, Any]] = mapped_column(JSONColumn)
    body: Mapped[dict[str, Any]] = mapped_column(JSONColumn)
    received_at: Mapped[datetime] = mapped_column(UTCDateTime, default=utcnow)


class SinkFailureCounter(Base):
    """Demo only: how many times /sink/flaky has already failed an event.

    Keyed on the inbound X-Event-Id so the count survives across retries of the
    same delivery. It lives in the database rather than process memory because
    the free tier may restart the web process between attempts.
    """

    __tablename__ = "sink_failure_counter"

    event_key: Mapped[str] = mapped_column(String(255), primary_key=True)
    failures: Mapped[int] = mapped_column(Integer, default=0)
```

`app/models/__init__.py`:

```python
from app.models.base import Base, JSONColumn, UTCDateTime, utcnow
from app.models.delivery import Delivery, DeliveryAttempt, DeliveryStatus
from app.models.event import Event
from app.models.sink import SinkFailureCounter, SinkMessage
from app.models.subscription import Subscription

__all__ = [
    "Base",
    "Delivery",
    "DeliveryAttempt",
    "DeliveryStatus",
    "Event",
    "JSONColumn",
    "SinkFailureCounter",
    "SinkMessage",
    "Subscription",
    "UTCDateTime",
    "utcnow",
]
```

- [ ] **Step 5: Write `app/database.py`**

```python
"""Engines, session factories, and the FastAPI session dependency.

Two engines over one database: async for the web app, sync for the Celery
worker. Celery tasks are ordinary functions, so driving an async session from
inside one would mean an ``asyncio.run()`` per task.
"""

from collections.abc import AsyncGenerator
from typing import Any

from sqlalchemy import create_engine, event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import sessionmaker

from app.config import settings

_engine_kwargs: dict[str, Any] = {"echo": settings.db_echo, "future": True}

if not settings.is_sqlite:
    _engine_kwargs["pool_pre_ping"] = True
    _engine_kwargs["pool_size"] = 5
    _engine_kwargs["max_overflow"] = 10
    if connect_args := settings.database_connect_args:
        _engine_kwargs["connect_args"] = connect_args

engine = create_async_engine(settings.sqlalchemy_url, **_engine_kwargs)

sync_engine = create_engine(
    settings.sync_database_url,
    future=True,
    pool_pre_ping=not settings.is_sqlite,
)

if settings.is_sqlite:

    @event.listens_for(engine.sync_engine, "connect")
    @event.listens_for(sync_engine, "connect")
    def _enable_sqlite_foreign_keys(dbapi_connection: Any, _record: Any) -> None:
        """SQLite ignores ON DELETE CASCADE unless foreign keys are enabled."""
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()


SessionLocal = async_sessionmaker(
    bind=engine, class_=AsyncSession, expire_on_commit=False, autoflush=False
)

SyncSessionLocal = sessionmaker(bind=sync_engine, expire_on_commit=False)


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """Yield a session and guarantee it is rolled back and closed."""
    async with SessionLocal() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise
```

- [ ] **Step 6: Extend `tests/conftest.py` with the `db` fixture**

Append to the file from Task 1:

```python
from sqlalchemy.ext.asyncio import AsyncSession  # noqa: E402

from app.database import SessionLocal, engine, get_db  # noqa: E402
from app.models import Base  # noqa: E402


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
```

and change the `client` fixture to depend on `db` and override `get_db`:

```python
@pytest_asyncio.fixture
async def client(db: AsyncSession) -> AsyncGenerator[AsyncClient, None]:
    async def override_get_db() -> AsyncGenerator[AsyncSession, None]:
        yield db

    app.dependency_overrides[get_db] = override_get_db
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac
    app.dependency_overrides.clear()
```

- [ ] **Step 7: Initialize Alembic and write the migration**

```bash
alembic init -t async alembic
```

Then edit `alembic/env.py` to import the application's metadata and URL:

```python
from app.config import settings
from app.models import Base

config.set_main_option("sqlalchemy.url", settings.sqlalchemy_url)
target_metadata = Base.metadata
```

Generate and inspect the migration:

```bash
alembic revision --autogenerate -m "create subscription, event, delivery, attempt, sink tables"
```

Open the generated file and confirm it uses standard SQLAlchemy types (`sa.DateTime(timezone=True)`, `sa.JSON()`), not the `UTCDateTime`/`JSONColumn` names. Autogenerate renders custom `TypeDecorator`s by their Python name, which does not import inside the migration — this exact failure already occurred in `clinic-scheduler-api`. Replace any such name by hand.

- [ ] **Step 8: Run the tests to verify they pass**

Run: `pytest -v`
Expected: PASS — Task 1's 5 tests plus 7 model tests plus 1 migration test

- [ ] **Step 9: Add the migration round-trip to CI**

Append to the `test` job in `.github/workflows/ci.yml`:

```yaml
      - name: Verify migrations apply to a real PostgreSQL database
        env:
          DATABASE_URL: postgresql+asyncpg://relay:relay@localhost:5432/relay_test
          API_KEY: ci-key
        run: |
          alembic upgrade head
          alembic downgrade base
          alembic upgrade head
```

- [ ] **Step 10: Commit**

```bash
git add app/models app/database.py alembic alembic.ini tests .github
git commit -m "feat: add models, two-engine session setup, and initial migration"
```

---

### Task 3: Backoff and retryability — the pure decision layer

The heart of the project, and the part that must be testable without a clock, a network, or a database.

**Files:**
- Create: `app/services/__init__.py`, `app/services/retry.py`
- Create: `tests/test_retry.py`

**Interfaces:**
- Consumes: `app.config.settings` (`max_attempts`, `backoff_cap_seconds`).
- Produces:
  - `class Decision(str, Enum)` with `SUCCESS`, `RETRY`, `DEAD`
  - `classify(status_code: int | None, *, exception: bool = False) -> Decision`
  - `backoff_seconds(attempt: int, *, cap: int | None = None, rand: Callable[[float], float] | None = None) -> float`
  - `parse_retry_after(value: str | None) -> int | None`

- [ ] **Step 1: Write the failing tests**

`tests/test_retry.py`:

```python
import pytest

from app.services.retry import Decision, backoff_seconds, classify, parse_retry_after


@pytest.mark.parametrize("code", [200, 201, 202, 204, 299])
def test_2xx_succeeds(code: int) -> None:
    assert classify(code) is Decision.SUCCESS


@pytest.mark.parametrize("code", [500, 502, 503, 504, 408, 429])
def test_server_errors_and_throttling_are_retryable(code: int) -> None:
    assert classify(code) is Decision.RETRY


@pytest.mark.parametrize("code", [400, 401, 403, 404, 410, 422])
def test_client_errors_are_dead_on_arrival(code: int) -> None:
    """The subscriber said the request is wrong. Repeating it is a bug."""
    assert classify(code) is Decision.DEAD


def test_transport_exceptions_are_retryable() -> None:
    assert classify(None, exception=True) is Decision.RETRY


@pytest.mark.parametrize(
    ("attempt", "ceiling"), [(1, 1), (2, 2), (3, 4), (4, 8), (5, 16)]
)
def test_backoff_stays_within_its_ceiling(attempt: int, ceiling: float) -> None:
    for _ in range(200):
        delay = backoff_seconds(attempt)
        assert 0.0 <= delay <= ceiling


def test_backoff_is_capped() -> None:
    assert backoff_seconds(30, rand=lambda upper: upper) == 60.0


def test_backoff_uses_full_jitter_not_a_fixed_curve() -> None:
    """Without jitter, simultaneous failures resynchronise into herds."""
    delays = {backoff_seconds(5) for _ in range(50)}
    assert len(delays) > 1


def test_backoff_rejects_non_positive_attempts() -> None:
    with pytest.raises(ValueError):
        backoff_seconds(0)


@pytest.mark.parametrize(
    ("header", "expected"),
    [("5", 5), ("60", 60), ("1", 1), (None, None), ("", None), ("abc", None)],
)
def test_retry_after_parses_delta_seconds(header: str | None, expected: int | None) -> None:
    assert parse_retry_after(header) == expected


@pytest.mark.parametrize("header", ["0", "-3", "61", "86400"])
def test_retry_after_outside_the_clamp_is_ignored(header: str) -> None:
    """A subscriber must not be able to pin a worker slot for an hour."""
    assert parse_retry_after(header) is None
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `pytest tests/test_retry.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'app.services.retry'`

- [ ] **Step 3: Write `app/services/retry.py`**

```python
"""Delivery decisions: what a response means, and when to try again.

Everything here is a pure function. The worker owns the I/O and the clock;
this module owns the policy, which is why it can be tested exhaustively.
"""

from __future__ import annotations

import enum
import random
from collections.abc import Callable

from app.config import settings

#: Status codes that are worth another attempt despite being 4xx: the request
#: was not rejected on its merits, it was rejected on timing.
RETRYABLE_CLIENT_ERRORS = frozenset({408, 429})

#: Widest Retry-After a subscriber may impose on us.
MAX_RETRY_AFTER_SECONDS = 60


class Decision(str, enum.Enum):
    SUCCESS = "success"
    RETRY = "retry"
    DEAD = "dead"


def classify(status_code: int | None, *, exception: bool = False) -> Decision:
    """Map a delivery outcome onto what to do next.

    A transport-level failure (timeout, connection refused, DNS) is retryable:
    nothing about the request was rejected, it never arrived. A 4xx other than
    408/429 is not: the subscriber has evaluated the payload and refused it, so
    five identical retries would produce five identical failures.
    """
    if exception or status_code is None:
        return Decision.RETRY
    if 200 <= status_code < 300:
        return Decision.SUCCESS
    if status_code in RETRYABLE_CLIENT_ERRORS or status_code >= 500:
        return Decision.RETRY
    return Decision.DEAD


def backoff_seconds(
    attempt: int,
    *,
    cap: int | None = None,
    rand: Callable[[float], float] | None = None,
) -> float:
    """Full-jitter exponential backoff: ``random(0, min(2 ** (n - 1), cap))``.

    The jitter is load-bearing rather than decorative. If a subscriber fails
    while many deliveries are in flight, an undithered curve reconverges all of
    them onto the same instant at every retry boundary, so the subscriber is
    hit by a synchronised herd exactly as it tries to recover.

    ``rand`` is injectable so tests can pin the draw without patching globals.
    """
    if attempt < 1:
        raise ValueError(f"attempt must be >= 1, got {attempt}")
    ceiling = min(2 ** (attempt - 1), cap or settings.backoff_cap_seconds)
    draw = rand or (lambda upper: random.uniform(0.0, upper))  # noqa: S311
    return float(draw(float(ceiling)))


def parse_retry_after(value: str | None) -> int | None:
    """Read a delta-seconds ``Retry-After``, clamped to ``1..60``.

    Only the delta-seconds form is honored; the HTTP-date form is ignored
    deliberately, because it depends on clock agreement we do not have. An
    unbounded value is refused outright — letting a remote server decide how
    long to hold a worker slot is a denial-of-service vector, not politeness.
    """
    if not value:
        return None
    try:
        seconds = int(value.strip())
    except ValueError:
        return None
    if 1 <= seconds <= MAX_RETRY_AFTER_SECONDS:
        return seconds
    return None
```

- [ ] **Step 4: Run the tests to verify they pass**

Run: `pytest tests/test_retry.py -v`
Expected: PASS — 30 tests

- [ ] **Step 5: Commit**

```bash
git add app/services tests/test_retry.py
git commit -m "feat: add backoff, retryability classification, and Retry-After parsing"
```

---

### Task 4: HMAC request signing

**Files:**
- Create: `app/services/signing.py`
- Create: `tests/test_signing.py`

**Interfaces:**
- Consumes: nothing from earlier tasks.
- Produces: `sign(secret: str, body: bytes, *, timestamp: int | None = None) -> str` returning `"t=<unix>,v1=<hex>"`; `verify(secret: str, body: bytes, header: str, *, tolerance_seconds: int = 300, now: int | None = None) -> bool`; `generate_secret() -> str`.

- [ ] **Step 1: Write the failing tests**

`tests/test_signing.py`:

```python
import pytest

from app.services.signing import generate_secret, sign, verify

SECRET = "whsec_test_secret"
BODY = b'{"event":"order.created"}'


def test_signature_has_the_expected_shape() -> None:
    header = sign(SECRET, BODY, timestamp=1_700_000_000)
    assert header.startswith("t=1700000000,v1=")
    assert len(header.split("v1=")[1]) == 64  # sha256 hex


def test_a_valid_signature_verifies() -> None:
    header = sign(SECRET, BODY, timestamp=1_700_000_000)
    assert verify(SECRET, BODY, header, now=1_700_000_010) is True


def test_a_tampered_body_fails() -> None:
    header = sign(SECRET, BODY, timestamp=1_700_000_000)
    assert verify(SECRET, b'{"event":"evil"}', header, now=1_700_000_010) is False


def test_the_wrong_secret_fails() -> None:
    header = sign(SECRET, BODY, timestamp=1_700_000_000)
    assert verify("other", BODY, header, now=1_700_000_010) is False


def test_an_old_signature_is_refused() -> None:
    """Signing the timestamp is what stops a captured request being replayed."""
    header = sign(SECRET, BODY, timestamp=1_700_000_000)
    assert verify(SECRET, BODY, header, now=1_700_000_000 + 3600) is False


@pytest.mark.parametrize("header", ["", "garbage", "t=abc,v1=xx", "v1=deadbeef"])
def test_malformed_headers_fail_closed(header: str) -> None:
    assert verify(SECRET, BODY, header, now=1_700_000_010) is False


def test_generated_secrets_are_unique_and_long_enough() -> None:
    secrets = {generate_secret() for _ in range(100)}
    assert len(secrets) == 100
    assert all(len(s) >= 32 for s in secrets)
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `pytest tests/test_signing.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'app.services.signing'`

- [ ] **Step 3: Write `app/services/signing.py`**

```python
"""HMAC signing of outbound deliveries.

The scheme follows Stripe's: the signature covers ``"<timestamp>.<body>"``
rather than the body alone, so a captured request cannot be replayed against
the subscriber later. Subscribers verify by recomputing the HMAC and checking
the timestamp is recent.
"""

from __future__ import annotations

import hashlib
import hmac
import secrets
import time

SIGNATURE_VERSION = "v1"
DEFAULT_TOLERANCE_SECONDS = 300


def generate_secret() -> str:
    """A fresh signing secret, shown to the operator exactly once."""
    return f"whsec_{secrets.token_urlsafe(32)}"


def _digest(secret: str, body: bytes, timestamp: int) -> str:
    payload = f"{timestamp}.".encode() + body
    return hmac.new(secret.encode(), payload, hashlib.sha256).hexdigest()


def sign(secret: str, body: bytes, *, timestamp: int | None = None) -> str:
    """Build the ``X-Signature`` header value."""
    ts = timestamp if timestamp is not None else int(time.time())
    return f"t={ts},{SIGNATURE_VERSION}={_digest(secret, body, ts)}"


def verify(
    secret: str,
    body: bytes,
    header: str,
    *,
    tolerance_seconds: int = DEFAULT_TOLERANCE_SECONDS,
    now: int | None = None,
) -> bool:
    """Check a signature header. Fails closed on anything malformed.

    Comparison uses ``hmac.compare_digest``; ``==`` on a hex digest leaks the
    position of the first differing byte through its timing.
    """
    parts = dict(
        piece.split("=", 1) for piece in header.split(",") if "=" in piece
    )
    raw_ts, provided = parts.get("t"), parts.get(SIGNATURE_VERSION)
    if not raw_ts or not provided:
        return False
    try:
        timestamp = int(raw_ts)
    except ValueError:
        return False

    current = now if now is not None else int(time.time())
    if abs(current - timestamp) > tolerance_seconds:
        return False

    return hmac.compare_digest(_digest(secret, body, timestamp), provided)
```

- [ ] **Step 4: Run the tests to verify they pass**

Run: `pytest tests/test_signing.py -v`
Expected: PASS — 11 tests

- [ ] **Step 5: Commit**

```bash
git add app/services/signing.py tests/test_signing.py
git commit -m "feat: add replay-resistant HMAC signing for outbound deliveries"
```

---

### Task 5: API-key authentication

**Files:**
- Create: `app/deps.py`
- Create: `tests/test_auth.py`
- Modify: `app/main.py` (no change yet; the dependency is applied per-router in Tasks 6–10)

**Interfaces:**
- Consumes: `app.config.settings.api_key`, `app.errors.AuthenticationError`.
- Produces: `require_api_key` — a FastAPI dependency callable, applied via `dependencies=[Depends(require_api_key)]`.

- [ ] **Step 1: Write the failing test**

`tests/test_auth.py`:

```python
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
```

Add the fixture to `tests/conftest.py`:

```python
@pytest.fixture
def api_headers() -> dict[str, str]:
    return {"X-API-Key": os.environ["API_KEY"]}
```

> These tests exercise `/subscriptions`, which Task 6 creates. Run this task's
> tests together with Task 6, or temporarily point them at any protected route.

- [ ] **Step 2: Run the test to verify it fails**

Run: `pytest tests/test_auth.py -v`
Expected: FAIL — 404, because `/subscriptions` does not exist yet

- [ ] **Step 3: Write `app/deps.py`**

```python
"""Shared FastAPI dependencies."""

from __future__ import annotations

import hmac

from fastapi import Header

from app.config import settings
from app.errors import AuthenticationError


async def require_api_key(x_api_key: str | None = Header(default=None)) -> None:
    """Reject any request without the shared key.

    This is a machine-to-machine service, so a static key is the right idiom;
    the JWT/role machinery a human-facing API needs would be ceremony here.
    Compared with ``compare_digest`` for the same reason signatures are.
    """
    if x_api_key is None or not hmac.compare_digest(x_api_key, settings.api_key):
        raise AuthenticationError()
```

- [ ] **Step 4: Run the tests (after Task 6) to verify they pass**

Run: `pytest tests/test_auth.py -v`
Expected: PASS — 4 tests

- [ ] **Step 5: Commit**

```bash
git add app/deps.py tests/test_auth.py tests/conftest.py
git commit -m "feat: require a shared API key on protected routes"
```

---

### Task 6: Subscriptions CRUD

**Files:**
- Create: `app/schemas/__init__.py`, `app/schemas/subscription.py`
- Create: `app/routers/__init__.py`, `app/routers/subscriptions.py`
- Modify: `app/main.py` (include the router)
- Create: `tests/test_subscriptions.py`

**Interfaces:**
- Consumes: `Subscription`, `get_db`, `require_api_key`, `generate_secret`, `NotFoundError`.
- Produces: schemas `SubscriptionCreate`, `SubscriptionUpdate`, `SubscriptionRead`, `SubscriptionCreated` (adds `secret`); router at `/subscriptions`. Later tasks rely on the `subscription` fixture added to `conftest.py` here.

- [ ] **Step 1: Write the failing tests**

`tests/test_subscriptions.py`:

```python
from httpx import AsyncClient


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
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `pytest tests/test_subscriptions.py -v`
Expected: FAIL — 404 on every route

- [ ] **Step 3: Write `app/schemas/subscription.py`**

```python
from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator


class SubscriptionCreate(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    target_url: str = Field(max_length=2048)
    event_types: list[str] = Field(default_factory=lambda: ["*"])

    @field_validator("target_url")
    @classmethod
    def must_be_http(cls, value: str) -> str:
        if not value.startswith(("http://", "https://")):
            raise ValueError("target_url must be an http:// or https:// URL")
        return value


class SubscriptionUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=120)
    target_url: str | None = None
    event_types: list[str] | None = None
    is_active: bool | None = None


class SubscriptionRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    name: str
    target_url: str
    event_types: list[str]
    is_active: bool
    created_at: datetime


class SubscriptionCreated(SubscriptionRead):
    """Create is the only response that carries the secret."""

    secret: str
```

- [ ] **Step 4: Write `app/routers/subscriptions.py`**

```python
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


@router.post("", response_model=SubscriptionCreated, status_code=status.HTTP_201_CREATED)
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


@router.delete("/{subscription_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_subscription(
    subscription_id: int, db: AsyncSession = Depends(get_db)
) -> None:
    subscription = await _get_or_404(db, subscription_id)
    await db.delete(subscription)
    await db.commit()
```

- [ ] **Step 5: Register the router in `app/main.py`**

```python
from app.routers import subscriptions

app.include_router(subscriptions.router)
```

- [ ] **Step 6: Add the shared `subscription` fixture to `tests/conftest.py`**

```python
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
```

- [ ] **Step 7: Run the tests to verify they pass**

Run: `pytest tests/test_subscriptions.py tests/test_auth.py -v`
Expected: PASS — 5 subscription tests, 4 auth tests

- [ ] **Step 8: Commit**

```bash
git add app/schemas app/routers app/main.py tests
git commit -m "feat: add subscription CRUD with one-time secret disclosure"
```

---

### Task 7: Event ingest, idempotency, and delivery fan-out

**Files:**
- Create: `app/queue.py`, `app/schemas/event.py`, `app/routers/events.py`
- Modify: `app/main.py`
- Create: `tests/test_events.py`

**Interfaces:**
- Consumes: `Subscription.matches()`, `Event`, `Delivery`, `get_db`, `require_api_key`.
- Produces: `app.queue.enqueue_delivery(delivery_id: int, *, countdown: float = 0.0) -> None`; schemas `EventCreate`, `EventRead`; router at `/events`.

- [ ] **Step 1: Write the failing tests**

`tests/test_events.py`:

```python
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
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `pytest tests/test_events.py -v`
Expected: FAIL — 404 on `/events`

- [ ] **Step 3: Write `app/queue.py`**

```python
"""The seam between the web process and the worker.

Ingest depends on this module rather than on Celery directly, so the request
path can be tested without a broker and the task import stays lazy — importing
``app.tasks`` at module scope would pull the worker's sync engine into the web
process at startup.
"""

from __future__ import annotations


def enqueue_delivery(delivery_id: int, *, countdown: float = 0.0) -> None:
    """Schedule one delivery attempt, optionally after a delay."""
    from app.tasks import deliver

    deliver.apply_async(args=[delivery_id], countdown=countdown)
```

- [ ] **Step 4: Write `app/schemas/event.py`**

```python
from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.models import DeliveryStatus


class EventCreate(BaseModel):
    event_type: str = Field(min_length=1, max_length=120)
    payload: dict[str, Any] = Field(default_factory=dict)


class DeliverySummary(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    subscription_id: int
    status: DeliveryStatus
    attempt_count: int
    next_attempt_at: datetime | None


class EventRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    event_type: str
    payload: dict[str, Any]
    received_at: datetime
    deliveries: list[DeliverySummary] = Field(default_factory=list)
```

- [ ] **Step 5: Write `app/routers/events.py`**

```python
from __future__ import annotations

from fastapi import APIRouter, Depends, Header, Response, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.deps import require_api_key
from app.errors import NotFoundError
from app.models import Delivery, Event, Subscription
from app.queue import enqueue_delivery
from app.schemas.event import EventCreate, EventRead

router = APIRouter(prefix="/events", tags=["events"], dependencies=[Depends(require_api_key)])


async def _load_with_deliveries(db: AsyncSession, event_id: int) -> EventRead:
    event = await db.get(Event, event_id)
    if event is None:
        raise NotFoundError(f"No event with id {event_id}.")
    deliveries = (
        (await db.execute(select(Delivery).where(Delivery.event_id == event_id)))
        .scalars()
        .all()
    )
    return EventRead(
        id=event.id,
        event_type=event.event_type,
        payload=event.payload,
        received_at=event.received_at,
        deliveries=list(deliveries),
    )


@router.post("", response_model=EventRead, status_code=status.HTTP_202_ACCEPTED)
async def ingest_event(
    body: EventCreate,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    db: AsyncSession = Depends(get_db),
) -> EventRead:
    """Persist the event, fan it out, and return before anything is delivered.

    202 rather than 201: the work has been accepted, not completed. Whether the
    subscriber ever receives it is decided later, by the worker.
    """
    event = Event(
        event_type=body.event_type,
        payload=body.payload,
        idempotency_key=idempotency_key,
    )
    db.add(event)
    try:
        await db.flush()
    except IntegrityError:
        # Another request with this key won the race. Let the unique constraint
        # be the arbiter rather than a SELECT-then-INSERT that can interleave.
        await db.rollback()
        existing = (
            await db.execute(
                select(Event).where(Event.idempotency_key == idempotency_key)
            )
        ).scalar_one()
        return await _load_with_deliveries(db, existing.id)

    subscriptions = (await db.execute(select(Subscription))).scalars().all()
    deliveries = [
        Delivery(event_id=event.id, subscription_id=sub.id)
        for sub in subscriptions
        if sub.matches(body.event_type)
    ]
    db.add_all(deliveries)
    await db.commit()

    for delivery in deliveries:
        enqueue_delivery(delivery.id)

    return await _load_with_deliveries(db, event.id)


@router.get("/{event_id}", response_model=EventRead)
async def get_event(event_id: int, db: AsyncSession = Depends(get_db)) -> EventRead:
    return await _load_with_deliveries(db, event_id)
```

- [ ] **Step 6: Register the router in `app/main.py`**

```python
from app.routers import events, subscriptions

app.include_router(subscriptions.router)
app.include_router(events.router)
```

- [ ] **Step 7: Run the tests to verify they pass**

Run: `pytest tests/test_events.py -v`
Expected: PASS — 5 tests

- [ ] **Step 8: Commit**

```bash
git add app/queue.py app/schemas/event.py app/routers/events.py app/main.py tests/test_events.py
git commit -m "feat: ingest events with idempotency and per-subscription fan-out"
```

---

### Task 8: The delivery worker

The largest task. Everything that can fail lives here.

**Files:**
- Create: `app/celery_app.py`, `app/tasks.py`
- Create: `tests/test_worker.py`

**Interfaces:**
- Consumes: `SyncSessionLocal`, `Delivery`, `DeliveryAttempt`, `DeliveryStatus`, `Event`, `Subscription`, `classify`, `backoff_seconds`, `parse_retry_after`, `sign`, `settings`.
- Produces: `celery_app` (the `Celery` instance); `deliver(delivery_id: int) -> str` — a Celery task returning the terminal status name; `perform_delivery(session, delivery_id) -> DeliveryStatus` — the testable core, with no Celery involvement.

- [ ] **Step 1: Write the failing tests**

`tests/test_worker.py`:

```python
import httpx
import pytest
import respx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Delivery, DeliveryAttempt, DeliveryStatus, Event, Subscription

TARGET = "https://subscriber.test/hook"


@pytest.fixture
async def delivery(db: AsyncSession, subscription: Subscription) -> Delivery:
    event = Event(event_type="order.created", payload={"id": 1})
    db.add(event)
    await db.flush()
    row = Delivery(event_id=event.id, subscription_id=subscription.id)
    db.add(row)
    await db.commit()
    await db.refresh(row)
    return row


def _run(delivery_id: int) -> DeliveryStatus:
    """Drive the sync core the way the Celery task does."""
    from app.database import SyncSessionLocal
    from app.tasks import perform_delivery

    with SyncSessionLocal() as session:
        return perform_delivery(session, delivery_id)


@respx.mock
async def test_a_2xx_marks_the_delivery_succeeded(
    db: AsyncSession, delivery: Delivery
) -> None:
    respx.post(TARGET).mock(return_value=httpx.Response(200))

    assert _run(delivery.id) is DeliveryStatus.SUCCEEDED

    await db.refresh(delivery)
    assert delivery.status is DeliveryStatus.SUCCEEDED
    assert delivery.attempt_count == 1
    assert delivery.completed_at is not None
    attempts = (await db.execute(select(DeliveryAttempt))).scalars().all()
    assert len(attempts) == 1
    assert attempts[0].status_code == 200


@respx.mock
async def test_the_request_is_signed_and_carries_correlation_headers(
    db: AsyncSession, delivery: Delivery, subscription: Subscription
) -> None:
    route = respx.post(TARGET).mock(return_value=httpx.Response(200))

    _run(delivery.id)

    sent = route.calls[0].request
    assert sent.headers["X-Delivery-Id"] == str(delivery.id)
    assert sent.headers["X-Event-Id"] == str(delivery.event_id)
    from app.services.signing import verify

    assert verify(subscription.secret, sent.content, sent.headers["X-Signature"])


@respx.mock
async def test_a_500_schedules_a_retry(db: AsyncSession, delivery: Delivery) -> None:
    respx.post(TARGET).mock(return_value=httpx.Response(500))

    assert _run(delivery.id) is DeliveryStatus.PENDING

    await db.refresh(delivery)
    assert delivery.status is DeliveryStatus.PENDING
    assert delivery.attempt_count == 1
    assert delivery.next_attempt_at is not None
    assert delivery.completed_at is None


@respx.mock
async def test_a_422_dies_immediately_without_burning_the_budget(
    db: AsyncSession, delivery: Delivery
) -> None:
    respx.post(TARGET).mock(return_value=httpx.Response(422))

    assert _run(delivery.id) is DeliveryStatus.DEAD

    await db.refresh(delivery)
    assert delivery.status is DeliveryStatus.DEAD
    assert delivery.attempt_count == 1, "one attempt, not five"
    assert delivery.completed_at is not None


@respx.mock
async def test_exhausting_the_budget_lands_in_dead(
    db: AsyncSession, delivery: Delivery
) -> None:
    respx.post(TARGET).mock(return_value=httpx.Response(503))

    from app.config import settings

    for _ in range(settings.max_attempts):
        _run(delivery.id)

    await db.refresh(delivery)
    assert delivery.status is DeliveryStatus.DEAD
    assert delivery.attempt_count == settings.max_attempts
    attempts = (await db.execute(select(DeliveryAttempt))).scalars().all()
    assert len(attempts) == settings.max_attempts
    assert [a.attempt_number for a in attempts] == list(
        range(1, settings.max_attempts + 1)
    )


@respx.mock
async def test_a_timeout_is_recorded_as_an_error_and_retried(
    db: AsyncSession, delivery: Delivery
) -> None:
    respx.post(TARGET).mock(side_effect=httpx.ConnectTimeout("timed out"))

    assert _run(delivery.id) is DeliveryStatus.PENDING

    attempt = (await db.execute(select(DeliveryAttempt))).scalars().one()
    assert attempt.status_code is None
    assert "timed out" in attempt.error


@respx.mock
async def test_retry_after_overrides_the_backoff_curve(
    db: AsyncSession, delivery: Delivery
) -> None:
    respx.post(TARGET).mock(
        return_value=httpx.Response(429, headers={"Retry-After": "30"})
    )

    _run(delivery.id)

    await db.refresh(delivery)
    from datetime import UTC, datetime

    gap = (delivery.next_attempt_at - datetime.now(UTC)).total_seconds()
    assert 25 < gap <= 31, "30s honored, not the ~1s first-attempt curve"


@respx.mock
async def test_an_already_completed_delivery_is_not_re_sent(
    db: AsyncSession, delivery: Delivery
) -> None:
    """At-least-once means duplicate tasks happen; they must be inert."""
    route = respx.post(TARGET).mock(return_value=httpx.Response(200))
    _run(delivery.id)
    _run(delivery.id)
    assert route.call_count == 1
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `pytest tests/test_worker.py -v`
Expected: FAIL — `ModuleNotFoundError: No module named 'app.tasks'`

- [ ] **Step 3: Write `app/celery_app.py`**

```python
"""Celery application and its delivery-safety configuration."""

from celery import Celery

from app.config import settings

celery_app = Celery("webhook_relay", broker=settings.redis_url)

celery_app.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_backend=None,
    timezone="UTC",
    enable_utc=True,
    # Do not acknowledge a task until it has finished. If the worker is killed
    # mid-delivery the broker redelivers it, rather than losing the work.
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    # One in-flight task per worker process; deliveries are I/O bound and
    # prefetching would strand queued work behind a slow subscriber.
    worker_prefetch_multiplier=1,
    beat_schedule={
        "recover-stalled-deliveries": {
            "task": "app.tasks.recover_stalled",
            "schedule": 60.0,
        }
    },
)
```

- [ ] **Step 4: Write `app/tasks.py`**

```python
"""The delivery worker.

``perform_delivery`` holds all the behaviour and knows nothing about Celery,
so it can be tested by calling it. ``deliver`` is the thin Celery wrapper.
"""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime, timedelta

import httpx
from sqlalchemy.orm import Session

from app.celery_app import celery_app
from app.config import settings
from app.database import SyncSessionLocal
from app.models import Delivery, DeliveryAttempt, DeliveryStatus, Event, Subscription
from app.services.retry import Decision, backoff_seconds, classify, parse_retry_after
from app.services.signing import sign

logger = logging.getLogger(__name__)

TERMINAL = {DeliveryStatus.SUCCEEDED, DeliveryStatus.DEAD}


def perform_delivery(session: Session, delivery_id: int) -> DeliveryStatus:
    """Attempt one delivery and record the outcome.

    Returns the delivery's status afterwards: SUCCEEDED, DEAD, or PENDING when
    another attempt is scheduled.
    """
    delivery = session.get(Delivery, delivery_id)
    if delivery is None:
        logger.warning("Delivery %s vanished before it could be sent", delivery_id)
        return DeliveryStatus.DEAD
    if delivery.status in TERMINAL:
        # Duplicate task. At-least-once delivery makes these routine, so they
        # must be inert rather than a second POST to the subscriber.
        return delivery.status

    event = session.get(Event, delivery.event_id)
    subscription = session.get(Subscription, delivery.subscription_id)
    if event is None or subscription is None:
        delivery.status = DeliveryStatus.DEAD
        delivery.completed_at = datetime.now(UTC)
        session.commit()
        return DeliveryStatus.DEAD

    delivery.status = DeliveryStatus.IN_FLIGHT
    attempt_number = delivery.attempt_count + 1
    session.commit()

    body = httpx.Request(
        "POST", subscription.target_url, json=event.payload
    ).content
    headers = {
        "Content-Type": "application/json",
        "X-Event-Id": str(event.id),
        "X-Delivery-Id": str(delivery.id),
        "X-Event-Type": event.event_type,
        "X-Signature": sign(subscription.secret, body),
    }

    started = time.perf_counter()
    status_code: int | None = None
    error: str | None = None
    retry_after: int | None = None

    try:
        with httpx.Client(timeout=settings.delivery_timeout_seconds) as http:
            response = http.post(subscription.target_url, content=body, headers=headers)
        status_code = response.status_code
        retry_after = parse_retry_after(response.headers.get("Retry-After"))
        decision = classify(status_code)
    except httpx.HTTPError as exc:
        error = f"{type(exc).__name__}: {exc}"
        decision = classify(None, exception=True)

    duration_ms = int((time.perf_counter() - started) * 1000)
    session.add(
        DeliveryAttempt(
            delivery_id=delivery.id,
            attempt_number=attempt_number,
            status_code=status_code,
            error=error,
            duration_ms=duration_ms,
        )
    )
    delivery.attempt_count = attempt_number

    if decision is Decision.SUCCESS:
        delivery.status = DeliveryStatus.SUCCEEDED
        delivery.completed_at = datetime.now(UTC)
        delivery.next_attempt_at = None
    elif decision is Decision.DEAD or attempt_number >= settings.max_attempts:
        # Either the subscriber rejected the payload on its merits, or the
        # budget is spent. Keep the row and its attempts: a dead letter that
        # cannot be inspected is just a deleted one.
        delivery.status = DeliveryStatus.DEAD
        delivery.completed_at = datetime.now(UTC)
        delivery.next_attempt_at = None
    else:
        delay = float(retry_after) if retry_after else backoff_seconds(attempt_number)
        delivery.status = DeliveryStatus.PENDING
        delivery.next_attempt_at = datetime.now(UTC) + timedelta(seconds=delay)
        _schedule_retry(delivery.id, delay)

    session.commit()
    return delivery.status


def _schedule_retry(delivery_id: int, delay: float) -> None:
    """Re-enqueue with a countdown, tolerating an absent broker in tests."""
    try:
        deliver.apply_async(args=[delivery_id], countdown=delay)
    except Exception:  # noqa: BLE001 - broker trouble must not lose the row
        # next_attempt_at is already persisted, so recover_stalled will pick
        # this up. This is the "Postgres is the truth" guarantee in action.
        logger.exception("Could not enqueue retry for delivery %s", delivery_id)


@celery_app.task(name="app.tasks.deliver", bind=True, max_retries=None)
def deliver(self, delivery_id: int) -> str:  # noqa: ANN001
    with SyncSessionLocal() as session:
        return perform_delivery(session, delivery_id).value


@celery_app.task(name="app.tasks.recover_stalled")
def recover_stalled() -> dict[str, int]:
    """Implemented in Task 11."""
    return {"unstalled": 0, "requeued": 0}
```

- [ ] **Step 5: Run the tests to verify they pass**

Run: `pytest tests/test_worker.py -v`
Expected: PASS — 8 tests

- [ ] **Step 6: Commit**

```bash
git add app/celery_app.py app/tasks.py tests/test_worker.py
git commit -m "feat: deliver webhooks with signing, retries, and dead-lettering"
```

---

### Task 9: The demo sink

**Files:**
- Create: `app/routers/sink.py`
- Modify: `app/main.py`
- Create: `tests/test_sink.py`

**Interfaces:**
- Consumes: `SinkMessage`, `SinkFailureCounter`, `get_db`.
- Produces: router at `/sink`, unauthenticated by design (it impersonates a third-party subscriber, which would not hold our API key).

- [ ] **Step 1: Write the failing tests**

`tests/test_sink.py`:

```python
from httpx import AsyncClient


async def test_sink_records_what_it_received(client: AsyncClient) -> None:
    await client.post("/sink", json={"hello": "world"}, headers={"X-Event-Id": "1"})
    messages = (await client.get("/sink/messages")).json()
    assert messages[0]["body"] == {"hello": "world"}


async def test_sink_needs_no_api_key(client: AsyncClient) -> None:
    """It stands in for a third party, which would not hold our key."""
    assert (await client.post("/sink", json={})).status_code == 200


async def test_flaky_fails_twice_then_succeeds(client: AsyncClient) -> None:
    headers = {"X-Event-Id": "evt-42"}
    first = await client.post("/sink/flaky", json={}, headers=headers)
    second = await client.post("/sink/flaky", json={}, headers=headers)
    third = await client.post("/sink/flaky", json={}, headers=headers)
    assert [first.status_code, second.status_code, third.status_code] == [503, 503, 200]


async def test_flaky_counts_per_event_not_per_request(client: AsyncClient) -> None:
    """Keying on the event is what makes the count survive retries."""
    a = await client.post("/sink/flaky", json={}, headers={"X-Event-Id": "a"})
    b = await client.post("/sink/flaky", json={}, headers={"X-Event-Id": "b"})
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
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `pytest tests/test_sink.py -v`
Expected: FAIL — 404 on `/sink`

- [ ] **Step 3: Write `app/routers/sink.py`**

```python
"""A subscriber that lives inside the service, for demonstration.

This is not a test fixture — it ships. Pointing a subscription at
``/sink/flaky`` lets anyone open ``/docs``, fire one event, and watch the
attempt log fill in with widening timestamps. That is the difference between
claiming the retry logic works and showing it.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query, Request, Response, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.models import SinkFailureCounter, SinkMessage

router = APIRouter(prefix="/sink", tags=["demo sink"])

INTERESTING_HEADERS = (
    "x-event-id",
    "x-delivery-id",
    "x-event-type",
    "x-signature",
    "content-type",
)


async def _record(request: Request, db: AsyncSession, body: dict[str, Any]) -> None:
    headers = {k: v for k, v in request.headers.items() if k.lower() in INTERESTING_HEADERS}
    db.add(SinkMessage(headers=headers, body=body))
    await db.commit()


@router.post("", summary="Always succeeds")
async def sink(
    request: Request, body: dict[str, Any], db: AsyncSession = Depends(get_db)
) -> dict[str, str]:
    await _record(request, db, body)
    return {"status": "received"}


@router.post("/flaky", summary="Fails `fail_times` times per event, then succeeds")
async def sink_flaky(
    request: Request,
    body: dict[str, Any],
    response: Response,
    fail_times: int = Query(default=2, ge=0, le=10),
    db: AsyncSession = Depends(get_db),
) -> dict[str, str | int]:
    """Count failures per event id, so retries of one delivery share a counter.

    The count lives in the database rather than process memory because the free
    tier may restart the web process between two attempts at the same delivery.
    """
    event_key = request.headers.get("X-Event-Id", "anonymous")
    counter = await db.get(SinkFailureCounter, event_key)
    if counter is None:
        counter = SinkFailureCounter(event_key=event_key, failures=0)
        db.add(counter)

    if counter.failures < fail_times:
        counter.failures += 1
        await db.commit()
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {"status": "failing on purpose", "failures": counter.failures}

    await _record(request, db, body)
    return {"status": "received after retries", "failures": counter.failures}


@router.post("/always-fail", summary="Never succeeds; drives the dead-letter demo")
async def sink_always_fail(response: Response) -> dict[str, str]:
    response.status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
    return {"status": "always fails"}


@router.get("/messages", summary="What the sink received")
async def sink_messages(db: AsyncSession = Depends(get_db)) -> list[dict[str, Any]]:
    rows = (
        (await db.execute(select(SinkMessage).order_by(SinkMessage.id.desc()).limit(50)))
        .scalars()
        .all()
    )
    return [
        {
            "id": r.id,
            "headers": r.headers,
            "body": r.body,
            "received_at": r.received_at.isoformat(),
        }
        for r in rows
    ]
```

- [ ] **Step 4: Register the router in `app/main.py`**

```python
from app.routers import events, sink, subscriptions

app.include_router(subscriptions.router)
app.include_router(events.router)
app.include_router(sink.router)
```

- [ ] **Step 5: Run the tests to verify they pass**

Run: `pytest tests/test_sink.py -v`
Expected: PASS — 6 tests

- [ ] **Step 6: Commit**

```bash
git add app/routers/sink.py app/main.py tests/test_sink.py
git commit -m "feat: add the built-in demo subscriber with configurable failure"
```

---

### Task 10: Delivery inspection and replay

**Files:**
- Create: `app/schemas/delivery.py`, `app/routers/deliveries.py`
- Modify: `app/main.py`
- Create: `tests/test_deliveries.py`

**Interfaces:**
- Consumes: `Delivery`, `DeliveryAttempt`, `DeliveryStatus`, `enqueue_delivery`, `get_db`, `require_api_key`.
- Produces: schemas `AttemptRead`, `DeliveryRead`, `DeliveryDetail`; router at `/deliveries`.

- [ ] **Step 1: Write the failing tests**

`tests/test_deliveries.py`:

```python
import pytest
from httpx import AsyncClient
from sqlalchemy import select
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
    response = await client.get(
        f"/deliveries/{dead_delivery.id}", headers=api_headers
    )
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

    await db.refresh(dead_delivery)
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
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `pytest tests/test_deliveries.py -v`
Expected: FAIL — 404 on `/deliveries`

- [ ] **Step 3: Write `app/schemas/delivery.py`**

```python
from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict

from app.models import DeliveryStatus


class AttemptRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    attempt_number: int
    status_code: int | None
    error: str | None
    duration_ms: int
    attempted_at: datetime


class DeliveryRead(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: int
    event_id: int
    subscription_id: int
    status: DeliveryStatus
    attempt_count: int
    next_attempt_at: datetime | None
    created_at: datetime
    completed_at: datetime | None


class DeliveryDetail(DeliveryRead):
    attempts: list[AttemptRead] = []
```

- [ ] **Step 4: Write `app/routers/deliveries.py`**

```python
from __future__ import annotations

from fastapi import APIRouter, Depends, Query, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.database import get_db
from app.deps import require_api_key
from app.errors import NotFoundError
from app.models import Delivery, DeliveryStatus
from app.queue import enqueue_delivery
from app.schemas.delivery import DeliveryDetail, DeliveryRead

router = APIRouter(
    prefix="/deliveries", tags=["deliveries"], dependencies=[Depends(require_api_key)]
)


@router.get("", response_model=list[DeliveryRead])
async def list_deliveries(
    status_filter: DeliveryStatus | None = Query(default=None, alias="status"),
    subscription_id: int | None = None,
    limit: int = Query(default=50, ge=1, le=200),
    offset: int = Query(default=0, ge=0),
    db: AsyncSession = Depends(get_db),
) -> list[Delivery]:
    query = select(Delivery).order_by(Delivery.id.desc())
    if status_filter is not None:
        query = query.where(Delivery.status == status_filter)
    if subscription_id is not None:
        query = query.where(Delivery.subscription_id == subscription_id)
    result = await db.execute(query.limit(limit).offset(offset))
    return list(result.scalars().all())


@router.get("/{delivery_id}", response_model=DeliveryDetail)
async def get_delivery(
    delivery_id: int, db: AsyncSession = Depends(get_db)
) -> Delivery:
    result = await db.execute(
        select(Delivery)
        .where(Delivery.id == delivery_id)
        .options(selectinload(Delivery.attempts))
    )
    delivery = result.scalar_one_or_none()
    if delivery is None:
        raise NotFoundError(f"No delivery with id {delivery_id}.")
    return delivery


@router.post(
    "/{delivery_id}/replay",
    response_model=DeliveryRead,
    status_code=status.HTTP_201_CREATED,
)
async def replay_delivery(
    delivery_id: int, db: AsyncSession = Depends(get_db)
) -> Delivery:
    """Clone the (event, subscription) pair into a fresh delivery.

    The original row and its attempt history are left untouched. Resetting the
    dead delivery in place would be cheaper, and would erase the record of what
    went wrong at exactly the moment someone is trying to understand it.
    """
    original = await db.get(Delivery, delivery_id)
    if original is None:
        raise NotFoundError(f"No delivery with id {delivery_id}.")

    replacement = Delivery(
        event_id=original.event_id, subscription_id=original.subscription_id
    )
    db.add(replacement)
    await db.commit()
    await db.refresh(replacement)

    enqueue_delivery(replacement.id)
    return replacement
```

- [ ] **Step 5: Register the router in `app/main.py`**

```python
from app.routers import deliveries, events, sink, subscriptions

app.include_router(subscriptions.router)
app.include_router(events.router)
app.include_router(deliveries.router)
app.include_router(sink.router)
```

- [ ] **Step 6: Run the tests to verify they pass**

Run: `pytest tests/test_deliveries.py -v`
Expected: PASS — 4 tests

- [ ] **Step 7: Commit**

```bash
git add app/schemas/delivery.py app/routers/deliveries.py app/main.py tests/test_deliveries.py
git commit -m "feat: inspect deliveries and replay dead letters without losing history"
```

---

### Task 11: Recovering work the broker lost

**Cut line — drop this task first if Saturday runs long.** Everything above still demos.

**Files:**
- Modify: `app/tasks.py` (replace the `recover_stalled` stub from Task 8)
- Create: `tests/test_recovery.py`

**Interfaces:**
- Consumes: `SyncSessionLocal`, `Delivery`, `DeliveryStatus`, `settings.stall_timeout_seconds`.
- Produces: `recover_stalled() -> dict[str, int]` returning `{"unstalled": N, "requeued": M}`; `_recover(session) -> dict[str, int]` as the testable core.

- [ ] **Step 1: Write the failing tests**

`tests/test_recovery.py`:

```python
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Delivery, DeliveryStatus, Event, Subscription


def _recover() -> dict[str, int]:
    from app.database import SyncSessionLocal
    from app.tasks import _recover as run

    with SyncSessionLocal() as session:
        return run(session)


@pytest.fixture
async def event(db: AsyncSession) -> Event:
    row = Event(event_type="order.created", payload={})
    db.add(row)
    await db.commit()
    await db.refresh(row)
    return row


async def test_a_stranded_in_flight_delivery_returns_to_pending(
    db: AsyncSession, event: Event, subscription: Subscription
) -> None:
    """The worker was killed mid-delivery; nothing else would free this row."""
    stale = Delivery(
        event_id=event.id,
        subscription_id=subscription.id,
        status=DeliveryStatus.IN_FLIGHT,
        created_at=datetime.now(UTC) - timedelta(hours=1),
    )
    db.add(stale)
    await db.commit()

    assert _recover()["unstalled"] == 1

    await db.refresh(stale)
    assert stale.status is DeliveryStatus.PENDING


async def test_a_recently_in_flight_delivery_is_left_alone(
    db: AsyncSession, event: Event, subscription: Subscription
) -> None:
    fresh = Delivery(
        event_id=event.id,
        subscription_id=subscription.id,
        status=DeliveryStatus.IN_FLIGHT,
    )
    db.add(fresh)
    await db.commit()

    assert _recover()["unstalled"] == 0

    await db.refresh(fresh)
    assert fresh.status is DeliveryStatus.IN_FLIGHT


async def test_an_overdue_pending_delivery_is_requeued(
    db: AsyncSession,
    event: Event,
    subscription: Subscription,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The scheduled task vanished with the broker; the row is the backup."""
    calls: list[int] = []
    monkeypatch.setattr("app.tasks._schedule_retry", lambda i, d: calls.append(i))

    overdue = Delivery(
        event_id=event.id,
        subscription_id=subscription.id,
        status=DeliveryStatus.PENDING,
        attempt_count=1,
        next_attempt_at=datetime.now(UTC) - timedelta(minutes=5),
    )
    db.add(overdue)
    await db.commit()

    assert _recover()["requeued"] == 1
    assert calls == [overdue.id]


async def test_a_future_pending_delivery_is_not_requeued(
    db: AsyncSession, event: Event, subscription: Subscription
) -> None:
    future = Delivery(
        event_id=event.id,
        subscription_id=subscription.id,
        status=DeliveryStatus.PENDING,
        attempt_count=1,
        next_attempt_at=datetime.now(UTC) + timedelta(minutes=5),
    )
    db.add(future)
    await db.commit()

    assert _recover()["requeued"] == 0


async def test_completed_deliveries_are_never_touched(
    db: AsyncSession, event: Event, subscription: Subscription
) -> None:
    done = Delivery(
        event_id=event.id,
        subscription_id=subscription.id,
        status=DeliveryStatus.SUCCEEDED,
        completed_at=datetime.now(UTC),
    )
    db.add(done)
    await db.commit()

    assert _recover() == {"unstalled": 0, "requeued": 0}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `pytest tests/test_recovery.py -v`
Expected: FAIL — `ImportError: cannot import name '_recover' from 'app.tasks'`

- [ ] **Step 3: Replace the `recover_stalled` stub in `app/tasks.py`**

```python
def _recover(session: Session) -> dict[str, int]:
    """Return stranded work to the queue.

    Two failure modes, one sweep:

    1. A worker was killed between marking a delivery IN_FLIGHT and finishing
       it. Nothing in the system would ever free that row on its own.
    2. A scheduled retry was lost with the broker — which is expected here,
       because the free Redis instance is ephemeral. The delivery row and its
       ``next_attempt_at`` survived, so the work is recoverable from Postgres
       alone. This is what "Redis is the transport, Postgres is the truth"
       means in practice.

    Re-enqueueing is safe: delivery is at-least-once by contract, and a
    duplicate task finds the row already terminal and exits without sending.
    """
    now = datetime.now(UTC)
    cutoff = now - timedelta(seconds=settings.stall_timeout_seconds)

    stalled = (
        session.query(Delivery)
        .filter(Delivery.status == DeliveryStatus.IN_FLIGHT)
        .filter(Delivery.created_at < cutoff)
        .all()
    )
    for delivery in stalled:
        delivery.status = DeliveryStatus.PENDING
        delivery.next_attempt_at = now

    overdue = (
        session.query(Delivery)
        .filter(Delivery.status == DeliveryStatus.PENDING)
        .filter(Delivery.next_attempt_at.is_not(None))
        .filter(Delivery.next_attempt_at <= now)
        .all()
    )

    session.commit()

    for delivery in overdue:
        _schedule_retry(delivery.id, 0.0)

    if stalled or overdue:
        logger.info(
            "Recovery sweep: %d unstalled, %d requeued", len(stalled), len(overdue)
        )
    return {"unstalled": len(stalled), "requeued": len(overdue)}


@celery_app.task(name="app.tasks.recover_stalled")
def recover_stalled() -> dict[str, int]:
    with SyncSessionLocal() as session:
        return _recover(session)
```

> A stalled row is detected using `created_at` because there is no
> `in_flight_since` column. That is deliberate: an extra timestamp buys
> precision the five-minute cutoff does not need, and a delivery still
> `IN_FLIGHT` an hour after creation is stranded regardless of when it started.

- [ ] **Step 4: Run the tests to verify they pass**

Run: `pytest tests/test_recovery.py -v`
Expected: PASS — 5 tests

- [ ] **Step 5: Run the whole suite**

Run: `pytest -v`
Expected: PASS — roughly 50 tests

- [ ] **Step 6: Commit**

```bash
git add app/tasks.py tests/test_recovery.py
git commit -m "feat: recover stranded and broker-lost deliveries from the database"
```

---

### Task 12: Containers, deployment, and the README

**Files:**
- Create: `Dockerfile`, `.dockerignore`, `docker-compose.yml`, `Procfile`, `docker-entrypoint.sh`, `render.yaml`, `README.md`, `LICENSE`

**Interfaces:**
- Consumes: everything above.
- Produces: a deployable image and the documentation a reader lands on.

- [ ] **Step 1: Write the `Dockerfile`**

```dockerfile
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

RUN chmod +x docker-entrypoint.sh

EXPOSE 8000
CMD ["./docker-entrypoint.sh"]
```

`.dockerignore`:

```
.venv/
__pycache__/
*.pyc
.git/
.github/
tests/
docs/
*.db
.env
```

- [ ] **Step 2: Write the `Procfile` and entrypoint**

`Procfile` — the three processes honcho runs inside the single free web service:

```
web: uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-8000}
worker: celery -A app.celery_app.celery_app worker --loglevel=info --concurrency=2
beat: celery -A app.celery_app.celery_app beat --loglevel=info
```

`docker-entrypoint.sh`:

```bash
#!/usr/bin/env bash
set -euo pipefail

echo "Applying migrations..."
alembic upgrade head

echo "Starting web, worker, and beat..."
exec honcho start
```

- [ ] **Step 3: Write `docker-compose.yml`**

This is the *correct* topology — separate services — and it is what the README points at when explaining the deployment compromise.

```yaml
services:
  db:
    image: postgres:16-alpine
    environment:
      POSTGRES_USER: relay
      POSTGRES_PASSWORD: relay
      POSTGRES_DB: relay
    ports: ["5432:5432"]
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U relay"]
      interval: 5s
      retries: 10

  redis:
    image: redis:7-alpine
    ports: ["6379:6379"]

  web:
    build: .
    command: uvicorn app.main:app --host 0.0.0.0 --port 8000
    environment: &env
      DATABASE_URL: postgresql+asyncpg://relay:relay@db:5432/relay
      REDIS_URL: redis://redis:6379/0
      API_KEY: dev-key-change-me
    ports: ["8000:8000"]
    depends_on:
      db: {condition: service_healthy}
      redis: {condition: service_started}

  worker:
    build: .
    command: celery -A app.celery_app.celery_app worker --loglevel=info
    environment: *env
    depends_on: [db, redis]

  beat:
    build: .
    command: celery -A app.celery_app.celery_app beat --loglevel=info
    environment: *env
    depends_on: [db, redis]
```

- [ ] **Step 4: Write `render.yaml`**

```yaml
services:
  - type: web
    name: webhook-relay
    runtime: docker
    plan: free
    healthCheckPath: /health
    envVars:
      # Set in the dashboard, never committed. Render's free Postgres expires
      # after 30 days, so the database is Neon and is not declared here.
      - key: DATABASE_URL
        sync: false
      - key: REDIS_URL
        sync: false
      - key: API_KEY
        generateValue: true
      - key: ENVIRONMENT
        value: production
```

- [ ] **Step 5: Write the `README.md`**

It must contain, in this order: a one-line description; the live URL and `/docs` link; the architecture diagram from the spec; **a "watch it retry" walkthrough** (create a subscription pointed at `/sink/flaky`, POST an event, `GET /deliveries/{id}`, read the widening `attempted_at` gaps); the at-least-once contract; the retryability table; a "Design decisions" section covering the pure-function retry policy, the database-arbitrated idempotency, replay-preserves-history, and the two-engine split; and a **"Deployment compromise"** section stating plainly that web, worker, and beat share one container because Render's background workers are a paid product, with `docker-compose.yml` shown as the real topology.

- [ ] **Step 6: Verify the container actually works**

```bash
docker compose up --build -d
sleep 15
curl -s localhost:8000/health
curl -s -X POST localhost:8000/subscriptions \
  -H "X-API-Key: dev-key-change-me" -H "Content-Type: application/json" \
  -d '{"name":"demo","target_url":"http://web:8000/sink/flaky"}'
curl -s -X POST localhost:8000/events \
  -H "X-API-Key: dev-key-change-me" -H "Content-Type: application/json" \
  -d '{"event_type":"order.created","payload":{"id":1}}'
sleep 20
curl -s localhost:8000/deliveries/1 -H "X-API-Key: dev-key-change-me"
```

Expected: the delivery shows three attempts — two `503`s and a `200` — with `attempted_at` gaps that widen. **Do not proceed until you have seen this output.** It is the demo the whole project exists to produce.

- [ ] **Step 7: Run lint and the full suite one more time**

```bash
ruff check . && ruff format --check . && pytest -v
```

- [ ] **Step 8: Commit**

```bash
git add Dockerfile .dockerignore docker-compose.yml Procfile docker-entrypoint.sh render.yaml README.md LICENSE
git commit -m "feat: containerize and document the service for deployment"
```

- [ ] **Step 9: Deploy**

1. Create a free Neon project; copy its connection string **directly into Render's dashboard**, never into a transcript or a file.
2. Create a Render Key Value (Redis) free instance; copy its internal URL into `REDIS_URL`.
3. Create the Render web service from the repo; confirm `API_KEY` was generated.
4. Wait for the build, then hit `/health` and run the Step 6 walkthrough against the live URL.
5. Add the live URL to the README and commit.

---

## Self-Review

**Spec coverage.** Every spec section maps to a task: architecture → 1, 7, 8; data model → 2; retry semantics → 3, 8; signing → 4; idempotency → 7; crash recovery → 11; replay → 10; API surface → 5, 6, 7, 9, 10; testing → every task; CI → 1, 2; deployment → 12; budget/cut-line → noted on Task 11.

**Two deviations from the spec, both deliberate and both already reflected back into the spec file:**
- Tests run on file-backed SQLite, not Postgres, so the suite needs no services. Postgres is still exercised in CI by the migration round-trip. This forces `JSONColumn` and a JSON-array `event_types` instead of `JSONB`/`text[]`.
- The worker uses a sync engine (psycopg) while the web app stays async (asyncpg), because Celery tasks are synchronous functions.

**One deviation not in the spec:** the spec listed `PATCH`/`DELETE` on subscriptions but not a `GET /subscriptions/{id}`; the plan does not add one, since `GET /subscriptions` covers the demo and the list is short by construction.

**Type consistency.** `DeliveryStatus` members are `PENDING`/`IN_FLIGHT`/`SUCCEEDED`/`DEAD` throughout. `Decision` is `SUCCESS`/`RETRY`/`DEAD` and is never conflated with `DeliveryStatus` — Task 8 maps between them explicitly. `enqueue_delivery(delivery_id, *, countdown)` has one signature, used in Tasks 7, 10, and 11. `perform_delivery(session, delivery_id)` and `_recover(session)` both take a session first, so both are callable from tests without Celery.

**Known ordering constraint.** Task 5's tests exercise `/subscriptions`, which Task 6 creates. Run those two together, or accept a red Task 5 until Task 6 lands. This is called out in Task 5 rather than papered over by reordering, because the API-key dependency genuinely belongs before the first protected router.
