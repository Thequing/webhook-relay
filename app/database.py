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
