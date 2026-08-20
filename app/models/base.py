"""Declarative base and the shared column types."""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy import JSON, DateTime, TypeDecorator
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
