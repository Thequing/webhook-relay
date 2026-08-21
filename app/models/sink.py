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
