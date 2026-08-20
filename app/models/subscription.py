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
