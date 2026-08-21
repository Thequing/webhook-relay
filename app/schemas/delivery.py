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
