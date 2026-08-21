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
