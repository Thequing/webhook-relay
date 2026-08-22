from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.config import settings
from app.services.targets import is_allowed


def _validate_target_url_scheme(value: str) -> str:
    if not value.startswith(("http://", "https://")):
        raise ValueError("target_url must be an http:// or https:// URL")
    # Read the allowlist at call time, not import time, so a deployment can be
    # reconfigured -- and so tests can restrict a single case.
    allowlist = settings.target_origin_allowlist
    if not is_allowed(value, allowlist):
        raise ValueError(
            "target_url origin is not permitted on this deployment. "
            f"Allowed: {', '.join(allowlist)}"
        )
    return value


class SubscriptionCreate(BaseModel):
    name: str = Field(min_length=1, max_length=120)
    target_url: str = Field(max_length=2048)
    event_types: list[str] = Field(default_factory=lambda: ["*"])

    @field_validator("target_url")
    @classmethod
    def must_be_http(cls, value: str) -> str:
        return _validate_target_url_scheme(value)


class SubscriptionUpdate(BaseModel):
    name: str | None = Field(default=None, min_length=1, max_length=120)
    target_url: str | None = None
    event_types: list[str] | None = None
    is_active: bool | None = None

    @field_validator("target_url")
    @classmethod
    def must_be_http(cls, value: str | None) -> str | None:
        if value is None:
            return value
        return _validate_target_url_scheme(value)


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
