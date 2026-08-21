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
    if x_api_key is None or not hmac.compare_digest(
        x_api_key.encode(), settings.api_key.encode()
    ):
        raise AuthenticationError()
