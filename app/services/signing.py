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
    parts = dict(piece.split("=", 1) for piece in header.split(",") if "=" in piece)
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
