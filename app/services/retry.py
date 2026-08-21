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
    cap_value = cap if cap is not None else settings.backoff_cap_seconds
    ceiling = min(2 ** (attempt - 1), cap_value)
    draw = rand or (lambda upper: random.uniform(0.0, upper))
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
