"""Which subscriber origins this deployment is willing to POST to.

A relay that will send anything anywhere is an open proxy. The public demo
publishes its API key so a recruiter can drive it, which would otherwise let
anyone point a subscription at any server on the internet and have this
service deliver to it five times, with retries, from our account.

The allowlist closes that. An empty allowlist means no restriction, which is
the right default for local development and for an operator running this
privately -- the restriction is configuration, not a hardcoded special case
for one deployment.

Pure functions, like app/services/retry.py: the router owns the I/O, this
module owns the policy.
"""

from __future__ import annotations

from urllib.parse import urlsplit

#: Schemes we deliver over, and the port each implies.
DEFAULT_PORTS = {"http": 80, "https": 443}


def normalize_origin(url: str) -> str | None:
    """Reduce a URL to ``scheme://host[:port]``, or ``None`` if unusable.

    Comparing origins rather than strings is what makes the check sound. A
    substring test would accept ``https://evil.test/https://ours.example`` and
    ``https://ours.example.evil.test`` -- both of which mention the allowed
    host and neither of which is it.
    """
    try:
        parts = urlsplit(url.strip())
    except ValueError:
        return None

    if parts.scheme not in DEFAULT_PORTS:
        return None

    try:
        port = parts.port
    except ValueError:
        # A port that is not a number, or is out of range.
        return None

    if not parts.hostname:
        return None

    host = parts.hostname.lower()
    if port is None or port == DEFAULT_PORTS[parts.scheme]:
        return f"{parts.scheme}://{host}"
    return f"{parts.scheme}://{host}:{port}"


def is_allowed(url: str, allowlist: tuple[str, ...]) -> bool:
    """Is ``url`` one this deployment may deliver to?

    An empty allowlist permits everything. A configured one permits exactly
    the origins it names -- and nothing it cannot parse.
    """
    if not allowlist:
        return True
    origin = normalize_origin(url)
    return origin is not None and origin in allowlist
