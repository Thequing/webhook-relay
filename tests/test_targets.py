"""Which subscriber origins a deployment will call.

Pure policy, same shape as app/services/retry.py: no session, no clock, no
network, so the awkward cases can be enumerated rather than argued about.
"""

from __future__ import annotations

import pytest

from app.services.targets import is_allowed, normalize_origin

DEMO = "https://webhook-relay-3zgr.onrender.com"


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://x.test/hook", "https://x.test"),
        ("https://x.test", "https://x.test"),
        ("http://x.test/a/b?c=d#e", "http://x.test"),
        ("https://X.TEST/hook", "https://x.test"),
        ("https://x.test:8443/hook", "https://x.test:8443"),
        # An explicit default port is the same origin as an implicit one.
        ("https://x.test:443/hook", "https://x.test"),
        ("http://x.test:80/hook", "http://x.test"),
        ("  https://x.test/hook  ", "https://x.test"),
    ],
)
def test_normalize_origin_reduces_a_url_to_its_origin(url: str, expected: str) -> None:
    assert normalize_origin(url) == expected


@pytest.mark.parametrize(
    "url",
    [
        "ftp://x.test/hook",
        "file:///etc/passwd",
        "not a url",
        "https://",
        "https://x.test:99999/hook",
        "",
    ],
)
def test_normalize_origin_refuses_what_it_cannot_read(url: str) -> None:
    assert normalize_origin(url) is None


def test_an_empty_allowlist_permits_anything() -> None:
    """The right default for local development and for a private operator."""
    assert is_allowed("https://anywhere.test/hook", ()) is True


def test_an_allowed_origin_passes() -> None:
    assert is_allowed(f"{DEMO}/sink/flaky", (DEMO,)) is True


def test_a_different_origin_is_refused() -> None:
    """The whole point: a published API key must not reach someone else's server."""
    assert is_allowed("https://evil.test/collect", (DEMO,)) is False


def test_the_path_does_not_widen_the_origin() -> None:
    """A URL whose *path* mentions the allowed host is still a foreign origin."""
    assert is_allowed(f"https://evil.test/{DEMO}", (DEMO,)) is False


def test_a_subdomain_of_an_allowed_origin_is_refused() -> None:
    assert is_allowed("https://evil.onrender.com/x", (DEMO,)) is False


def test_a_prefix_of_an_allowed_host_is_refused() -> None:
    """Guards against a substring match standing in for an origin comparison."""
    assert (
        is_allowed("https://webhook-relay-3zgr.onrender.com.evil.test/x", (DEMO,))
        is False
    )


def test_scheme_must_match_the_allowlist() -> None:
    assert is_allowed("http://webhook-relay-3zgr.onrender.com/x", (DEMO,)) is False


def test_an_unreadable_url_is_refused_when_an_allowlist_is_set() -> None:
    assert is_allowed("ftp://x.test/hook", (DEMO,)) is False


def test_any_listed_origin_is_accepted() -> None:
    allowlist = (DEMO, "https://staging.test")
    assert is_allowed("https://staging.test/hook", allowlist) is True
