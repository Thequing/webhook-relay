import pytest

from app.services.retry import Decision, backoff_seconds, classify, parse_retry_after


@pytest.mark.parametrize("code", [200, 201, 202, 204, 299])
def test_2xx_succeeds(code: int) -> None:
    assert classify(code) is Decision.SUCCESS


@pytest.mark.parametrize("code", [500, 502, 503, 504, 408, 429])
def test_server_errors_and_throttling_are_retryable(code: int) -> None:
    assert classify(code) is Decision.RETRY


@pytest.mark.parametrize("code", [400, 401, 403, 404, 410, 422])
def test_client_errors_are_dead_on_arrival(code: int) -> None:
    """The subscriber said the request is wrong. Repeating it is a bug."""
    assert classify(code) is Decision.DEAD


def test_transport_exceptions_are_retryable() -> None:
    assert classify(None, exception=True) is Decision.RETRY


@pytest.mark.parametrize(
    ("attempt", "ceiling"), [(1, 1), (2, 2), (3, 4), (4, 8), (5, 16)]
)
def test_backoff_stays_within_its_ceiling(attempt: int, ceiling: float) -> None:
    for _ in range(200):
        delay = backoff_seconds(attempt)
        assert 0.0 <= delay <= ceiling


def test_backoff_is_capped() -> None:
    # Identity function: both orderings return 60
    assert backoff_seconds(30, rand=lambda upper: upper) == 60.0
    # Half function: only cap-before-draw (correct) returns 30
    assert backoff_seconds(30, cap=60, rand=lambda upper: upper / 2) == 30.0


def test_backoff_uses_full_jitter_not_a_fixed_curve() -> None:
    """Without jitter, simultaneous failures resynchronise into herds."""
    delays = {backoff_seconds(5) for _ in range(50)}
    assert len(delays) > 1


def test_backoff_rejects_non_positive_attempts() -> None:
    with pytest.raises(ValueError):
        backoff_seconds(0)


def test_backoff_cap_zero_is_honored() -> None:
    # Explicitly passed cap=0 should not be silently ignored
    assert backoff_seconds(1, cap=0, rand=lambda upper: upper) == 0.0


@pytest.mark.parametrize(
    ("header", "expected"),
    [("5", 5), ("60", 60), ("1", 1), (None, None), ("", None), ("abc", None)],
)
def test_retry_after_parses_delta_seconds(
    header: str | None, expected: int | None
) -> None:
    assert parse_retry_after(header) == expected


@pytest.mark.parametrize("header", ["0", "-3", "61", "86400"])
def test_retry_after_outside_the_clamp_is_ignored(header: str) -> None:
    """A subscriber must not be able to pin a worker slot for an hour."""
    assert parse_retry_after(header) is None


@pytest.mark.parametrize("header", ["  5  ", "\t5\n", " 5"])
def test_retry_after_tolerates_surrounding_whitespace(header: str) -> None:
    assert parse_retry_after(header) == 5


@pytest.mark.parametrize(
    "header",
    ["Wed, 21 Oct 2026 07:28:00 GMT", "Fri, 31 Dec 1999 23:59:59 GMT"],
)
def test_retry_after_ignores_the_http_date_form(header: str) -> None:
    """Only delta-seconds is honored; the date form needs clock agreement.

    Falling back to the backoff curve is the safe answer: an HTTP-date read
    against a skewed clock could park a delivery for hours or fire it at once.
    """
    assert parse_retry_after(header) is None
