import pytest

from app.services.signing import generate_secret, sign, verify

SECRET = "whsec_test_secret"
BODY = b'{"event":"order.created"}'


def test_signature_has_the_expected_shape() -> None:
    header = sign(SECRET, BODY, timestamp=1_700_000_000)
    assert header.startswith("t=1700000000,v1=")
    assert len(header.split("v1=")[1]) == 64  # sha256 hex


def test_a_valid_signature_verifies() -> None:
    header = sign(SECRET, BODY, timestamp=1_700_000_000)
    assert verify(SECRET, BODY, header, now=1_700_000_010) is True


def test_a_tampered_body_fails() -> None:
    header = sign(SECRET, BODY, timestamp=1_700_000_000)
    assert verify(SECRET, b'{"event":"evil"}', header, now=1_700_000_010) is False


def test_the_wrong_secret_fails() -> None:
    header = sign(SECRET, BODY, timestamp=1_700_000_000)
    assert verify("other", BODY, header, now=1_700_000_010) is False


def test_an_old_signature_is_refused() -> None:
    """Signing the timestamp is what stops a captured request being replayed."""
    header = sign(SECRET, BODY, timestamp=1_700_000_000)
    assert verify(SECRET, BODY, header, now=1_700_000_000 + 3600) is False


@pytest.mark.parametrize("header", ["", "garbage", "t=abc,v1=xx", "v1=deadbeef"])
def test_malformed_headers_fail_closed(header: str) -> None:
    assert verify(SECRET, BODY, header, now=1_700_000_010) is False


def test_generated_secrets_are_unique_and_long_enough() -> None:
    secrets = {generate_secret() for _ in range(100)}
    assert len(secrets) == 100
    assert all(len(s) >= 32 for s in secrets)


def test_a_signature_cannot_be_replayed_with_a_refreshed_timestamp() -> None:
    """If the timestamp is not in the digest, an attacker could capture a
    legitimate signature t=OLD,v1=D and replay it as t=NOW,v1=D within the
    tolerance window. This test fails if the timestamp leaves the digest.
    """
    # Sign at an old timestamp
    old_header = sign(SECRET, BODY, timestamp=1_700_000_000)
    old_digest = old_header.split("v1=")[1]

    # Hand-construct a header with a fresh timestamp but the captured digest
    replayed_header = f"t=1_700_000_100,v1={old_digest}"

    # Even though the new timestamp is in tolerance, verify must reject it
    # because the digest was computed with the old timestamp
    assert verify(SECRET, BODY, replayed_header, now=1_700_000_150) is False


def test_the_tolerance_is_enforced_for_future_dated_signatures() -> None:
    """The tolerance check uses abs(current - timestamp), which is symmetric,
    but only the past direction is exercised by test_an_old_signature_is_refused.
    A future-dated signature far outside the window must also be rejected.
    """
    header = sign(SECRET, BODY, timestamp=1_700_000_000)
    # One hour in the future (well past 300-second tolerance)
    assert verify(SECRET, BODY, header, now=1_700_000_000 - 3600) is False
