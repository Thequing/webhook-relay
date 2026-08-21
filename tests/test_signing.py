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
