import pytest

from klaxon.patient import signatures
from klaxon.patient.signatures import SignatureError

SECRET = b"s3cret"
BODY = b'{"id":"evt_0001"}'
NOW = 1_791_504_000


def test_round_trip_returns_the_signed_timestamp():
    header = signatures.sign(SECRET, NOW, BODY)
    assert signatures.verify(header, BODY, SECRET, now=NOW) == NOW


@pytest.mark.parametrize(
    ("header", "body", "secret", "now"),
    [
        (None, BODY, SECRET, NOW),  # missing header
        ("", BODY, SECRET, NOW),
        (signatures.sign(b"wrong", NOW, BODY), BODY, SECRET, NOW),  # signed with another secret
        (signatures.sign(SECRET, NOW, BODY), b'{"id":"evt_9999"}', SECRET, NOW),  # body changed after signing
        (signatures.sign(SECRET, NOW, BODY), BODY, SECRET, NOW + 301),  # too old: a replay
        (signatures.sign(SECRET, NOW, BODY), BODY, SECRET, NOW - 301),  # from the future
    ],
)
def test_rejects_requests_it_cannot_prove(header, body, secret, now):
    with pytest.raises(SignatureError):
        signatures.verify(header, body, secret, now=now)


def test_the_tolerance_window_is_inclusive_at_300_seconds():
    header = signatures.sign(SECRET, NOW, BODY)
    assert signatures.verify(header, BODY, SECRET, now=NOW + 300) == NOW
    with pytest.raises(SignatureError):
        signatures.verify(header, BODY, SECRET, now=NOW + 301)


@pytest.mark.parametrize(
    "header",
    [
        "garbage",
        "t=,v1=",
        "t=abc,v1=00",
        f"t={NOW}",  # no signature at all
        f"t={NOW},v1=",  # an empty signature
        f"t={NOW},v1={signatures.compute(SECRET, NOW, BODY)[:32]}",  # half of the right digest
        "v1=00",  # no timestamp
        f"t={'9' * 5000},v1=00",  # int() would raise past 4300 digits
        "t=²,v1=00",  # a Unicode digit that int() rejects
        f"t={NOW},v1=éé",  # non-ASCII: hmac.compare_digest would raise TypeError
        b"t=1,v1=\xff",  # raw header bytes that are not ASCII
        12345,  # not a header at all
    ],
)
def test_malformed_headers_are_rejected_not_a_crash(header):
    # Every bad header must become SignatureError (a 400), never another exception (a 500).
    with pytest.raises(SignatureError):
        signatures.verify(header, BODY, SECRET, now=NOW)


def test_a_valid_header_given_as_raw_bytes_is_accepted():
    header = signatures.sign(SECRET, NOW, BODY).encode()
    assert signatures.verify(header, BODY, SECRET, now=NOW) == NOW


def test_any_matching_v1_candidate_is_accepted():
    # During secret rotation a provider can send two signatures; one valid one is enough.
    good = signatures.compute(SECRET, NOW, BODY)
    assert signatures.verify(f"t={NOW},v1=deadbeef,v1={good}", BODY, SECRET, now=NOW) == NOW


# Known gap 2: the signature the receiver forwards, checked again in a consumer (verify_forwarded) ------------------

FORWARDED = signatures.sign(SECRET, NOW, BODY)  # the one form the receiver writes


def test_a_forwarded_signature_is_taken_as_text_or_bytes_and_gives_the_signed_timestamp():
    assert signatures.verify_forwarded(FORWARDED, BODY, [SECRET]) == NOW
    assert signatures.verify_forwarded(FORWARDED.encode(), BODY, [SECRET]) == NOW


def test_a_forwarded_signature_has_no_time_window():
    """A consumer may read an event long after the receiver took it: the receiver's five minutes guard its door."""
    assert signatures.verify_forwarded(signatures.sign(SECRET, 1, BODY), BODY, [SECRET]) == 1


def test_a_forwarded_signature_made_with_either_current_secret_is_taken():
    new = b"n3w-secret"
    assert signatures.verify_forwarded(signatures.sign(new, NOW, BODY), BODY, [SECRET, new]) == NOW


@pytest.mark.parametrize(
    "header",
    [
        None,
        b"",
        " " + FORWARDED,  # the receiver never writes it so
        FORWARDED + ",v1=" + "0" * 64,  # a part the receiver never writes
        f"v1={signatures.compute(SECRET, NOW, BODY)},t={NOW}",  # its parts the other way round
        f"t={NOW},v1={signatures.compute(SECRET, NOW, BODY).upper()}",  # hex in capitals
        f"t={'9' * 5000},v1={'0' * 64}",  # a timestamp int() would refuse to read: a crash, not a refusal
        f"t={NOW},v1={'é' * 64}",  # not ASCII
        FORWARDED.encode() + b"\xff",  # bytes that are not ASCII
    ],
)
def test_a_forwarded_signature_in_any_other_form_is_refused_not_a_crash(header):
    with pytest.raises(SignatureError, match="^(missing|malformed) signature header$"):
        signatures.verify_forwarded(header, BODY, [SECRET])


@pytest.mark.parametrize(
    ("header", "body", "secrets"),
    [
        (signatures.sign(b"wrong", NOW, BODY), BODY, [SECRET]),  # signed with another secret
        (FORWARDED, b'{"id":"evt_9999"}', [SECRET]),  # the body changed after signing
        (FORWARDED, BODY, []),  # no secret: nothing matches
    ],
)
def test_a_forwarded_signature_that_does_not_match_is_refused(header, body, secrets):
    with pytest.raises(SignatureError, match="^signature mismatch$"):
        signatures.verify_forwarded(header, body, secrets)


def test_a_message_with_no_body_has_nothing_signed():
    with pytest.raises(SignatureError, match="^no message body$"):
        signatures.verify_forwarded(FORWARDED, None, [SECRET])
