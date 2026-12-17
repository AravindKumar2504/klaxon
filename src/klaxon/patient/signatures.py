"""Webhook signatures: HMAC-SHA256 over "<timestamp>.<raw body>".

The same shape as Stripe's documented v1 scheme, written from scratch. The
provider signs every delivery; our endpoint verifies before it trusts the body.
The timestamp is signed too, so a captured request stops working after five
minutes. Inside that window a replay looks like a duplicate delivery, which is
one more reason the handler must be idempotent.

Known gap 2: the receiver forwards the provider's signature with each event,
in the Kafka header FORWARDED_HEADER, and both consumers check it again
before they apply anything (verify_forwarded). So a message written to Kafka
by anything but the receiver, without the provider's signature over its exact
bytes, is never booked. The receiver and the consumers read their secrets the
same way (secrets_from_env).
"""

from __future__ import annotations

import hashlib
import hmac
import os
import re
from collections.abc import Mapping, Sequence

HEADER = "Klaxon-Signature"
DEFAULT_TOLERANCE_SECONDS = 300
_MAX_TIMESTAMP_DIGITS = 12  # int() of a huge digit string raises, so cap it first
SECRET_VERSIONS = ("v1", "v2")  # each held in WEBHOOK_SECRET_<VERSION>
# The Kafka header that carries the provider's signature from the receiver to the consumers.
FORWARDED_HEADER = "klaxon-signature"
# The one form the receiver writes it in: what sign() makes. ASCII digits and lowercase hex only.
_FORWARDED = re.compile(r"t=([0-9]{1,12}),v1=([0-9a-f]{64})")


class SignatureError(ValueError):
    """The request cannot be proven to come from the provider: answer 400, post nothing."""


def compute(secret: bytes, timestamp: int, body: bytes) -> str:
    signed_payload = str(timestamp).encode() + b"." + body
    return hmac.new(secret, signed_payload, hashlib.sha256).hexdigest()


def sign(secret: bytes, timestamp: int, body: bytes) -> str:
    return f"t={timestamp},v1={compute(secret, timestamp, body)}"


def verify(
    header: str | bytes | None,
    body: bytes,
    secret: bytes,
    now: int,
    tolerance_seconds: int = DEFAULT_TOLERANCE_SECONDS,
) -> int:
    """Return the signed timestamp, or raise SignatureError.

    A bad header of any shape (missing, malformed, non-ASCII, raw bytes) must
    end in SignatureError (a 400), never in some other exception (a 500 and a
    crash loop of provider retries).
    """
    if isinstance(header, bytes):  # some servers hand over raw header bytes
        try:
            header = header.decode("ascii")
        except UnicodeDecodeError:
            raise SignatureError("malformed signature header") from None
    if not isinstance(header, str) or not header:
        raise SignatureError("missing signature header")

    timestamp: int | None = None
    candidates: list[str] = []
    for part in header.split(","):
        key, sep, value = part.strip().partition("=")
        if not sep:
            raise SignatureError("malformed signature header")
        if key == "t":
            if not (value.isascii() and value.isdigit()) or len(value) > _MAX_TIMESTAMP_DIGITS:
                raise SignatureError("malformed timestamp")
            timestamp = int(value)
        elif key == "v1" and value.isascii():
            # compare_digest raises TypeError on non-ASCII str, and a non-ASCII
            # value can never equal a hex digest anyway, so skip it.
            candidates.append(value)

    if timestamp is None or not candidates:
        raise SignatureError("malformed signature header")
    if abs(now - timestamp) > tolerance_seconds:
        raise SignatureError("timestamp outside tolerance (possible replay)")

    expected = compute(secret, timestamp, body)
    if not any(hmac.compare_digest(expected, candidate) for candidate in candidates):
        raise SignatureError("signature mismatch")
    return timestamp


def verify_forwarded(header: str | bytes | None, body: object, secrets: Sequence[bytes]) -> int:
    """Check again, in a consumer, the provider's signature the receiver forwarded with an event (FORWARDED_HEADER).

    Return the signed timestamp, or raise SignatureError. The same HMAC as verify(), over the message's exact bytes,
    with any of our current secrets (two during a rotation; with none, nothing matches). It takes only the form the
    receiver writes, "t=<timestamp>,v1=<64 lowercase hex digits>", and nothing else.

    It has no time window, on purpose: a consumer may read an event long after the receiver took it (a stalled
    consumer, a replay of the topic). The window guards the receiver's door; past it, a copy of a real event is a
    duplicate, and each consumer applies an event once.
    """
    if isinstance(header, bytes):  # confluent_kafka hands over a header's value as bytes
        try:
            header = header.decode("ascii")
        except UnicodeDecodeError:
            raise SignatureError("malformed signature header") from None
    if not isinstance(header, str) or not header:
        raise SignatureError("missing signature header")
    form = _FORWARDED.fullmatch(header)
    if form is None:
        raise SignatureError("malformed signature header")
    if not isinstance(body, (bytes, bytearray)):
        raise SignatureError("no message body")  # a Kafka message with a null value: nothing was signed
    timestamp, candidate, signed = int(form[1]), form[2], bytes(body)
    if not any(hmac.compare_digest(compute(secret, timestamp, signed), candidate) for secret in secrets):
        raise SignatureError("signature mismatch")
    return timestamp


def secrets_from_env(environ: Mapping[str, str] = os.environ) -> list[bytes]:
    """The secrets of the versions WEBHOOK_SECRET_VERSION names (v1 by default), each from WEBHOOK_SECRET_<VERSION>. A
    version it does not know, or one whose secret is missing, stops the service: it never runs with no secret."""
    versions = [item.strip() for item in (environ.get("WEBHOOK_SECRET_VERSION") or "v1").split(",") if item.strip()]
    secrets = []
    for version in versions:
        if version not in SECRET_VERSIONS:
            raise RuntimeError(
                f"WEBHOOK_SECRET_VERSION names {version!r}; the versions are {', '.join(SECRET_VERSIONS)}"
            )
        secret = environ.get(f"WEBHOOK_SECRET_{version.upper()}")
        if not secret:
            raise RuntimeError(f"missing required setting WEBHOOK_SECRET_{version.upper()}")
        secrets.append(secret.encode())
    if not secrets:
        raise RuntimeError("WEBHOOK_SECRET_VERSION names no version")
    return secrets
