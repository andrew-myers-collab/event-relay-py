"""HMAC-SHA256 request signatures.

The signed text is the decimal Unix timestamp, a dot, and the raw body.
The timestamp travels in its own header, so a receiver can reject old requests.
"""
import hashlib
import hmac
import re

TIMESTAMP_HEADER = "X-Relay-Timestamp"
SIGNATURE_HEADER = "X-Relay-Signature"
PREFIX = "sha256="


class SignError(Exception):
    """A signature check failed."""


class BadTimestamp(SignError):
    pass


class Expired(SignError):
    pass


class Mismatch(SignError):
    pass


BAD_TIMESTAMP = "timestamp header is missing or not a number"
EXPIRED = "timestamp is outside the allowed window"
MISMATCH = "signature does not match"


def sign(secret, ts, body):
    """Return the signature header value for a body sent at Unix time ts."""
    mac = hmac.new(secret.encode(), str(ts).encode() + b"." + body, hashlib.sha256)
    return PREFIX + mac.hexdigest()


def apply(headers, secret, body, now):
    """Set both headers on a dict for a body sent at Unix time now (whole seconds)."""
    ts = int(now)
    headers[TIMESTAMP_HEADER] = str(ts)
    headers[SIGNATURE_HEADER] = sign(secret, ts, body)


def verify(secret, headers, body, now, tolerance=0):
    """Check a request. Tolerance in seconds; zero skips the age check.

    headers needs a get(name) method that ignores case.
    """
    raw = headers.get(TIMESTAMP_HEADER) or ""
    if not re.fullmatch(r"[+-]?[0-9]+", raw):
        raise BadTimestamp(BAD_TIMESTAMP)
    ts = int(raw)
    if tolerance > 0 and abs(now - ts) > tolerance:
        raise Expired(EXPIRED)
    want = sign(secret, ts, body)
    if not hmac.compare_digest((headers.get(SIGNATURE_HEADER) or "").encode(), want.encode()):
        raise Mismatch(MISMATCH)
