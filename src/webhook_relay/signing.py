"""Signatures in the Standard Webhooks format (https://www.standardwebhooks.com).

signed content = "{msg_id}.{timestamp}.{body}", HMAC-SHA256 with the endpoint secret,
sent as `webhook-signature: v1,<base64>`. Receivers verify it and reject old timestamps,
which stops both forged and replayed requests.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import secrets
import time

PREFIX = "whsec_"


def new_secret() -> str:
    return PREFIX + base64.b64encode(secrets.token_bytes(32)).decode()


def _key(secret: str) -> bytes:
    return base64.b64decode(secret.removeprefix(PREFIX))


def sign(secret: str, msg_id: str, timestamp: int, body: bytes) -> str:
    content = f"{msg_id}.{timestamp}.".encode() + body
    digest = hmac.new(_key(secret), content, hashlib.sha256).digest()
    return "v1," + base64.b64encode(digest).decode()


def headers(secret: str, msg_id: str, body: bytes, now: int | None = None) -> dict[str, str]:
    ts = int(now if now is not None else time.time())
    return {
        "webhook-id": msg_id,
        "webhook-timestamp": str(ts),
        "webhook-signature": sign(secret, msg_id, ts, body),
        "content-type": "application/json",
    }


class InvalidSignature(Exception):
    pass


def verify(
    secret: str,
    headers: dict[str, str],
    body: bytes,
    tolerance: int = 300,
    now: int | None = None,
) -> None:
    """What a receiver runs. Raises InvalidSignature on any problem."""
    h = {k.lower(): v for k, v in headers.items()}
    try:
        msg_id, ts = h["webhook-id"], int(h["webhook-timestamp"])
        sent = h["webhook-signature"].split()
    except (KeyError, ValueError) as exc:
        raise InvalidSignature("missing or malformed headers") from exc
    now = int(now if now is not None else time.time())
    if abs(now - ts) > tolerance:
        raise InvalidSignature("timestamp outside tolerance")
    expected = sign(secret, msg_id, ts, body)
    # Several signatures may be sent during secret rotation; any valid one is enough.
    if not any(hmac.compare_digest(expected, s) for s in sent):
        raise InvalidSignature("no matching signature")
