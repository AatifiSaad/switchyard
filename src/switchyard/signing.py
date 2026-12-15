"""Webhook signatures following the Standard Webhooks spec (https://www.standardwebhooks.com).

Headers on every delivery:
  webhook-id         stable message id (same on every retry) -> receivers use it to de-duplicate
  webhook-timestamp  unix seconds -> receivers reject old messages (replay protection)
  webhook-signature  "v1,<base64 HMAC-SHA256(secret, f'{id}.{timestamp}.{body}')>"
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
import time
from collections.abc import Mapping

SECRET_PREFIX = "whsec_"


class InvalidSignature(Exception):
    pass


def generate_secret() -> str:
    return SECRET_PREFIX + base64.b64encode(os.urandom(24)).decode()


def _key(secret: str) -> bytes:
    return base64.b64decode(secret.removeprefix(SECRET_PREFIX))


def sign(secret: str, msg_id: str, timestamp: int, body: bytes) -> str:
    signed = f"{msg_id}.{timestamp}.".encode() + body
    mac = hmac.new(_key(secret), signed, hashlib.sha256).digest()
    return "v1," + base64.b64encode(mac).decode()


def verify(
    secret: str, headers: Mapping[str, str], body: bytes, tolerance_s: int = 300, now: float | None = None
) -> None:
    try:
        msg_id = headers["webhook-id"]
        timestamp = int(headers["webhook-timestamp"])
        signatures = headers["webhook-signature"]
    except (KeyError, ValueError) as exc:
        raise InvalidSignature(f"missing or malformed header: {exc}") from exc
    now = time.time() if now is None else now
    if abs(now - timestamp) > tolerance_s:
        raise InvalidSignature("timestamp outside tolerance")
    expected = sign(secret, msg_id, timestamp, body)
    # Several signatures may be sent during secret rotation, space separated.
    for candidate in signatures.split(" "):
        if hmac.compare_digest(candidate.encode(), expected.encode()):
            return
    raise InvalidSignature("no matching signature")
