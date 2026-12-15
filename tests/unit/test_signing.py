import base64
import hashlib
import hmac

import pytest

from switchyard.signing import InvalidSignature, generate_secret, sign, verify


def _headers(secret, msg_id="evt_1", ts=1_700_000_000, body=b'{"a":1}'):
    return {"webhook-id": msg_id, "webhook-timestamp": str(ts), "webhook-signature": sign(secret, msg_id, ts, body)}


def test_signature_matches_standard_webhooks_construction():
    secret = generate_secret()
    assert secret.startswith("whsec_")
    body = b'{"hello":"world"}'
    expected = base64.b64encode(
        hmac.new(base64.b64decode(secret[6:]), b"msg_1.1700000000." + body, hashlib.sha256).digest()
    ).decode()
    assert sign(secret, "msg_1", 1_700_000_000, body) == "v1," + expected


def test_verify_accepts_valid_and_rotated_signatures():
    secret, old = generate_secret(), generate_secret()
    h = _headers(secret)
    verify(secret, h, b'{"a":1}', now=1_700_000_010)
    # During secret rotation several signatures are sent; any match is enough.
    h2 = dict(h, **{"webhook-signature": sign(old, "evt_1", 1_700_000_000, b'{"a":1}') + " " + h["webhook-signature"]})
    verify(secret, h2, b'{"a":1}', now=1_700_000_010)


@pytest.mark.parametrize(
    "mutate",
    [
        lambda h, b: (h, b'{"a":2}'),  # tampered body
        lambda h, b: (dict(h, **{"webhook-id": "evt_2"}), b),  # id swapped
        lambda h, b: ({k: v for k, v in h.items() if k != "webhook-signature"}, b),  # missing header
    ],
)
def test_verify_rejects_tampering(mutate):
    secret = generate_secret()
    headers, body = mutate(_headers(secret), b'{"a":1}')
    with pytest.raises(InvalidSignature):
        verify(secret, headers, body, now=1_700_000_010)


def test_verify_rejects_replayed_old_messages():
    secret = generate_secret()
    with pytest.raises(InvalidSignature, match="tolerance"):
        verify(secret, _headers(secret), b'{"a":1}', now=1_700_000_000 + 3600)
