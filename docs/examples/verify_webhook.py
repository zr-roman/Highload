"""Example of a webhook receiver check, standard library only (docs/webhooks-contract.md).

Run it as a script to check the algorithm against the golden file the Go service is tested with:

    python docs/examples/verify_webhook.py

verify() is what a receiver calls with the RAW body of the request, before any JSON parsing.
"""

import base64
import hashlib
import hmac
import json
import sys
import time
from pathlib import Path

TOLERANCE_SECONDS = 5 * 60


def verify(secret: str, webhook_id: str, timestamp: str, signature_header: str, body: bytes, now: float) -> bool:
    try:
        ts = int(timestamp)
    except ValueError:
        return False
    if abs(now - ts) > TOLERANCE_SECONDS:
        return False  # too old (a replay) or from the future
    # The timestamp is signed as the text of the header, not as a number.
    signed = webhook_id.encode() + b"." + timestamp.encode() + b"." + body
    expected = hmac.new(secret.encode(), signed, hashlib.sha256).digest()
    for part in signature_header.split():
        version, _, encoded = part.partition(",")
        if version != "v1":
            continue
        try:
            got = base64.b64decode(encoded, validate=True)
        except ValueError:
            continue
        if hmac.compare_digest(got, expected):  # constant time
            return True
    return False


def main() -> int:
    path = Path(__file__).resolve().parents[2] / "src" / "webhook-service" / "testdata" / "signature-golden.json"
    g = json.loads(path.read_text(encoding="utf-8"))
    body = g["body"].encode()
    at = float(g["timestamp"])
    assert verify(g["secret"], g["webhookId"], g["timestamp"], g["signature"], body, at), "golden signature rejected"
    assert not verify(g["secret"], g["webhookId"], g["timestamp"], g["signature"], body + b" ", at), "changed body accepted"
    assert not verify(g["secret"], g["webhookId"] + "x", g["timestamp"], g["signature"], body, at), "changed id accepted"
    assert not verify(g["secret"], g["webhookId"], g["timestamp"], g["signature"], body, at + TOLERANCE_SECONDS + 1), "old request accepted"
    assert not verify(g["secret"], g["webhookId"], g["timestamp"], g["signature"], body, time.time()), "years-old request accepted"
    print("ok: the golden signature is verified, the changed and the old requests are rejected")
    return 0


if __name__ == "__main__":
    sys.exit(main())
