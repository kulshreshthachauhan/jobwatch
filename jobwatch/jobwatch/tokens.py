"""Signed, expiring tokens for the action buttons in emails (approve / reject / stop).

The token carries who it was sent to, so every click is audited against a real person.
Links open a confirmation page; the action only runs on the POST from that page, so mail
scanners that pre-open links (e.g. Outlook Safe Links) can't trigger anything.
"""
import base64
import hashlib
import hmac
import json
import time


def make_token(secret, payload, ttl_seconds):
    data = dict(payload, exp=int(time.time()) + int(ttl_seconds))
    body = base64.urlsafe_b64encode(json.dumps(data, separators=(",", ":")).encode()).decode().rstrip("=")
    sig = hmac.new(secret.encode(), body.encode(), hashlib.sha256).hexdigest()[:40]
    return f"{body}.{sig}"


def read_token(secret, token):
    """Returns the payload dict, or None if invalid/expired."""
    try:
        body, sig = token.rsplit(".", 1)
    except ValueError:
        return None
    expected = hmac.new(secret.encode(), body.encode(), hashlib.sha256).hexdigest()[:40]
    if not hmac.compare_digest(sig, expected):
        return None
    try:
        data = json.loads(base64.urlsafe_b64decode(body + "=" * (-len(body) % 4)))
    except (ValueError, json.JSONDecodeError):
        return None
    if data.get("exp", 0) < time.time():
        return None
    return data
