"""X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>"""

import hashlib
import hmac
import time
import re

from app.errors import AppError


def _mac(secret: str, timestamp: str, body: bytes) -> str:
    return hmac.new(secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()


def sign(secret: str, body: bytes, timestamp: int | None = None) -> str:
    t = str(int(time.time()) if timestamp is None else timestamp)
    return f"t={t},v1={_mac(secret, t, body)}"


def verify(header: str | None, body: bytes, secret: str, tolerance_seconds: int) -> str:
    """Return the canonical signature (used to detect replays) or raise 401."""
    if not header:
        raise AppError(401, "SIGNATURE_MISSING", "X-Signature header is required")
    if len(header) > 1024:
        raise AppError(401, "SIGNATURE_MALFORMED", "Signature header is too long")
    pairs = [part.strip().split("=", 1) for part in header.split(",") if "=" in part]
    timestamp = next((v for k, v in pairs if k == "t"), None)
    candidates = [v.lower() for k, v in pairs if k == "v1"]
    if (not timestamp or not re.fullmatch(r"[0-9]{1,12}", timestamp)
            or not candidates or not all(re.fullmatch(r"[0-9a-f]{64}", c) for c in candidates)):
        raise AppError(401, "SIGNATURE_MALFORMED", "Expected X-Signature: t=<unix>,v1=<hex>")
    if abs(time.time() - int(timestamp)) > tolerance_seconds:
        raise AppError(401, "SIGNATURE_EXPIRED", "Signature timestamp is outside the allowed window")
    expected = _mac(secret, timestamp, body)
    # constant-time comparison to avoid timing attacks
    if not any(hmac.compare_digest(expected.encode(), c.encode()) for c in candidates):
        raise AppError(401, "INVALID_SIGNATURE", "Signature does not match")
    return f"{timestamp}:{expected}"
