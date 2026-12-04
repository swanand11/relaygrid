"""Independent partner-side HMAC verifier."""
from __future__ import annotations

import hashlib, hmac
from datetime import UTC, datetime
from urllib.parse import unquote


def verify_received_signatures(*, method: str, path_and_query: bytes, timestamp: str, body: bytes,
                               signature_headers: list[str], keys: dict[str, tuple[bytes, datetime | None]],
                               max_skew_seconds: int = 300) -> tuple[bool, list[str]]:
    try:
        stamp = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        if abs((datetime.now(UTC) - stamp).total_seconds()) > max_skew_seconds: return False, []
    except (ValueError, TypeError): return False, []
    signing_input = timestamp.encode() + b"\n" + method.upper().encode() + b"\n" + path_and_query + b"\n" + body
    accepted = []
    for header in signature_headers:
        fields = dict(part.split("=", 1) for part in header.strip().split(";") if "=" in part)
        key_id = unquote(fields.get("key_id", "")); supplied = fields.get("signature", "")
        item = keys.get(key_id)
        if not item or (item[1] is not None and item[1] <= stamp): continue
        expected = hmac.new(item[0], signing_input, hashlib.sha256).hexdigest()
        if hmac.compare_digest(expected, supplied): accepted.append(key_id)
    return bool(accepted), accepted
