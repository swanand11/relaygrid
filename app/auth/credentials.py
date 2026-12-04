import hashlib
import secrets
import re

_KEY_RE = re.compile(r"^rg_live_[A-Za-z0-9_-]{43}$")


def generate_api_key() -> str:
    """Generate a 256-bit key; callers must show it once and discard it."""
    return "rg_live_" + secrets.token_urlsafe(32)


def valid_api_key_format(key: str) -> bool:
    return bool(_KEY_RE.fullmatch(key))


def hash_api_key(key: str) -> str:
    """Deterministic SHA-256 digest for indexed lookup of high-entropy keys."""
    return hashlib.sha256(key.encode("ascii")).hexdigest()
