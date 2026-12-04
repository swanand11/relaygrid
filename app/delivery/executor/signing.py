"""Canonical JSON and HMAC-SHA256 signing helpers."""
from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import os
from typing import Protocol
from urllib.parse import quote
from uuid import UUID

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from app.delivery.executor.exceptions import (
    RequestSerializationError,
    SigningConfigurationError,
)

_CIPHERTEXT_VERSION = b"RGK1"
_NONCE_BYTES = 12


class SecretDecryptor(Protocol):
    """Decrypt one endpoint key using its database identity as authenticated data."""

    def decrypt(self, ciphertext: bytes, *, endpoint_id: UUID, key_id: str) -> bytes: ...


class AesGcmSecretDecryptor:
    """Decrypt versioned AES-256-GCM endpoint-key ciphertexts."""

    def __init__(self, encryption_key: bytes) -> None:
        if len(encryption_key) != 32:
            raise SigningConfigurationError("signing encryption key must be 32 bytes")
        self._aes = AESGCM(encryption_key)

    @classmethod
    def from_environment(
        cls, variable: str = "ENDPOINT_SIGNING_ENCRYPTION_KEY_B64"
    ) -> AesGcmSecretDecryptor:
        encoded = os.getenv(variable)
        if not encoded:
            raise SigningConfigurationError(f"{variable} is required")
        try:
            key = base64.b64decode(encoded, validate=True)
        except (ValueError, binascii.Error) as exc:
            raise SigningConfigurationError(f"{variable} must be valid base64") from exc
        return cls(key)

    def decrypt(self, ciphertext: bytes, *, endpoint_id: UUID, key_id: str) -> bytes:
        if len(ciphertext) < len(_CIPHERTEXT_VERSION) + _NONCE_BYTES + 16:
            raise SigningConfigurationError("encrypted signing key has an invalid length")
        if not ciphertext.startswith(_CIPHERTEXT_VERSION):
            raise SigningConfigurationError("encrypted signing key version is unsupported")
        offset = len(_CIPHERTEXT_VERSION)
        nonce = ciphertext[offset : offset + _NONCE_BYTES]
        encrypted = ciphertext[offset + _NONCE_BYTES :]
        aad = f"relaygrid:endpoint-signing-key:v1:{endpoint_id}:{key_id}".encode()
        try:
            secret = self._aes.decrypt(nonce, encrypted, aad)
        except InvalidTag as exc:
            raise SigningConfigurationError("encrypted signing key authentication failed") from exc
        if not secret:
            raise SigningConfigurationError("signing secret cannot be empty")
        return secret


def serialize_delivery_envelope(envelope: dict) -> bytes:
    """Serialize the stable delivery envelope into deterministic UTF-8 JSON."""
    try:
        return json.dumps(
            envelope,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise RequestSerializationError("delivery envelope is not valid JSON") from exc


def canonical_signing_input(
    *, timestamp: str, method: str, path_and_query: bytes, body: bytes
) -> bytes:
    """Build the exact version-one signing bytes used by the partner contract."""
    try:
        timestamp_bytes = timestamp.encode("ascii")
        method_bytes = method.upper().encode("ascii")
        if not path_and_query.startswith(b"/"):
            raise ValueError("request path must be absolute")
    except (UnicodeEncodeError, ValueError) as exc:
        raise RequestSerializationError("request cannot be canonically signed") from exc
    return timestamp_bytes + b"\n" + method_bytes + b"\n" + path_and_query + b"\n" + body


def sign_request(secret: bytes, signing_input: bytes) -> str:
    """Return lowercase hexadecimal HMAC-SHA256 for exact request bytes."""
    return hmac.new(secret, signing_input, hashlib.sha256).hexdigest()


def signature_header_value(key_id: str, signature: str) -> str:
    """Format a signature header without allowing key IDs to alter its fields."""
    escaped_key_id = quote(key_id, safe="")
    return f"v1;key_id={escaped_key_id};algorithm=hmac-sha256;signature={signature}"


def verify_signature(secret: bytes, signing_input: bytes, signature: str) -> bool:
    """Reference verifier used by partner-compatibility tests."""
    expected = sign_request(secret, signing_input)
    return hmac.compare_digest(expected, signature)
