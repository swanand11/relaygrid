from __future__ import annotations

import asyncio
import hashlib
import hmac
import ssl
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

import httpcore
import httpx
import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.x509.oid import NameOID

from app.delivery.executor import (
    AesGcmSecretDecryptor,
    EndpointPolicyError,
    EndpointUrlPolicy,
    PinnedAddressRegistry,
    RequestSerializationError,
    SigningConfigurationError,
    canonical_signing_input,
    serialize_delivery_envelope,
    sign_request,
    verify_signature,
)


def test_hmac_is_independently_verifiable_and_sensitive_to_all_inputs():
    secret = b"test partner secret"
    signing_input = canonical_signing_input(
        timestamp="2026-12-04T09:30:00.000000Z",
        method="post",
        path_and_query=b"/webhooks/events?version=1",
        body=b'{"amount":1500}',
    )
    signature = sign_request(secret, signing_input)
    independent = hmac.new(secret, signing_input, hashlib.sha256).hexdigest()

    assert signature == independent
    assert verify_signature(secret, signing_input, signature)
    altered = ("0" if signature[0] != "0" else "1") + signature[1:]
    assert not verify_signature(secret, signing_input, altered)
    assert signing_input != canonical_signing_input(
        timestamp="2026-12-04T09:30:01.000000Z",
        method="post",
        path_and_query=b"/webhooks/events?version=1",
        body=b'{"amount":1500}',
    )
    assert signing_input != canonical_signing_input(
        timestamp="2026-12-04T09:30:00.000000Z",
        method="PUT",
        path_and_query=b"/webhooks/events?version=1",
        body=b'{"amount":1500}',
    )
    assert signing_input != canonical_signing_input(
        timestamp="2026-12-04T09:30:00.000000Z",
        method="post",
        path_and_query=b"/webhooks/events?version=2",
        body=b'{"amount":1500}',
    )
    assert signing_input != canonical_signing_input(
        timestamp="2026-12-04T09:30:00.000000Z",
        method="post",
        path_and_query=b"/webhooks/events?version=1",
        body=b'{"amount":1501}',
    )


def test_json_serialization_is_deterministic_and_preserves_unicode():
    value = {"payload": {"nested": ["café", {"amount": 4}]}, "id": "evt"}
    body = serialize_delivery_envelope(value)
    assert body == '{"id":"evt","payload":{"nested":["café",{"amount":4}]}}'.encode()
    assert serialize_delivery_envelope(value) == body


def test_non_finite_json_values_are_rejected():
    with pytest.raises(RequestSerializationError):
        serialize_delivery_envelope({"payload": float("nan")})


def test_aes_gcm_decryptor_binds_ciphertext_to_endpoint_and_key_id():
    encryption_key = bytes(range(32))
    endpoint_id = UUID("6e0b80c4-e373-4a1f-8e56-d87aee4375c4")
    key_id = "partner-active"
    secret = b"non-production signing secret"
    nonce = bytes(range(12))
    aad = f"relaygrid:endpoint-signing-key:v1:{endpoint_id}:{key_id}".encode()
    encrypted = b"RGK1" + nonce + AESGCM(encryption_key).encrypt(nonce, secret, aad)
    decryptor = AesGcmSecretDecryptor(encryption_key)

    assert decryptor.decrypt(encrypted, endpoint_id=endpoint_id, key_id=key_id) == secret
    with pytest.raises(SigningConfigurationError):
        decryptor.decrypt(encrypted, endpoint_id=endpoint_id, key_id="different-key")
    with pytest.raises(SigningConfigurationError):
        AesGcmSecretDecryptor(b"short")


def test_endpoint_policy_pins_public_addresses_and_rejects_unsafe_targets():
    registry = PinnedAddressRegistry()

    async def public_resolver(host: str, port: int):
        assert (host, port) == ("partner.example", 443)
        return ["93.184.216.34"]

    policy = EndpointUrlPolicy(registry, resolver=public_resolver)
    result = asyncio.run(policy.validate_and_pin("https://partner.example/events"))
    assert result.addresses == ("93.184.216.34",)
    assert registry.get("partner.example", 443) == ("93.184.216.34",)

    async def private_resolver(host: str, port: int):
        return ["10.10.0.5"]

    private_policy = EndpointUrlPolicy(PinnedAddressRegistry(), resolver=private_resolver)
    with pytest.raises(EndpointPolicyError):
        asyncio.run(private_policy.validate_and_pin("https://partner.example/events"))
    with pytest.raises(EndpointPolicyError):
        asyncio.run(policy.validate_and_pin("http://partner.example/events"))
    with pytest.raises(EndpointPolicyError):
        asyncio.run(policy.validate_and_pin("file:///etc/passwd"))
    with pytest.raises(EndpointPolicyError):
        asyncio.run(policy.validate_and_pin("https://user:password@partner.example/events"))
    with pytest.raises(EndpointPolicyError):
        asyncio.run(policy.validate_and_pin("https://127.0.0.1/events"))

    async def mixed_resolver(host: str, port: int):
        return ["93.184.216.34", "169.254.169.254"]

    mixed_policy = EndpointUrlPolicy(PinnedAddressRegistry(), resolver=mixed_resolver)
    with pytest.raises(EndpointPolicyError):
        asyncio.run(mixed_policy.validate_and_pin("https://partner.example/events"))


def test_pinned_backend_refuses_unvalidated_hosts():
    from app.delivery.executor.transport import _PinnedNetworkBackend

    backend = _PinnedNetworkBackend(PinnedAddressRegistry())
    with pytest.raises(httpcore.ConnectError):
        asyncio.run(backend.connect_tcp("partner.example", 443, timeout=0.1))


@pytest.mark.parametrize(
    ("exception", "expected"),
    [
        (httpx.ConnectTimeout("timeout"), "connect_timeout"),
        (httpcore.ReadTimeout("timeout"), "read_timeout"),
        (httpx.WriteTimeout("timeout"), "write_timeout"),
        (httpcore.PoolTimeout("timeout"), "pool_timeout"),
        (httpx.ConnectError("connection failed"), "connection_failure"),
        (httpcore.NetworkError("network failed"), "network_failure"),
    ],
)
def test_transport_exception_classification(exception, expected):
    from app.delivery.executor.executor import HttpDeliveryExecutor

    assert HttpDeliveryExecutor._classify_exception(exception).value == expected


def test_pinned_https_transport_keeps_certificate_verification_enabled(tmp_path: Path):
    from cryptography import x509

    from app.delivery.executor.executor import HttpDeliveryExecutor
    from app.delivery.executor.transport import PinnedHttpsTransport

    private_key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "partner.example")])
    now = datetime.now(UTC).replace(tzinfo=None)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(
            x509.SubjectAlternativeName([x509.DNSName("partner.example")]),
            critical=False,
        )
        .sign(private_key, hashes.SHA256())
    )
    certificate_path = tmp_path / "partner.crt"
    key_path = tmp_path / "partner.key"
    certificate_path.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(
        private_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )

    server_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_context.load_cert_chain(certificate_path, key_path)

    async def verify_transport():
        async def handle(reader, writer):
            try:
                await reader.read(4096)
            finally:
                writer.close()

        server = await asyncio.start_server(
            handle, "127.0.0.1", 0, ssl=server_context
        )
        port = server.sockets[0].getsockname()[1]
        registry = PinnedAddressRegistry()
        registry.set("partner.example", port, ["127.0.0.1"])
        client = httpx.AsyncClient(
            transport=PinnedHttpsTransport(registry),
            trust_env=False,
            follow_redirects=False,
        )
        try:
            with pytest.raises(Exception) as raised:
                await client.get(f"https://partner.example:{port}/hook")
            assert (
                HttpDeliveryExecutor._classify_exception(raised.value).value
                == "tls_failure"
            )
        finally:
            await client.aclose()
            server.close()
            await server.wait_closed()

    asyncio.run(verify_transport())
