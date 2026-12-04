"""Provision isolated Phase 4A tenants/endpoints; teardown removes only generated IDs."""
from __future__ import annotations

import argparse, base64, binascii, json, os, secrets, uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from app.auth.credentials import generate_api_key, hash_api_key
from app.models import DeliveryAttempt, Endpoint, EndpointSigningKey, Event, Delivery, Outbox, Subscription, Tenant, EventStream, TenantSchedulingState


def encrypt(key: bytes, endpoint_id: uuid.UUID, key_id: str, secret: bytes) -> bytes:
    nonce = secrets.token_bytes(12); aad = f"relaygrid:endpoint-signing-key:v1:{endpoint_id}:{key_id}".encode()
    return b"RGK1" + nonce + AESGCM(key).encrypt(nonce, secret, aad)


def provision(url: str, output: str, partner_base: str = "https://mock-partner:9000"):
    encoded_key = os.getenv("ENDPOINT_SIGNING_ENCRYPTION_KEY_B64")
    if not encoded_key:
        raise SystemExit(
            "ENDPOINT_SIGNING_ENCRYPTION_KEY_B64 is required; set it in .env "
            "before running the Compose provisioning command"
        )
    try:
        encryption = base64.b64decode(encoded_key, validate=True)
    except (ValueError, binascii.Error) as exc:
        raise SystemExit("ENDPOINT_SIGNING_ENCRYPTION_KEY_B64 must be valid base64") from exc
    if len(encryption) != 32:
        raise SystemExit("ENDPOINT_SIGNING_ENCRYPTION_KEY_B64 must decode to 32 bytes")
    engine = create_engine(url, pool_pre_ping=True); data = {"created_at": datetime.now(UTC).isoformat(), "tenants": {}}
    with Session(engine) as session:
        for label, weight in (("A", 1), ("B", 1)):
            tenant_id = uuid.uuid4(); api_key = generate_api_key(); endpoint_id = uuid.uuid4(); key_id = f"phase4a-{label}"
            secret = secrets.token_bytes(32)
            session.add(Tenant(id=tenant_id, name=f"phase4a-{label}-{uuid.uuid4()}", api_key_hash=hash_api_key(api_key), base_weight=weight))
            # The shared models intentionally do not define ORM relationships;
            # flush the parent row before dependent endpoint/subscription rows.
            session.flush()
            session.add(Endpoint(id=endpoint_id, tenant_id=tenant_id, name=f"phase4a-{label}-healthy", url=f"{partner_base}/partner/{label}/deliver", rate_limit_per_second=1000, rate_limit_burst=1000))
            session.add(Subscription(id=uuid.uuid4(), tenant_id=tenant_id, endpoint_id=endpoint_id, event_type="ORDER_PAID", is_active=True))
            session.add(EndpointSigningKey(id=uuid.uuid4(), endpoint_id=endpoint_id, key_id=key_id, encrypted_secret=encrypt(encryption, endpoint_id, key_id, secret), is_active=True, valid_from=datetime.now(UTC)-timedelta(minutes=1)))
            data["tenants"][label] = {"tenant_id": str(tenant_id), "endpoint_id": str(endpoint_id), "api_key": api_key, "key_id": key_id, "secret_b64": base64.b64encode(secret).decode()}
        session.commit()
    Path(output).write_text(json.dumps(data, indent=2), encoding="utf-8"); os.chmod(output, 0o600)
    print(json.dumps({"output": output, "tenant_ids": {k: v["tenant_id"] for k, v in data["tenants"].items()}}))


def teardown(url: str, input_path: str):
    data = json.loads(Path(input_path).read_text()); tenant_ids = [uuid.UUID(v["tenant_id"]) for v in data["tenants"].values()]
    engine = create_engine(url, pool_pre_ping=True)
    with Session(engine) as session:
        endpoint_ids = list(session.scalars(select(Endpoint.id).where(Endpoint.tenant_id.in_(tenant_ids))).all())
        event_ids = list(session.scalars(select(Event.id).where(Event.tenant_id.in_(tenant_ids))).all())
        session.query(Outbox).filter(Outbox.tenant_id.in_(tenant_ids)).delete(synchronize_session=False)
        if event_ids:
            session.query(DeliveryAttempt).filter(DeliveryAttempt.delivery_id.in_(select(Delivery.id).where(Delivery.event_id.in_(event_ids)))).delete(synchronize_session=False)
            session.query(Delivery).filter(Delivery.event_id.in_(event_ids)).delete(synchronize_session=False)
        session.query(Event).filter(Event.id.in_(event_ids)).delete(synchronize_session=False)
        session.query(EventStream).filter(EventStream.tenant_id.in_(tenant_ids)).delete(synchronize_session=False)
        session.query(Subscription).filter(Subscription.tenant_id.in_(tenant_ids)).delete(synchronize_session=False)
        session.query(EndpointSigningKey).filter(EndpointSigningKey.endpoint_id.in_(endpoint_ids)).delete(synchronize_session=False)
        session.query(Endpoint).filter(Endpoint.id.in_(endpoint_ids)).delete(synchronize_session=False)
        session.query(TenantSchedulingState).filter(TenantSchedulingState.tenant_id.in_(tenant_ids)).delete(synchronize_session=False)
        session.query(Tenant).filter(Tenant.id.in_(tenant_ids)).delete(synchronize_session=False); session.commit()
    print(json.dumps({"removed_tenants": [str(x) for x in tenant_ids]}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(); parser.add_argument("action", choices=("provision", "teardown")); parser.add_argument("--database-url", default=os.getenv("DATABASE_URL", "")); parser.add_argument("--output", default="phase4a-tenants.json")
    args = parser.parse_args(); provision(args.database_url, args.output) if args.action == "provision" else teardown(args.database_url, args.output)
