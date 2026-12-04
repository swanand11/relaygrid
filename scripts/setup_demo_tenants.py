"""Provision 30 isolated local demo tenants and save credentials once."""
import json
import os
import sys
import uuid
from pathlib import Path

from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from app.auth.credentials import generate_api_key, hash_api_key
from app.models.shared import Tenant

SECRETS_PATH = ROOT / ".secrets" / "demo_tenants.json"
NAMES = [f"demo-shop-{number:02d}" for number in range(1, 31)]


def provision(database_url: str, secrets_path: Path = SECRETS_PATH) -> None:
    if secrets_path.exists():
        raise FileExistsError(f"Credentials file already exists: {secrets_path}; refusing to overwrite")

    engine = create_engine(database_url, pool_pre_ping=True)
    credentials = []
    try:
        with Session(engine) as session, session.begin():
            existing = session.scalars(select(Tenant).where(Tenant.name.in_(NAMES))).all()
            if existing:
                names = ", ".join(sorted(row.name for row in existing))
                raise RuntimeError(
                    f"Demo tenant records already exist ({names}) but no credentials file is available. "
                    "Restore the original local credentials file or remove these demo tenants explicitly; "
                    "the setup will not rotate their keys."
                )
            for name in NAMES:
                key = generate_api_key()
                tenant_id = uuid.uuid4()
                session.add(Tenant(id=tenant_id, name=name, api_key_hash=hash_api_key(key),
                                   base_weight=1, is_active=True))
                credentials.append({"tenant_name": name, "api_key": key, "tenant_id": str(tenant_id)})

        secrets_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd = os.open(secrets_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as output:
            json.dump({"tenants": credentials}, output, indent=2)
            output.write("\n")
        os.chmod(secrets_path, 0o600)
    except Exception:
        # Database provisioning is committed before local file persistence. Make
        # that dangerous split explicit rather than implying keys were saved.
        if credentials and not secrets_path.exists():
            raise RuntimeError(
                "Tenant provisioning may have committed, but credentials were not saved. "
                "Do not rerun blindly; remove these tenants or restore the credentials backup."
            ) from None
        raise
    finally:
        engine.dispose()


def main() -> None:
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise SystemExit("DATABASE_URL must be configured")
    try:
        provision(url)
    except Exception as exc:
        raise SystemExit(str(exc)) from None
    print("Provisioned 30 demo tenants. Credentials saved to .secrets/demo_tenants.json")


if __name__ == "__main__":
    main()
