"""Create a local tenant and print its API key once."""
import argparse
import os
import uuid

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.auth.credentials import generate_api_key, hash_api_key
from app.models.shared import Tenant


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("name")
    args = parser.parse_args()
    url = os.environ.get("DATABASE_URL")
    if not url:
        parser.error("DATABASE_URL must be configured")
    key = generate_api_key()
    with Session(create_engine(url, pool_pre_ping=True)) as session:
        session.add(Tenant(id=uuid.uuid4(), name=args.name, api_key_hash=hash_api_key(key), base_weight=1, is_active=True))
        session.commit()
    print(f"Tenant created: {args.name}\nAPI key (shown once): {key}")


if __name__ == "__main__":
    main()
