"""Per-test PostgreSQL schema isolation for eligibility integration tests."""
from __future__ import annotations

import os
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from app.models import Base


@pytest.fixture
def pg_session():
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        pytest.skip("DATABASE_URL is required for PostgreSQL integration tests")
    engine = create_engine(database_url, pool_pre_ping=True)
    schema = f"eligibility_test_{uuid4().hex}"
    quoted_schema = f'"{schema}"'
    try:
        with engine.connect() as connection:
            connection.execute(text(f"CREATE SCHEMA {quoted_schema}"))
            connection.commit()
            connection.execute(text(f"SET search_path TO {quoted_schema}"))
            Base.metadata.create_all(connection)
            session = Session(bind=connection, expire_on_commit=False)
            try:
                yield session
            finally:
                session.close()
            connection.execute(text(f"DROP SCHEMA {quoted_schema} CASCADE"))
            connection.commit()
    finally:
        engine.dispose()
