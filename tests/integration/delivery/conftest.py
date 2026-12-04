"""Per-test PostgreSQL schema isolation with independent worker sessions."""
from __future__ import annotations

import os
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from app.models import Base


@pytest.fixture
def pg_session_factory():
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        pytest.skip("DATABASE_URL is required for PostgreSQL integration tests")
    engine = create_engine(database_url, pool_pre_ping=True, pool_size=8, max_overflow=4)
    schema = f"delivery_test_{uuid4().hex}"
    quoted_schema = f'"{schema}"'
    with engine.begin() as connection:
        connection.execute(text(f"CREATE SCHEMA {quoted_schema}"))
    with engine.connect() as connection:
        connection.execute(text(f"SET search_path TO {quoted_schema}"))
        connection.commit()
        Base.metadata.create_all(connection)
        connection.commit()

    def session_factory() -> Session:
        session = Session(engine, expire_on_commit=False)
        session.execute(text(f"SET search_path TO {quoted_schema}"))
        session.commit()
        return session

    session_factory.schema = schema  # type: ignore[attr-defined]

    try:
        yield session_factory
    finally:
        with engine.begin() as connection:
            connection.execute(text(f"DROP SCHEMA {quoted_schema} CASCADE"))
        engine.dispose()


@pytest.fixture
def pg_session(pg_session_factory):
    with pg_session_factory() as session:
        yield session
