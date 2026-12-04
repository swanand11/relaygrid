import os
from functools import lru_cache
from time import perf_counter

from prometheus_client import Counter, Gauge, Histogram
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import database_url


db_pool_checkouts = Counter("relaygrid_db_pool_checkouts_total", "Database pool checkouts")
db_pool_checkin = Counter("relaygrid_db_pool_checkins_total", "Database pool check-ins")
db_pool_failures = Counter("relaygrid_db_pool_acquisition_failures_total", "Database pool acquisition failures")
db_pool_in_use = Gauge("relaygrid_db_pool_connections_in_use", "Checked out database connections")
db_pool_wait = Histogram("relaygrid_db_pool_checkout_wait_seconds", "Connection checkout wait time")
db_transaction_duration = Histogram("relaygrid_db_transaction_duration_seconds", "Ingestion transaction duration")


def _pool_settings() -> dict[str, object]:
    return {
        "pool_size": int(os.getenv("DB_POOL_SIZE", "16")),
        "max_overflow": int(os.getenv("DB_MAX_OVERFLOW", "8")),
        "pool_timeout": float(os.getenv("DB_POOL_TIMEOUT_SECONDS", "20")),
        "pool_recycle": int(os.getenv("DB_POOL_RECYCLE_SECONDS", "1800")),
        "pool_pre_ping": os.getenv("DB_POOL_PRE_PING", "true").lower() == "true",
    }


@lru_cache(maxsize=1)
def get_engine():
    settings = _pool_settings()
    engine = create_engine(database_url(), **settings)

    @event.listens_for(engine, "checkout")
    def _checkout(dbapi_connection, connection_record, connection_proxy):
        db_pool_checkouts.inc(); db_pool_in_use.inc(); connection_record.info["checkout_at"] = perf_counter()

    @event.listens_for(engine, "checkin")
    def _checkin(dbapi_connection, connection_record):
        db_pool_checkin.inc(); db_pool_in_use.dec()

    return engine


@lru_cache(maxsize=1)
def get_session_factory():
    return sessionmaker(get_engine(), class_=Session, expire_on_commit=False)


def get_db():
    started = perf_counter()
    try:
        with get_session_factory()() as session:
            session.connection()
            db_pool_wait.observe(perf_counter() - started)
            yield session
    except Exception:
        db_pool_failures.inc()
        raise


def dispose_engine() -> None:
    if get_engine.cache_info().currsize:
        get_engine().dispose()


def record_transaction_duration(seconds: float) -> None:
    db_transaction_duration.observe(seconds)
