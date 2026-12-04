from functools import lru_cache

from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from app.core.config import database_url


def get_db():
    engine = create_engine(database_url(), pool_pre_ping=True)
    factory = sessionmaker(engine, class_=Session, expire_on_commit=False)
    with factory() as session:
        yield session


@lru_cache(maxsize=1)
def get_engine():
    return create_engine(database_url(), pool_pre_ping=True)


def get_session_factory():
    return sessionmaker(get_engine(), class_=Session, expire_on_commit=False)
