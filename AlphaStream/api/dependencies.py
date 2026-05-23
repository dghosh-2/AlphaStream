"""FastAPI dependencies."""

from __future__ import annotations

from collections.abc import Generator

import redis
from sqlalchemy.orm import Session

from alphastream.config import get_settings
from alphastream.storage.database import get_session_factory


def get_db() -> Generator[Session, None, None]:
    """Yield a database session for request scope."""
    factory = get_session_factory()
    session = factory()
    try:
        yield session
    finally:
        session.close()


def get_redis() -> redis.Redis:
    """Return a Redis client (decode JSON at call sites)."""
    settings = get_settings()
    return redis.Redis.from_url(settings.redis_url, decode_responses=True)
