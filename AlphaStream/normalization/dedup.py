"""Redis-backed deduplication helpers for normalized records."""

from __future__ import annotations

import hashlib
import json
import logging
from typing import Any

import redis

from alphastream.config import get_settings

logger = logging.getLogger(__name__)


def _client() -> redis.Redis:
    settings = get_settings()
    return redis.Redis.from_url(settings.redis_url, decode_responses=True)


def stable_hash(record: dict[str, Any]) -> str:
    """Compute a stable deduplication hash for a normalized record."""
    payload = json.dumps(record, sort_keys=True, default=str, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def is_duplicate(record_hash: str) -> bool:
    """Return True if this hash was seen recently."""
    key = f"dedup:{record_hash}"
    client = _client()
    exists = client.exists(key)
    return bool(exists)


def mark_processed(record_hash: str, *, ttl_seconds: int = 86400) -> None:
    """Mark a record hash as processed."""
    key = f"dedup:{record_hash}"
    client = _client()
    client.set(key, "1", ex=ttl_seconds)
