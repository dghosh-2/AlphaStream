"""Redis cache helpers used by storage and API layers."""

from __future__ import annotations

import json
import logging
from typing import Any

import redis

from alphastream.config import get_settings

logger = logging.getLogger(__name__)


def _client() -> redis.Redis:
    settings = get_settings()
    return redis.Redis.from_url(settings.redis_url, decode_responses=True)


def cache_latest_price(ticker: str, payload: dict[str, Any], *, ttl_seconds: int = 60) -> None:
    """Cache latest price payload for a ticker."""
    key = f"price:{ticker.upper()}"
    _client().set(key, json.dumps(payload, default=str), ex=ttl_seconds)
    logger.debug("redis cached price key=%s", key)


def cache_api_response(cache_key: str, payload: Any, *, ttl_seconds: int = 30) -> None:
    """Cache arbitrary JSON-serializable API payloads."""
    key = f"api:{cache_key}"
    _client().set(key, json.dumps(payload, default=str), ex=ttl_seconds)
    logger.debug("redis cached api key=%s", key)


def get_cached_json(key: str) -> Any | None:
    """Fetch a cached JSON value if present."""
    raw = _client().get(key)
    if raw is None:
        return None
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return None


def try_acquire_idempotency(dedup_key: str, *, ttl_seconds: int = 86400) -> bool:
    """Atomically acquire an idempotency lock; return True if this is the first time."""
    key = f"stored:{dedup_key}"
    client = _client()
    return bool(client.set(key, "1", nx=True, ex=ttl_seconds))


def mark_message_processed(message_id: str, *, ttl_seconds: int = 86400) -> bool:
    """Deprecated alias for idempotency keyed by message id (rarely sufficient alone)."""
    return try_acquire_idempotency(f"msg:{message_id}", ttl_seconds=ttl_seconds)
