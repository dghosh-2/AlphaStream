"""Pytest configuration and shared fixtures."""

from __future__ import annotations

import pytest
import redis


@pytest.fixture()
def fake_redis(monkeypatch: pytest.MonkeyPatch) -> redis.Redis:
    """Provide a FakeRedis instance patched into Redis.from_url."""
    import fakeredis

    r = fakeredis.FakeRedis(decode_responses=True)

    def _from_url(*_args, **_kwargs):
        return r

    monkeypatch.setattr(redis.Redis, "from_url", staticmethod(_from_url))
    return r
