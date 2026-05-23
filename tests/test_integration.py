"""Integration-style tests with fakes."""

from __future__ import annotations

import pytest

from alphastream.normalization.transformer import normalize_for_source


def test_mini_pipeline_normalize() -> None:
    """Ensure a raw yfinance-like message produces normalized price records."""
    raw = {
        "message_id": "m1",
        "source": "yfinance",
        "ingested_at": "2024-01-01T00:00:00Z",
        "payload": {
            "ticker": "AAPL",
            "bars": [
                {
                    "date": "2024-01-02",
                    "open": 1,
                    "high": 2,
                    "low": 0.5,
                    "close": 1.5,
                    "volume": 10,
                    "adjusted_close": 1.4,
                }
            ],
        },
    }

    prices, *_rest = normalize_for_source(
        "yfinance", raw["payload"], ingested_at=raw["ingested_at"]
    )
    assert len(prices) == 1
    assert prices[0]["ticker"] == "AAPL"


def test_duplicate_records_deduplicated(fake_redis) -> None:
    from alphastream.normalization import dedup

    rec = {"ticker": "AAPL", "date": "2024-01-02", "close": 1.0, "source": "yfinance"}
    h = dedup.stable_hash({"record_type": "price", "record": rec})
    assert dedup.is_duplicate(h) is False
    dedup.mark_processed(h)
    assert dedup.is_duplicate(h) is True
