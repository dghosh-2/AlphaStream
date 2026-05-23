"""Unit tests for normalization transforms."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from alphastream.normalization import dedup
from alphastream.normalization.transformer import (
    normalize_alphavantage,
    normalize_edgar,
    normalize_fred,
    normalize_for_source,
    normalize_yfinance,
)


def test_normalize_yfinance_basic() -> None:
    raw = {
        "ticker": "aapl",
        "bars": [
            {
                "date": "2024-01-02",
                "open": 1.0,
                "high": 2.0,
                "low": 0.5,
                "close": 1.5,
                "volume": 100,
                "adjusted_close": 1.4,
            }
        ],
    }
    ingested = datetime.now(timezone.utc).isoformat()
    out = normalize_yfinance(raw, ingested_at=ingested)
    assert len(out) == 1
    assert out[0]["ticker"] == "AAPL"
    assert out[0]["source"] == "yfinance"


def test_normalize_fred_filters_dots() -> None:
    raw = {
        "series_id": "UNRATE",
        "unit": "percent",
        "observations": [{"date": "2024-01-01", "value": "."}, {"date": "2024-02-01", "value": "3.7"}],
    }
    out = normalize_fred(raw, ingested_at="2024-01-01T00:00:00Z")
    assert len(out) == 1
    assert out[0]["value"] == 3.7


def test_normalize_edgar() -> None:
    raw = {
        "cik": "320193",
        "company_name": "Apple Inc.",
        "filings": [
            {
                "cik": "320193",
                "company_name": "Apple Inc.",
                "form_type": "10-K",
                "filed_date": "2023-11-03",
                "period_of_report": "2023-09-30",
                "filing_url": "https://example/filing1",
            }
        ],
    }
    out = normalize_edgar(raw, ingested_at="2024-01-01T00:00:00Z")
    assert len(out) == 1
    assert out[0]["form_type"] == "10-K"


def test_normalize_alphavantage_collapses() -> None:
    raw = {
        "ticker": "IBM",
        "series": {
            "2024-01-02 15:55:00": {
                "1. open": "10",
                "2. high": "11",
                "3. low": "9",
                "4. close": "10.5",
                "5. volume": "100",
            },
            "2024-01-02 16:00:00": {
                "1. open": "10.5",
                "2. high": "12",
                "3. low": "10",
                "4. close": "11",
                "5. volume": "200",
            },
        },
    }
    out = normalize_alphavantage(raw, ingested_at="2024-01-01T00:00:00Z")
    assert len(out) == 1
    assert out[0]["high"] == 12.0
    assert out[0]["close"] == 11.0


def test_normalize_for_source_routing() -> None:
    prices, macros, filings, securities = normalize_for_source(
        "yfinance",
        {"ticker": "MSFT", "bars": []},
        ingested_at="2024-01-01T00:00:00Z",
    )
    assert prices == []
    assert len(securities) == 1
    assert securities[0]["ticker"] == "MSFT"


def test_dedup(fake_redis) -> None:
    h = dedup.stable_hash({"a": 1})
    assert dedup.is_duplicate(h) is False
    dedup.mark_processed(h)
    assert dedup.is_duplicate(h) is True
