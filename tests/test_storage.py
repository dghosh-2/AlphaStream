"""Unit tests for storage helpers."""

from __future__ import annotations

from datetime import datetime, timezone
from unittest.mock import MagicMock

from sqlalchemy.orm import Session

from alphastream.storage import postgres_writer


def test_upsert_daily_price_executes_insert() -> None:
    session = MagicMock(spec=Session)
    row = {
        "ticker": "AAPL",
        "date": "2024-01-02",
        "open": 1,
        "high": 2,
        "low": 0.5,
        "close": 1.5,
        "volume": 10,
        "adjusted_close": 1.4,
        "source": "yfinance",
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
    postgres_writer.upsert_daily_price(session, row)
    assert session.execute.called


def test_upsert_macro_executes_insert() -> None:
    session = MagicMock(spec=Session)
    row = {
        "series_id": "FEDFUNDS",
        "date": "2024-01-01",
        "value": 5.25,
        "unit": None,
        "source": "fred",
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
    postgres_writer.upsert_macro(session, row)
    assert session.execute.called


def test_upsert_filing_executes_insert() -> None:
    session = MagicMock(spec=Session)
    row = {
        "cik": "320193",
        "company_name": "Apple",
        "form_type": "10-K",
        "filed_date": "2023-11-03",
        "period_of_report": "2023-09-30",
        "filing_url": "https://example.com/f",
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
    postgres_writer.upsert_filing(session, row)
    assert session.execute.called
