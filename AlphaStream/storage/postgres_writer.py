"""PostgreSQL upsert helpers for normalized records."""

from __future__ import annotations

import logging
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from alphastream.storage.models import DailyPrice, Filing, MacroIndicator, Security

logger = logging.getLogger(__name__)


def upsert_security(session: Session, row: dict[str, Any]) -> None:
    """Upsert a security row keyed by ticker."""
    stmt = insert(Security).values(
        ticker=row["ticker"],
        name=row.get("name"),
        exchange=row.get("exchange"),
        sector=row.get("sector"),
        cik=row.get("cik"),
    )
    stmt = stmt.on_conflict_do_update(
        index_elements=[Security.ticker],
        set_={
            "name": stmt.excluded.name,
            "exchange": stmt.excluded.exchange,
            "sector": stmt.excluded.sector,
            "cik": stmt.excluded.cik,
            "updated_at": text("now()"),
        },
    )
    session.execute(stmt)


def upsert_daily_price(session: Session, row: dict[str, Any]) -> None:
    """Upsert a daily price row."""
    values = {
        "ticker": row["ticker"],
        "date": date.fromisoformat(str(row["date"])[:10]),
        "open": _dec(row.get("open")),
        "high": _dec(row.get("high")),
        "low": _dec(row.get("low")),
        "close": _dec(row.get("close")),
        "volume": row.get("volume"),
        "adjusted_close": _dec(row.get("adjusted_close")),
        "source": row["source"],
        "ingested_at": _dt(row.get("ingested_at")) or datetime.now(timezone.utc),
    }
    stmt = insert(DailyPrice).values(**values)
    stmt = stmt.on_conflict_do_update(
        constraint="uq_daily_prices_ticker_date_source",
        set_={
            "open": stmt.excluded.open,
            "high": stmt.excluded.high,
            "low": stmt.excluded.low,
            "close": stmt.excluded.close,
            "volume": stmt.excluded.volume,
            "adjusted_close": stmt.excluded.adjusted_close,
            "ingested_at": stmt.excluded.ingested_at,
        },
    )
    session.execute(stmt)


def upsert_macro(session: Session, row: dict[str, Any]) -> None:
    """Upsert a macro indicator observation."""
    values = {
        "series_id": row["series_id"],
        "date": date.fromisoformat(str(row["date"])[:10]),
        "value": _dec(row.get("value")),
        "unit": row.get("unit"),
        "source": row["source"],
        "ingested_at": _dt(row.get("ingested_at")) or datetime.now(timezone.utc),
    }
    stmt = insert(MacroIndicator).values(**values)
    stmt = stmt.on_conflict_do_update(
        constraint="uq_macro_series_date_source",
        set_={
            "value": stmt.excluded.value,
            "unit": stmt.excluded.unit,
            "ingested_at": stmt.excluded.ingested_at,
        },
    )
    session.execute(stmt)


def upsert_filing(session: Session, row: dict[str, Any]) -> None:
    """Upsert a filing row keyed by filing_url."""
    values = {
        "cik": row["cik"],
        "company_name": row.get("company_name"),
        "form_type": row["form_type"],
        "filed_date": _date_or_none(row.get("filed_date")),
        "period_of_report": _date_or_none(row.get("period_of_report")),
        "filing_url": row["filing_url"],
        "ingested_at": _dt(row.get("ingested_at")) or datetime.now(timezone.utc),
    }
    stmt = insert(Filing).values(**values)
    stmt = stmt.on_conflict_do_update(
        constraint="uq_filings_url",
        set_={
            "cik": stmt.excluded.cik,
            "company_name": stmt.excluded.company_name,
            "form_type": stmt.excluded.form_type,
            "filed_date": stmt.excluded.filed_date,
            "period_of_report": stmt.excluded.period_of_report,
            "ingested_at": stmt.excluded.ingested_at,
        },
    )
    session.execute(stmt)


def _dec(value: Any) -> Decimal | None:
    if value is None:
        return None
    return Decimal(str(value))


def _dt(value: Any) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None


def _date_or_none(value: Any) -> date | None:
    if not value:
        return None
    try:
        return date.fromisoformat(str(value)[:10])
    except ValueError:
        return None
