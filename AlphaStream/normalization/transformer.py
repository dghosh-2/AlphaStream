"""pandas-based normalization from raw ingestion payloads to unified records."""

from __future__ import annotations

import logging
from datetime import date
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)


def _parse_date(value: str | None) -> date | None:
    if not value:
        return None
    try:
        return date.fromisoformat(value[:10])
    except ValueError:
        return None


def normalize_yfinance(raw: dict[str, Any], *, ingested_at: str) -> list[dict[str, Any]]:
    """Normalize yfinance OHLCV bars into unified price records."""
    ticker = str(raw["ticker"]).upper()
    rows: list[dict[str, Any]] = []
    for bar in raw.get("bars", []):
        rows.append(
            {
                "ticker": ticker,
                "date": bar.get("date"),
                "open": bar.get("open"),
                "high": bar.get("high"),
                "low": bar.get("low"),
                "close": bar.get("close"),
                "volume": bar.get("volume"),
                "adjusted_close": bar.get("adjusted_close"),
                "source": "yfinance",
                "ingested_at": ingested_at,
            }
        )
    return _coerce_price_dataframe(rows)


def normalize_alphavantage(raw: dict[str, Any], *, ingested_at: str) -> list[dict[str, Any]]:
    """Collapse Alpha Vantage 5-minute bars into daily OHLCV-ish unified records."""
    ticker = str(raw["ticker"]).upper()
    series = raw.get("series") or {}
    if not series:
        return []

    frame = pd.DataFrame(
        [
            {
                "ts": pd.to_datetime(ts),
                "open": float(vals.get("1. open")) if vals.get("1. open") is not None else None,
                "high": float(vals.get("2. high")) if vals.get("2. high") is not None else None,
                "low": float(vals.get("3. low")) if vals.get("3. low") is not None else None,
                "close": float(vals.get("4. close")) if vals.get("4. close") is not None else None,
                "volume": float(vals.get("5. volume")) if vals.get("5. volume") is not None else None,
            }
            for ts, vals in series.items()
        ]
    )
    if frame.empty:
        return []

    frame["day"] = frame["ts"].dt.date.astype(str)
    grouped = frame.sort_values("ts").groupby("day", as_index=False)
    out = grouped.agg(
        open=("open", "first"),
        high=("high", "max"),
        low=("low", "min"),
        close=("close", "last"),
        volume=("volume", "sum"),
    )
    rows: list[dict[str, Any]] = []
    for _, row in out.iterrows():
        rows.append(
            {
                "ticker": ticker,
                "date": row["day"],
                "open": row["open"],
                "high": row["high"],
                "low": row["low"],
                "close": row["close"],
                "volume": int(row["volume"]) if row["volume"] == row["volume"] else None,
                "adjusted_close": row["close"],
                "source": "alphavantage",
                "ingested_at": ingested_at,
            }
        )
    return _coerce_price_dataframe(rows)


def normalize_fred(raw: dict[str, Any], *, ingested_at: str) -> list[dict[str, Any]]:
    """Normalize FRED observations into unified macro records."""
    series_id = str(raw["series_id"])
    unit = raw.get("unit")
    rows: list[dict[str, Any]] = []
    for obs in raw.get("observations", []):
        val = obs.get("value")
        if val in (".", None, ""):
            continue
        try:
            value_f = float(val)
        except (TypeError, ValueError):
            continue
        d = _parse_date(obs.get("date"))
        if d is None:
            continue
        rows.append(
            {
                "series_id": series_id,
                "date": d.isoformat(),
                "value": value_f,
                "unit": unit,
                "source": "fred",
                "ingested_at": ingested_at,
            }
        )
    return rows


def normalize_edgar(raw: dict[str, Any], *, ingested_at: str) -> list[dict[str, Any]]:
    """Normalize EDGAR filing metadata into unified filing records."""
    rows: list[dict[str, Any]] = []
    for f in raw.get("filings", []):
        rows.append(
            {
                "cik": str(f.get("cik")),
                "company_name": raw.get("company_name") or f.get("company_name"),
                "form_type": str(f.get("form_type")),
                "filed_date": f.get("filed_date"),
                "period_of_report": f.get("period_of_report"),
                "filing_url": str(f.get("filing_url")),
                "ingested_at": ingested_at,
            }
        )
    return rows


def normalize_security_from_ticker(raw: dict[str, Any]) -> dict[str, Any] | None:
    """Create a minimal security upsert row from a yfinance payload."""
    if "ticker" not in raw:
        return None
    return {"ticker": str(raw["ticker"]).upper(), "name": None, "exchange": None, "sector": None}


def _coerce_price_dataframe(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Coerce price rows using pandas and drop invalid duplicates."""
    if not rows:
        return []
    df = pd.DataFrame(rows)
    for col in ("open", "high", "low", "close", "adjusted_close"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    if "volume" in df.columns:
        df["volume"] = pd.to_numeric(df["volume"], errors="coerce").round().astype("Int64")
    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.date.astype(str)
    df = df.dropna(subset=["ticker", "date", "close"])
    df = df.drop_duplicates(subset=["ticker", "date", "source"], keep="last")
    return df.to_dict(orient="records")


def normalize_for_source(
    source: str, payload: dict[str, Any], *, ingested_at: str
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Route raw payload to source-specific normalizers.

    Returns:
        prices, macros, filings, securities
    """
    prices: list[dict[str, Any]] = []
    macros: list[dict[str, Any]] = []
    filings: list[dict[str, Any]] = []
    securities: list[dict[str, Any]] = []

    if source == "yfinance":
        prices.extend(normalize_yfinance(payload, ingested_at=ingested_at))
        sec = normalize_security_from_ticker(payload)
        if sec is not None:
            securities.append(sec)
    elif source == "alphavantage":
        prices.extend(normalize_alphavantage(payload, ingested_at=ingested_at))
        sec = normalize_security_from_ticker(payload)
        if sec is not None:
            securities.append(sec)
    elif source == "fred":
        macros.extend(normalize_fred(payload, ingested_at=ingested_at))
    elif source == "edgar":
        filings.extend(normalize_edgar(payload, ingested_at=ingested_at))
    else:
        logger.warning("unknown normalization source=%s", source)

    return prices, macros, filings, securities
