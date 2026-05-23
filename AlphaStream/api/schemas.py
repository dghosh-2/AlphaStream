"""Pydantic schemas for API requests and responses."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Any

from pydantic import BaseModel, Field


class SecurityOut(BaseModel):
    """Security metadata response."""

    ticker: str
    name: str | None = None
    exchange: str | None = None
    sector: str | None = None
    cik: str | None = None


class DailyPriceOut(BaseModel):
    """Daily OHLCV response."""

    ticker: str
    date: date
    open: Decimal | None = None
    high: Decimal | None = None
    low: Decimal | None = None
    close: Decimal | None = None
    volume: int | None = None
    adjusted_close: Decimal | None = None
    source: str
    ingested_at: datetime | None = None


class MacroPointOut(BaseModel):
    """Macro observation response."""

    series_id: str
    date: date
    value: Decimal | None = None
    unit: str | None = None
    source: str
    ingested_at: datetime | None = None


class FilingOut(BaseModel):
    """SEC filing metadata response."""

    cik: str
    company_name: str | None = None
    form_type: str
    filed_date: date | None = None
    period_of_report: date | None = None
    filing_url: str
    ingested_at: datetime | None = None


class PipelineStatusOut(BaseModel):
    """Pipeline status response."""

    last_run: dict[str, Any] | None = None
    normalizer: dict[str, Any] | None = None


class PipelineRunIn(BaseModel):
    """Request body to trigger a pipeline run."""

    tickers: list[str] = Field(default_factory=list)
    sources: list[str] = Field(
        default_factory=lambda: ["yfinance", "fred"],
        description="Subset of: yfinance, edgar, fred, alphavantage",
    )
    ciks: list[str] = Field(default_factory=list, description="CIKs used when edgar is selected")
