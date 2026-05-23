"""yfinance ingestion worker publishing raw OHLCV bars to RabbitMQ."""

from __future__ import annotations

import argparse
import logging
from typing import Any, Sequence

import pandas as pd
import yfinance as yf

from alphastream.ingestion.base_worker import BaseIngestionWorker, parse_csv_list, run_cli

logger = logging.getLogger(__name__)


class YfinanceWorker(BaseIngestionWorker):
    """Fetch ~2 years of daily OHLCV via yfinance and publish raw JSON."""

    source = "yfinance"

    def run(self, tickers: Sequence[str], *, dry_run: bool) -> dict[str, Any]:
        summary: dict[str, Any] = {"records": 0, "errors": [], "tickers": list(tickers)}
        for ticker in tickers:
            try:
                df = yf.Ticker(ticker).history(period="2y", interval="1d", auto_adjust=False)
                if df.empty:
                    summary["errors"].append({"ticker": ticker, "error": "empty_history"})
                    continue
                df = df.rename(
                    columns={
                        "Open": "open",
                        "High": "high",
                        "Low": "low",
                        "Close": "close",
                        "Volume": "volume",
                        "Adj Close": "adjusted_close",
                    }
                )
                if "adjusted_close" not in df.columns and "Adj Close" in df.columns:
                    df = df.rename(columns={"Adj Close": "adjusted_close"})
                df.index = pd.to_datetime(df.index).tz_localize(None)
                bars = []
                for idx, row in df.iterrows():
                    def _f(name: str) -> float | None:
                        val = row.get(name)
                        return float(val) if val is not None and not pd.isna(val) else None

                    def _i(name: str) -> int | None:
                        val = row.get(name)
                        return int(val) if val is not None and not pd.isna(val) else None

                    bars.append(
                        {
                            "date": str(idx.date()),
                            "open": _f("open"),
                            "high": _f("high"),
                            "low": _f("low"),
                            "close": _f("close"),
                            "volume": _i("volume"),
                            "adjusted_close": _f("adjusted_close"),
                        }
                    )
                payload: dict[str, Any] = {"ticker": ticker, "bars": bars}
                summary["records"] += len(bars)
                if dry_run:
                    continue
                self.publish(payload)
                logger.info("yfinance ingested ticker=%s bars=%s", ticker, len(bars))
            except Exception as exc:  # noqa: BLE001
                logger.exception("yfinance failed ticker=%s", ticker)
                summary["errors"].append({"ticker": ticker, "error": str(exc)})
        return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Ingest daily prices via yfinance")
    parser.add_argument("--tickers", required=True, help="Comma-separated tickers, e.g. AAPL,MSFT")
    parser.add_argument("--dry-run", action="store_true", help="Do not publish to RabbitMQ")
    args = parser.parse_args()
    tickers = parse_csv_list(args.tickers)
    return run_cli(YfinanceWorker(), tickers, dry_run=args.dry_run)


if __name__ == "__main__":
    raise SystemExit(main())
