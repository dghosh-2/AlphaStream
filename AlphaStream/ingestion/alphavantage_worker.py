"""Alpha Vantage intraday snapshot ingestion worker."""

from __future__ import annotations

import argparse
import logging
import time
from datetime import datetime, timezone
from typing import Any, Sequence

import httpx

from alphastream.config import get_settings
from alphastream.ingestion.base_worker import BaseIngestionWorker, parse_csv_list, run_cli

logger = logging.getLogger(__name__)


class AlphaVantageWorker(BaseIngestionWorker):
    """Fetch compact 5-minute intraday series as a snapshot payload."""

    source = "alphavantage"

    def run(self, tickers: Sequence[str], *, dry_run: bool) -> dict[str, Any]:
        settings = get_settings()
        if not settings.alphavantage_api_key:
            raise RuntimeError("ALPHAVANTAGE_API_KEY is required for alphavantage_worker")

        summary: dict[str, Any] = {"records": 0, "errors": [], "tickers": list(tickers)}
        with httpx.Client(timeout=60.0) as client:
            for i, ticker in enumerate(tickers):
                if i > 0:
                    # Free tier is ~5 calls/minute; stay conservative.
                    time.sleep(12.5)
                try:
                    params = {
                        "function": "TIME_SERIES_INTRADAY",
                        "symbol": ticker,
                        "interval": "5min",
                        "outputsize": "compact",
                        "datatype": "json",
                        "apikey": settings.alphavantage_api_key,
                    }
                    resp = client.get("https://www.alphavantage.co/query", params=params)
                    resp.raise_for_status()
                    payload = resp.json()
                    if "Note" in payload or "Information" in payload:
                        raise RuntimeError("alpha vantage rate limit or informational response")
                    key = "Time Series (5min)"
                    series = payload.get(key, {})
                    out_payload = {
                        "ticker": ticker,
                        "interval": "5min",
                        "series": series,
                        "meta": payload.get("Meta Data", {}),
                        "ingested_at": datetime.now(timezone.utc).isoformat(),
                    }
                    summary["records"] += len(series)
                    if dry_run:
                        continue
                    self.publish(out_payload)
                    logger.info("alphavantage ingested ticker=%s points=%s", ticker, len(series))
                except Exception as exc:  # noqa: BLE001
                    logger.exception("alphavantage failed ticker=%s", ticker)
                    summary["errors"].append({"ticker": ticker, "error": str(exc)})
        return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Ingest Alpha Vantage intraday snapshots")
    parser.add_argument("--tickers", required=True, help="Comma-separated tickers")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    tickers = parse_csv_list(args.tickers)
    return run_cli(AlphaVantageWorker(), tickers, dry_run=args.dry_run)


if __name__ == "__main__":
    raise SystemExit(main())
