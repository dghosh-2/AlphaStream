"""FRED macro series ingestion worker."""

from __future__ import annotations

import argparse
import logging
from datetime import datetime, timezone
from typing import Any, Sequence

import httpx

from alphastream.config import get_settings
from alphastream.ingestion.base_worker import BaseIngestionWorker, run_cli

logger = logging.getLogger(__name__)

DEFAULT_SERIES = ("FEDFUNDS", "CPIAUCSL", "UNRATE")


class FredWorker(BaseIngestionWorker):
    """Fetch macroeconomic observations from the FRED API."""

    source = "fred"

    def run(self, series_ids: Sequence[str], *, dry_run: bool) -> dict[str, Any]:
        settings = get_settings()
        if not settings.fred_api_key:
            raise RuntimeError("FRED_API_KEY is required for fred_worker")

        summary: dict[str, Any] = {"records": 0, "errors": [], "series": list(series_ids)}
        with httpx.Client(timeout=60.0) as client:
            for series_id in series_ids:
                try:
                    observations: list[dict[str, Any]] = []
                    offset = 0
                    while True:
                        params = {
                            "series_id": series_id,
                            "api_key": settings.fred_api_key,
                            "file_type": "json",
                            "limit": 10000,
                            "offset": offset,
                        }
                        resp = client.get(
                            "https://api.stlouisfed.org/fred/series/observations", params=params
                        )
                        resp.raise_for_status()
                        payload = resp.json()
                        obs = payload.get("observations", [])
                        if not obs:
                            break
                        observations.extend(obs)
                        if len(obs) < 10000:
                            break
                        offset += 10000

                    out_payload = {
                        "series_id": series_id.upper(),
                        "unit": None,
                        "observations": observations,
                        "ingested_at": datetime.now(timezone.utc).isoformat(),
                    }
                    summary["records"] += len(observations)
                    if dry_run:
                        continue
                    self.publish(out_payload)
                    logger.info("fred ingested series=%s points=%s", series_id, len(observations))
                except Exception as exc:  # noqa: BLE001
                    logger.exception("fred failed series=%s", series_id)
                    summary["errors"].append({"series_id": series_id, "error": str(exc)})
        return summary


def main() -> int:
    parser = argparse.ArgumentParser(description="Ingest FRED macro series observations")
    parser.add_argument(
        "--series",
        default=",".join(DEFAULT_SERIES),
        help="Comma-separated FRED series ids",
    )
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    series_ids = [s.strip() for s in args.series.split(",") if s.strip()]
    return run_cli(FredWorker(), series_ids, dry_run=args.dry_run)


if __name__ == "__main__":
    raise SystemExit(main())
