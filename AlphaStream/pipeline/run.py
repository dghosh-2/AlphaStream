"""Pipeline orchestration CLI."""

from __future__ import annotations

import argparse
import concurrent.futures as futures
import json
import logging
import time
from datetime import datetime, timezone
from typing import Any

import redis

from alphastream.broker import connection as broker_conn
from alphastream.config import get_settings
from alphastream.ingestion.alphavantage_worker import AlphaVantageWorker
from alphastream.ingestion.base_worker import parse_csv_list, run_cli
from alphastream.ingestion.edgar_worker import EdgarWorker
from alphastream.ingestion.fred_worker import FredWorker
from alphastream.ingestion.logging_config import configure_logging
from alphastream.ingestion.yfinance_worker import YfinanceWorker

logger = logging.getLogger(__name__)

PIPELINE_LAST_RUN_KEY = "pipeline:last_run"


def _wait_queue_empty(queue: str, *, timeout_s: float = 300.0, stable_rounds: int = 3) -> None:
    """Wait until a queue stays empty for several consecutive checks."""
    connection = broker_conn.connect_blocking()
    channel = connection.channel()
    if queue == broker_conn.QUEUE_STORAGE:
        broker_conn.declare_topology_storage(channel)
    else:
        broker_conn.declare_topology_normalizer(channel)

    stable = 0
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        method = channel.queue_declare(queue=queue, passive=True)
        count = int(method.method.message_count)
        if count == 0:
            stable += 1
            if stable >= stable_rounds:
                return
        else:
            stable = 0
        time.sleep(0.5)

    raise TimeoutError(f"queue not drained in time: {queue}")


def main() -> int:
    """Run ingestion in parallel, then wait for downstream queues to drain."""
    configure_logging()
    parser = argparse.ArgumentParser(description="AlphaStream pipeline orchestrator")
    parser.add_argument("--tickers", default="", help="Comma-separated tickers")
    parser.add_argument("--ciks", default="", help="Comma-separated CIKs for EDGAR")
    parser.add_argument(
        "--sources",
        default="yfinance,fred",
        help="Comma-separated sources: yfinance,edgar,fred,alphavantage",
    )
    args = parser.parse_args()

    tickers = parse_csv_list(args.tickers) if args.tickers else []
    ciks = [c.strip() for c in args.ciks.split(",") if c.strip()]
    sources = {s.strip().lower() for s in args.sources.split(",") if s.strip()}

    started = time.perf_counter()
    started_at = datetime.now(timezone.utc).isoformat()

    results: dict[str, Any] = {"sources": sorted(sources), "tickers": tickers, "ciks": ciks}
    errors: list[dict[str, Any]] = []

    with futures.ThreadPoolExecutor(max_workers=8) as ex:
        fut_map: dict[futures.Future[Any], str] = {}
        if "yfinance" in sources:
            if not tickers:
                errors.append({"source": "yfinance", "error": "missing tickers"})
            else:
                fut_map[ex.submit(run_cli, YfinanceWorker(), tickers, False)] = "yfinance"
        if "alphavantage" in sources:
            if not tickers:
                errors.append({"source": "alphavantage", "error": "missing tickers"})
            else:
                fut_map[ex.submit(run_cli, AlphaVantageWorker(), tickers, False)] = "alphavantage"
        if "fred" in sources:
            fut_map[ex.submit(run_cli, FredWorker(), ["FEDFUNDS", "CPIAUCSL", "UNRATE"], False)] = (
                "fred"
            )
        if "edgar" in sources:
            if not ciks:
                errors.append({"source": "edgar", "error": "missing ciks"})
            else:
                fut_map[ex.submit(run_cli, EdgarWorker(), ciks, False)] = "edgar"

        for fut, name in fut_map.items():
            try:
                code = fut.result()
                results[name] = {"exit_code": code}
                if code != 0:
                    errors.append({"source": name, "error": f"non-zero exit {code}"})
            except Exception as exc:  # noqa: BLE001
                logger.exception("source failed source=%s", name)
                errors.append({"source": name, "error": str(exc)})
                results[name] = {"exit_code": 1, "error": str(exc)}

    # Allow messages to propagate through normalizer/storage.
    try:
        _wait_queue_empty(broker_conn.QUEUE_NORMALIZER, timeout_s=300.0)
        _wait_queue_empty(broker_conn.QUEUE_STORAGE, timeout_s=300.0)
    except Exception as exc:  # noqa: BLE001
        logger.exception("queue drain failed err=%s", exc)
        errors.append({"source": "queues", "error": str(exc)})

    elapsed_ms = int((time.perf_counter() - started) * 1000)
    summary = {
        "started_at": started_at,
        "finished_at": datetime.now(timezone.utc).isoformat(),
        "elapsed_ms": elapsed_ms,
        "results": results,
        "errors": errors,
    }

    settings = get_settings()
    r = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    r.set(PIPELINE_LAST_RUN_KEY, json.dumps(summary, default=str))

    print(json.dumps(summary, indent=2, default=str))
    return 0 if not errors else 2


if __name__ == "__main__":
    raise SystemExit(main())
