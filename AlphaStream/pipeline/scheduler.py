"""Cron-friendly entrypoint for scheduled pipeline runs."""

from __future__ import annotations

import os
import sys

from alphastream.pipeline import run as pipeline_run


def main() -> int:
    """Proxy to `alphastream.pipeline.run` using environment defaults."""
    tickers = os.environ.get("PIPELINE_TICKERS", "")
    sources = os.environ.get("PIPELINE_SOURCES", "yfinance,fred")
    ciks = os.environ.get("PIPELINE_CIKS", "")
    argv = [sys.argv[0], "--tickers", tickers, "--sources", sources, "--ciks", ciks]
    sys.argv = argv
    return pipeline_run.main()


if __name__ == "__main__":
    raise SystemExit(main())
