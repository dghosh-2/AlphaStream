"""Shared logging configuration for ingestion workers."""

from __future__ import annotations

import logging
import os


def configure_logging() -> None:
    """Configure root logging for CLI workers."""
    level = os.environ.get("LOG_LEVEL", "INFO").upper()
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
