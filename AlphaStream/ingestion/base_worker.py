"""Base utilities for ingestion workers."""

from __future__ import annotations

import argparse
import logging
import uuid
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import Any, Sequence

import pika
from pika.adapters.blocking_connection import BlockingChannel, BlockingConnection

from alphastream.broker import connection as broker_conn
from alphastream.broker.publisher import publish_raw
from alphastream.ingestion.logging_config import configure_logging

logger = logging.getLogger(__name__)


def parse_csv_list(value: str) -> list[str]:
    """Parse a comma-separated list into trimmed non-empty strings."""
    return [part.strip().upper() for part in value.split(",") if part.strip()]


class BaseIngestionWorker(ABC):
    """Common RabbitMQ publishing flow for ingestion workers."""

    source: str

    def __init__(self) -> None:
        self._connection: BlockingConnection | None = None
        self._channel: BlockingChannel | None = None

    def connect(self) -> None:
        """Open a RabbitMQ connection."""
        self._connection = broker_conn.connect_blocking()
        self._channel = self._connection.channel()
        broker_conn.declare_topology_publishers(self._channel)

    def close(self) -> None:
        """Close RabbitMQ resources."""
        try:
            if self._channel is not None and self._channel.is_open:
                self._channel.close()
        finally:
            if self._connection is not None and self._connection.is_open:
                self._connection.close()

    def publish(self, payload: dict[str, Any]) -> None:
        """Publish a raw payload envelope."""
        if self._channel is None:
            raise RuntimeError("not connected")
        ingested_at = datetime.now(timezone.utc).isoformat()
        message_id = str(uuid.uuid4())
        publish_raw(
            self._channel,
            source=self.source,
            payload=payload,
            message_id=message_id,
            ingested_at=ingested_at,
        )

    @abstractmethod
    def run(self, items: Sequence[str], *, dry_run: bool) -> dict[str, Any]:
        """Execute ingestion for the provided identifiers."""

    @staticmethod
    def build_parser(description: str) -> argparse.ArgumentParser:
        """Create a minimal argparse parser."""
        parser = argparse.ArgumentParser(description=description)
        return parser


def run_cli(worker: BaseIngestionWorker, items: Sequence[str], *, dry_run: bool) -> int:
    """Execute a worker with RabbitMQ lifecycle management."""
    configure_logging()
    summary: dict[str, Any] = {"records": 0, "errors": []}
    if dry_run:
        out = worker.run(items, dry_run=True)
        logger.info("dry_run summary=%s", out)
        return 0
    try:
        worker.connect()
        summary = worker.run(items, dry_run=False)
        logger.info("ingestion complete summary=%s", summary)
        return 0 if not summary.get("errors") else 2
    except Exception as exc:  # noqa: BLE001
        logger.exception("ingestion failed err=%s", exc)
        return 1
    finally:
        worker.close()
