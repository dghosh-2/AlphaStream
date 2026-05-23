"""RabbitMQ consumer that persists normalized records to Postgres, S3, and Redis."""

from __future__ import annotations

import hashlib
import json
import logging
import signal
from typing import Any

from alphastream.broker import connection as broker_conn
from alphastream.ingestion.logging_config import configure_logging
from alphastream.storage import postgres_writer, redis_writer, s3_writer
from alphastream.storage.database import session_scope

logger = logging.getLogger(__name__)


def _stable_key(record_type: str, normalized: dict[str, Any]) -> str:
    payload = json.dumps({"t": record_type, "r": normalized}, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _raw_ticker_or_key(raw: dict[str, Any], normalized: dict[str, Any], record_type: str) -> str:
    payload = raw.get("payload") or {}
    if record_type == "price":
        return str(normalized.get("ticker") or payload.get("ticker") or "unknown")
    if record_type == "macro":
        return str(normalized.get("series_id") or payload.get("series_id") or "unknown")
    if record_type == "filing":
        return str(normalized.get("cik") or payload.get("cik") or "unknown")
    return str(normalized.get("ticker") or "unknown")


def handle_envelope(envelope: dict[str, Any]) -> None:
    """Persist a single normalized envelope."""
    record_type = str(envelope.get("record_type"))
    normalized = envelope.get("normalized") or {}
    raw = envelope.get("raw") or {}

    dedup_key = _stable_key(record_type, normalized)
    if not redis_writer.try_acquire_idempotency(dedup_key):
        logger.info("storage skip duplicate record_type=%s", record_type)
        return

    source = str(raw.get("source") or envelope.get("meta", {}).get("source") or "unknown")
    ticker_key = _raw_ticker_or_key(raw, normalized, record_type)

    try:
        s3_writer.write_raw_json(source=source, ticker_or_key=ticker_key, payload=raw)
    except Exception:  # noqa: BLE001
        logger.exception("s3 raw write failed")

    try:
        s3_writer.append_normalized_csv(table=record_type, rows=[normalized])
    except Exception:  # noqa: BLE001
        logger.exception("s3 normalized write failed")

    with session_scope() as session:
        if record_type == "price":
            postgres_writer.upsert_daily_price(session, normalized)
            redis_writer.cache_latest_price(
                str(normalized["ticker"]),
                {
                    "ticker": normalized["ticker"],
                    "date": normalized.get("date"),
                    "open": normalized.get("open"),
                    "high": normalized.get("high"),
                    "low": normalized.get("low"),
                    "close": normalized.get("close"),
                    "volume": normalized.get("volume"),
                    "adjusted_close": normalized.get("adjusted_close"),
                    "source": normalized.get("source"),
                    "ingested_at": normalized.get("ingested_at"),
                },
            )
        elif record_type == "macro":
            postgres_writer.upsert_macro(session, normalized)
        elif record_type == "filing":
            postgres_writer.upsert_filing(session, normalized)
        elif record_type == "security":
            postgres_writer.upsert_security(session, normalized)


def main() -> None:
    """Entrypoint for the storage consumer service."""
    configure_logging()
    connection = broker_conn.connect_blocking()
    channel = connection.channel()
    channel.basic_qos(prefetch_count=50)
    queue_name = broker_conn.declare_topology_storage(channel)

    def _on_message(_ch, method, _props, body: bytes) -> None:
        try:
            envelope = json.loads(body.decode("utf-8"))
            handle_envelope(envelope)
            channel.basic_ack(delivery_tag=method.delivery_tag)
        except Exception:  # noqa: BLE001
            logger.exception("storage consumer failed")
            channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    channel.basic_consume(queue=queue_name, on_message_callback=_on_message, auto_ack=False)
    logger.info("storage consumer started queue=%s", queue_name)

    def _stop(*_args: Any) -> None:
        try:
            channel.stop_consuming()
        except Exception:  # noqa: BLE001
            pass

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    channel.start_consuming()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("storage consumer interrupted")
