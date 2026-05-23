"""RabbitMQ consumer that normalizes raw ingestion messages."""

from __future__ import annotations

import json
import logging
import signal
from datetime import datetime, timezone
from typing import Any

import redis

from alphastream.broker import connection as broker_conn
from alphastream.broker.publisher import publish_normalized
from alphastream.config import get_settings
from alphastream.ingestion.logging_config import configure_logging
from alphastream.normalization import dedup
from alphastream.normalization.transformer import normalize_for_source

logger = logging.getLogger(__name__)

STATS_KEY = "normalizer:last_stats"


class NormalizerRuntime:
    """Holds shared clients for the normalizer process."""

    def __init__(self) -> None:
        self.settings = get_settings()
        self.redis = redis.Redis.from_url(self.settings.redis_url, decode_responses=True)
        self.stats: dict[str, Any] = {
            "processed": 0,
            "dropped": 0,
            "transformed": 0,
            "last_run_started_at": None,
            "last_run_finished_at": None,
        }

    def publish_envelopes(self, channel, envelopes: list[tuple[str, dict[str, Any]]]) -> None:
        """Publish normalized envelopes to RabbitMQ."""
        for record_type, env in envelopes:
            publish_normalized(channel, record_type=record_type, envelope=env)
            self.stats["transformed"] += 1

    def flush_stats(self) -> None:
        """Persist stats snapshot to Redis."""
        self.stats["last_run_finished_at"] = datetime.now(timezone.utc).isoformat()
        self.redis.set(STATS_KEY, json.dumps(self.stats))


def handle_message(runtime: NormalizerRuntime, channel, envelope_in: dict[str, Any]) -> None:
    """Normalize a raw ingestion envelope."""
    runtime.stats["processed"] += 1
    source = str(envelope_in.get("source"))
    ingested_at = str(envelope_in.get("ingested_at"))
    payload = envelope_in.get("payload") or {}
    raw_envelope = envelope_in

    prices, macros, filings, securities = normalize_for_source(
        source, payload, ingested_at=ingested_at
    )

    out: list[tuple[str, dict[str, Any]]] = []

    def maybe_add(record_type: str, rec: dict[str, Any]) -> None:
        h = dedup.stable_hash({"record_type": record_type, "record": rec})
        if dedup.is_duplicate(h):
            runtime.stats["dropped"] += 1
            return
        dedup.mark_processed(h)
        out.append(
            (
                record_type,
                {
                    "record_type": record_type,
                    "normalized": rec,
                    "raw": raw_envelope,
                    "meta": {"source": source},
                },
            )
        )

    for rec in prices:
        maybe_add("price", rec)
    for rec in macros:
        maybe_add("macro", rec)
    for rec in filings:
        maybe_add("filing", rec)
    for rec in securities:
        maybe_add("security", rec)

    runtime.publish_envelopes(channel, out)


def main() -> None:
    """Entrypoint for the normalization consumer service."""
    configure_logging()
    runtime = NormalizerRuntime()
    runtime.stats["last_run_started_at"] = datetime.now(timezone.utc).isoformat()
    runtime.flush_stats()

    connection = broker_conn.connect_blocking()
    channel = connection.channel()
    channel.basic_qos(prefetch_count=50)
    queue_name = broker_conn.declare_topology_normalizer(channel)

    def _on_message(_ch, method, _props, body: bytes) -> None:
        try:
            payload = json.loads(body.decode("utf-8"))
            handle_message(runtime, channel, payload)
            channel.basic_ack(delivery_tag=method.delivery_tag)
        except Exception:  # noqa: BLE001
            logger.exception("normalizer failed")
            channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        finally:
            runtime.flush_stats()

    channel.basic_consume(queue=queue_name, on_message_callback=_on_message, auto_ack=False)
    logger.info("normalizer consumer started queue=%s", queue_name)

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
        logger.info("normalizer interrupted")
