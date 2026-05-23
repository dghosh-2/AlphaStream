"""Publishers for raw and normalized RabbitMQ exchanges."""

from __future__ import annotations

import json
import logging
from typing import Any

import pika
from pika.adapters.blocking_connection import BlockingChannel

from alphastream.broker import connection as broker_conn

logger = logging.getLogger(__name__)


def publish_raw(
    channel: BlockingChannel,
    *,
    source: str,
    payload: dict[str, Any],
    message_id: str,
    ingested_at: str,
) -> None:
    """Publish a raw ingestion payload to the fanout raw_data exchange."""
    body = {
        "message_id": message_id,
        "source": source,
        "ingested_at": ingested_at,
        "payload": payload,
    }
    broker_conn.declare_topology_publishers(channel)
    channel.basic_publish(
        exchange=broker_conn.EXCHANGE_RAW,
        routing_key="",
        body=json.dumps(body, default=str).encode("utf-8"),
        properties=broker_conn.json_properties(),
        mandatory=False,
    )
    logger.info("published raw message source=%s message_id=%s", source, message_id)


def publish_normalized(
    channel: BlockingChannel,
    *,
    record_type: str,
    envelope: dict[str, Any],
) -> None:
    """Publish a normalized envelope to the direct normalized_data exchange."""
    if record_type not in broker_conn.ROUTING_KEYS_NORMALIZED:
        raise ValueError(f"unsupported record_type={record_type}")
    broker_conn.declare_topology_publishers(channel)
    channel.basic_publish(
        exchange=broker_conn.EXCHANGE_NORMALIZED,
        routing_key=record_type,
        body=json.dumps(envelope, default=str).encode("utf-8"),
        properties=broker_conn.json_properties(),
        mandatory=False,
    )
    logger.info("published normalized record_type=%s", record_type)
