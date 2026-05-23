"""RabbitMQ connection helpers and topology declarations."""

from __future__ import annotations

import logging
import time
from typing import Any

import pika
from pika.adapters.blocking_connection import BlockingChannel
from pika.channel import Channel

from alphastream.config import get_settings

logger = logging.getLogger(__name__)

EXCHANGE_RAW = "raw_data"
EXCHANGE_NORMALIZED = "normalized_data"

QUEUE_NORMALIZER = "alphastream.normalizer.raw"
QUEUE_STORAGE = "alphastream.storage.normalized"

ROUTING_KEYS_NORMALIZED = ("price", "macro", "filing", "security")


def connection_parameters() -> pika.ConnectionParameters:
    """Build pika connection parameters from settings."""
    settings = get_settings()
    vhost = settings.rabbitmq_vhost
    if vhost in ("", "/"):
        vhost = "/"
    return pika.ConnectionParameters(
        host=settings.rabbitmq_host,
        port=settings.rabbitmq_port,
        virtual_host=vhost,
        credentials=pika.PlainCredentials(settings.rabbitmq_user, settings.rabbitmq_password),
        heartbeat=30,
        blocked_connection_timeout=300,
        connection_attempts=5,
        retry_delay=2.0,
    )


def connect_blocking() -> pika.BlockingConnection:
    """Create a blocking RabbitMQ connection with retries."""
    last_exc: Exception | None = None
    for _attempt in range(1, 31):
        try:
            return pika.BlockingConnection(connection_parameters())
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            logger.warning("rabbitmq connect failed err=%s", exc)
            time.sleep(1.0)
    assert last_exc is not None
    raise last_exc


def declare_topology_publishers(channel: Channel) -> None:
    """Declare exchanges required for publishers."""
    channel.exchange_declare(exchange=EXCHANGE_RAW, exchange_type="fanout", durable=True)
    channel.exchange_declare(exchange=EXCHANGE_NORMALIZED, exchange_type="direct", durable=True)


def declare_topology_normalizer(channel: BlockingChannel) -> str:
    """Declare exchanges/queues/bindings for the normalization consumer."""
    declare_topology_publishers(channel)
    channel.queue_declare(queue=QUEUE_NORMALIZER, durable=True, auto_delete=False)
    channel.queue_bind(queue=QUEUE_NORMALIZER, exchange=EXCHANGE_RAW, routing_key="")
    return QUEUE_NORMALIZER


def declare_topology_storage(channel: BlockingChannel) -> str:
    """Declare exchanges/queues/bindings for the storage consumer."""
    declare_topology_publishers(channel)
    channel.queue_declare(queue=QUEUE_STORAGE, durable=True, auto_delete=False)
    for rk in ROUTING_KEYS_NORMALIZED:
        channel.queue_bind(queue=QUEUE_STORAGE, exchange=EXCHANGE_NORMALIZED, routing_key=rk)
    return QUEUE_STORAGE


def json_properties() -> pika.BasicProperties:
    """Default message properties for JSON payloads."""
    return pika.BasicProperties(content_type="application/json", delivery_mode=2)
