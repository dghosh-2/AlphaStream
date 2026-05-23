"""Blocking RabbitMQ consumer utilities."""

from __future__ import annotations

import json
import logging
import signal
import sys
from collections.abc import Callable
from typing import Any

import pika
from pika.adapters.blocking_connection import BlockingChannel

from alphastream.broker import connection as broker_conn

logger = logging.getLogger(__name__)

MessageHandler = Callable[[dict[str, Any]], None]


class GracefulShutdown:
    """Cooperative shutdown flag."""

    def __init__(self) -> None:
        self.should_stop = False

    def install(self) -> None:
        """Register SIGINT/SIGTERM handlers."""

        def _handler(signum: int, _frame: Any) -> None:  # noqa: ANN401
            logger.info("shutdown signal received signum=%s", signum)
            self.should_stop = True

        signal.signal(signal.SIGINT, _handler)
        signal.signal(signal.SIGTERM, _handler)


def consume_queue(
    *,
    queue_setup: Callable[[BlockingChannel], str],
    handler: MessageHandler,
) -> None:
    """Consume messages from a queue until graceful shutdown."""
    shutdown = GracefulShutdown()
    shutdown.install()

    connection = broker_conn.connect_blocking()
    channel = connection.channel()
    channel.basic_qos(prefetch_count=50)
    queue_name = queue_setup(channel)

    def _on_message(
        ch: BlockingChannel,
        method: pika.spec.Basic.Deliver,
        _properties: pika.spec.BasicProperties,
        body: bytes,
    ) -> None:
        try:
            payload = json.loads(body.decode("utf-8"))
            handler(payload)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception:  # noqa: BLE001
            logger.exception("message processing failed")
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    channel.basic_consume(queue=queue_name, on_message_callback=_on_message, auto_ack=False)
    logger.info("consumer started queue=%s", queue_name)

    while connection.is_open and not shutdown.should_stop:
        connection.process_data_events(time_limit=1)

    try:
        channel.close()
    finally:
        connection.close()
    logger.info("consumer stopped queue=%s", queue_name)
    sys.exit(0)
