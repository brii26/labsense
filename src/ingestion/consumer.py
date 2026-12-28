"""Consume the readings topic, validate each message, count valid and invalid (the validity SLI)."""

import logging

from confluent_kafka import Consumer
from prometheus_client import Counter
from pydantic import ValidationError

from src.ingestion.contract import error_reason, parse

log = logging.getLogger(__name__)

MESSAGES = Counter(
    "labsense_messages_total", "Consumed messages by validation result", ["result"]
)


def check(raw: bytes) -> str | None:
    """Validate one message body and count it. Returns the reason when invalid, else None."""
    try:
        parse(raw)
    except ValidationError as e:
        MESSAGES.labels("invalid").inc()
        return error_reason(e)
    MESSAGES.labels("valid").inc()
    return None


def main() -> None:
    from prometheus_client import start_http_server

    from src.config import get_settings

    s = get_settings()
    start_http_server(8000)  # scrape http://localhost:8000/metrics
    while True:
        consume(s.kafka_bootstrap_servers, s.kafka_readings_topic, "validator", idle_seconds=3600)


def consume(servers: str, topic: str, group: str, idle_seconds: float = 5.0) -> int:
    """Read until the topic has been quiet for `idle_seconds`. Returns the messages seen."""
    consumer = Consumer(
        {"bootstrap.servers": servers, "group.id": group, "auto.offset.reset": "earliest"}
    )
    consumer.subscribe([topic])
    seen, quiet = 0, 0.0
    while quiet < idle_seconds:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            quiet += 1.0
            continue
        quiet, seen = 0.0, seen + 1
        reason = check(msg.value() or b"")
        if reason:
            log.warning("invalid message key=%s: %s", msg.key(), reason)
    consumer.close()
    return seen
