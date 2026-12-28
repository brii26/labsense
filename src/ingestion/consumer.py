"""Consume the readings topic, validate each message, count valid and invalid (the validity SLI)."""

import logging

from confluent_kafka import Consumer
from prometheus_client import Counter
from pydantic import ValidationError

from src.ingestion.contract import error_reason, parse
from src.ingestion.dlq import Dlq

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
        dlq = Dlq(s.kafka_bootstrap_servers, s.kafka_dlq_topic, s.postgres_dsn)
        consume(s.kafka_bootstrap_servers, s.kafka_readings_topic, "validator", 3600, dlq)


def consume(
    servers: str, topic: str, group: str, idle_seconds: float = 5.0, dlq: Dlq | None = None
) -> list[str | None]:
    """Read until the topic has been quiet for `idle_seconds`.

    Returns one entry per message in the order read: None when valid, else the failure reason.
    An invalid message goes to the DLQ and the loop carries on with the next one.
    """
    consumer = Consumer(
        {"bootstrap.servers": servers, "group.id": group, "auto.offset.reset": "earliest"}
    )
    consumer.subscribe([topic])
    results: list[str | None] = []
    quiet = 0.0
    while quiet < idle_seconds:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            quiet += 1.0
            continue
        quiet = 0.0
        reason = check(msg.value() or b"")
        results.append(reason)
        if reason:
            log.warning("invalid message key=%s: %s", msg.key(), reason)
            if dlq:
                dlq.send(msg, reason)
    consumer.close()
    if dlq:
        dlq.close()
    return results
