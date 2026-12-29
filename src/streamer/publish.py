"""Send replayed rows to Kafka as JSON, keyed by sensor id so one sensor stays in one partition."""

import json
from datetime import UTC, datetime

from confluent_kafka import Producer

FIELDS = ("temperature", "humidity", "light", "voltage")


def to_message(line: str, send_time: datetime | None = None) -> tuple[str | None, str]:
    """Row text -> (key, JSON body) with separate event `timestamp` and UTC `send_time`."""
    f = line.split()
    body = {
        "moteid": int(f[3]) if len(f) > 3 else None,
        "timestamp": f"{f[0]}T{f[1]}" if len(f) > 1 else None,
        "epoch": int(f[2]) if len(f) > 2 else None,
        "send_time": (send_time or datetime.now(UTC)).isoformat(),
    }
    for name, value in zip(FIELDS, (f[4:8] + [None] * 4)[:4], strict=True):
        body[name] = float(value) if value is not None else None
    return (str(body["moteid"]) if body["moteid"] is not None else None), json.dumps(body)


class KafkaSink:
    def __init__(self, bootstrap_servers: str, topic: str):
        self.topic = topic
        self.producer = Producer({"bootstrap.servers": bootstrap_servers})

    def send(self, line: str) -> None:
        key, value = to_message(line)
        self.producer.produce(self.topic, key=key, value=value)
        self.producer.poll(0)  # serve delivery callbacks so the queue does not fill

    def close(self) -> None:
        self.producer.flush(10)
