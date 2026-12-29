"""Send replayed rows to Kafka as JSON, keyed by sensor id so one sensor stays in one partition."""

import json
from datetime import UTC, datetime

from confluent_kafka import Producer

FIELDS = ("temperature", "humidity", "light", "voltage")


def _try_int(raw: str | None) -> int | str | None:
    if raw is None:
        return None
    try:
        return int(raw)
    except ValueError:
        return raw


def _try_float(raw: str | None) -> float | str | None:
    if raw is None:
        return None
    try:
        return float(raw)
    except ValueError:
        return raw


def to_message(line: str, send_time: datetime | None = None) -> tuple[str | None, str]:
    """Row text -> (key, JSON body) with separate event `timestamp` and UTC `send_time`.

    Non-numeric tokens are preserved verbatim as strings so malformed rows reach Kafka and the DLQ
    instead of crashing the streamer.
    """
    f = line.split()
    mote = _try_int(f[3]) if len(f) > 3 else None
    body: dict[str, object] = {
        "moteid": mote,
        "timestamp": f"{f[0]}T{f[1]}" if len(f) > 1 else None,
        "epoch": _try_int(f[2]) if len(f) > 2 else None,
        "send_time": (send_time or datetime.now(UTC)).isoformat(),
    }
    for name, value in zip(FIELDS, (f[4:8] + [None] * 4)[:4], strict=True):
        body[name] = _try_float(value)
    return (str(mote) if mote is not None else None), json.dumps(body)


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
