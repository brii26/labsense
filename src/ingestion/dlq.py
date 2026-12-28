"""Dead-letter queue: an invalid message is kept on the `dlq` topic with the reason in a header."""

import psycopg
from confluent_kafka import Producer

REASON_HEADER = "error_reason"


class Dlq:
    def __init__(self, servers: str, topic: str, dsn: str | None = None):
        self.topic = topic
        self.producer = Producer({"bootstrap.servers": servers})
        self.db = psycopg.connect(dsn, autocommit=True) if dsn else None

    def send(self, msg, reason: str) -> None:
        """Copy the original key and body unchanged; add where it came from and why it failed."""
        if self.db:
            self.db.execute(
                "INSERT INTO dlq (raw_payload, error_reason, kafka_partition, kafka_offset)"
                " VALUES (%s, %s, %s, %s)",
                (
                    (msg.value() or b"").decode(errors="replace"),
                    reason,
                    msg.partition(),
                    msg.offset(),
                ),
            )
        self.producer.produce(
            self.topic,
            key=msg.key(),
            value=msg.value(),
            headers=[
                (REASON_HEADER, reason.encode()),
                ("source", f"{msg.topic()}[{msg.partition()}]@{msg.offset()}".encode()),
            ],
        )
        self.producer.poll(0)

    def close(self) -> None:
        self.producer.flush(10)
        if self.db:
            self.db.close()
