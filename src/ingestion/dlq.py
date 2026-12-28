"""Dead-letter queue: an invalid message is kept on the `dlq` topic with the reason in a header."""

from confluent_kafka import Producer

REASON_HEADER = "error_reason"


class Dlq:
    def __init__(self, servers: str, topic: str):
        self.topic = topic
        self.producer = Producer({"bootstrap.servers": servers})

    def send(self, msg, reason: str) -> None:
        """Copy the original key and body unchanged; add where it came from and why it failed."""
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
