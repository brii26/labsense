"""A bad message lands on the dlq with a reason and does not stop the consumer."""

import unittest
import uuid

import psycopg
from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from src.config import get_settings
from src.ingestion.consumer import consume
from src.ingestion.dlq import REASON_HEADER, Dlq
from src.streamer.publish import to_message
from tests.test_kafka_order import broker_up

SERVERS = get_settings().kafka_bootstrap_servers
GOOD = "2004-03-16 14:03:45.357532 50531 48 21.4 35.5 920 2.49"
TOO_HOT = "2004-03-16 14:03:45.357532 50531 48 122.0 35.5 920 2.49"


def new_topic(testcase: unittest.TestCase, prefix: str) -> str:
    name = f"{prefix}-{uuid.uuid4().hex[:8]}"
    admin = AdminClient({"bootstrap.servers": SERVERS})
    admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])[name].result(10)
    testcase.addCleanup(lambda: admin.delete_topics([name]))
    return name


def send(topic: str, bodies: list[tuple[str | None, bytes | str]]) -> None:
    producer = Producer({"bootstrap.servers": SERVERS})
    for key, value in bodies:
        producer.produce(topic, key=key, value=value)
    producer.flush(10)


def read_all(topic: str) -> list:
    settings = {"bootstrap.servers": SERVERS, "auto.offset.reset": "earliest"}
    consumer = Consumer({**settings, "group.id": uuid.uuid4().hex})
    consumer.subscribe([topic])
    out, quiet = [], 0
    while quiet < 4:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            quiet += 1
        else:
            quiet = 0
            out.append(msg)
    consumer.close()
    return out


@unittest.skipUnless(broker_up(SERVERS), "needs a Kafka broker")
class DlqTest(unittest.TestCase):
    def test_bad_message_lands_on_dlq_with_a_reason_code(self):
        readings, dlq = new_topic(self, "readings-t"), new_topic(self, "dlq-t")
        key, value = to_message(TOO_HOT)
        send(readings, [(key, value)])
        consume(SERVERS, readings, uuid.uuid4().hex, 4, Dlq(SERVERS, dlq))

        (msg,) = read_all(dlq)
        headers = dict(msg.headers())
        reason = headers[REASON_HEADER].decode()
        print(f"dlq message key={msg.key().decode()} {REASON_HEADER}={reason}")
        print(f"body kept unchanged: {msg.value().decode() == value}")
        self.assertEqual(headers[REASON_HEADER], b"temperature: less_than_equal")
        self.assertEqual(msg.value().decode(), value)

    def test_consumer_survives_bad_messages_and_keeps_order(self):
        readings, dlq = new_topic(self, "readings-t"), new_topic(self, "dlq-t")
        good = to_message(GOOD)
        send(
            readings,
            [good, to_message(TOO_HOT), good, ("48", b"\xff\xfe not utf8"), (None, "{"), good],
        )
        results = consume(SERVERS, readings, uuid.uuid4().hex, 4, Dlq(SERVERS, dlq))

        for i, r in enumerate(results):
            print(f"message {i}: {'valid' if r is None else 'INVALID ' + r}")
        self.assertEqual([r is None for r in results], [True, False, True, False, False, True])
        self.assertEqual(len(read_all(dlq)), 3)


def pg_up() -> bool:
    try:
        psycopg.connect(get_settings().postgres_dsn, connect_timeout=3).close()
        return True
    except psycopg.Error:
        return False


@unittest.skipUnless(broker_up(SERVERS) and pg_up(), "needs Kafka and PostgreSQL")
class DlqMirrorTest(unittest.TestCase):
    def test_every_dlq_message_has_one_queryable_row(self):
        dsn = get_settings().postgres_dsn
        readings, dlq_topic = new_topic(self, "readings-t"), new_topic(self, "dlq-t")
        good = to_message(GOOD)
        bad = [to_message(TOO_HOT), ("48", b"\xff\xfe not utf8"), (None, "{")]
        send(readings, [good, *bad, good])
        with psycopg.connect(dsn, autocommit=True) as db:
            before = db.execute("SELECT count(*) FROM dlq").fetchone()[0]
            consume(SERVERS, readings, uuid.uuid4().hex, 4, Dlq(SERVERS, dlq_topic, dsn))
            rows = db.execute(
                "SELECT error_reason, kafka_partition, kafka_offset, left(raw_payload, 30)"
                " FROM dlq ORDER BY id DESC LIMIT 3"
            ).fetchall()[::-1]
            after = db.execute("SELECT count(*) FROM dlq").fetchone()[0]

        on_topic = len(read_all(dlq_topic))
        print("SELECT error_reason, kafka_partition, kafka_offset, left(raw_payload, 30) FROM dlq:")
        for r in rows:
            print("  ", r)
        print(f"rows added: {after - before}; messages on the dlq topic: {on_topic}")
        self.assertEqual((after - before, on_topic), (3, 3))
        self.assertEqual([r[0] for r in rows][0], "temperature: less_than_equal")


if __name__ == "__main__":
    unittest.main()
