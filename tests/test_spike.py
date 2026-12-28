"""A burst of messages must all be stored, and the backlog must drain afterwards."""

import tempfile
import threading
import time
import unittest
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from confluent_kafka import Producer

from src.ingestion.consumer import consume
from src.ingestion.raw_store import RawWriter
from tests.test_dedup import stored_rows
from tests.test_dlq import SERVERS, new_topic
from tests.test_kafka_order import broker_up

NORMAL = 20  # messages per second
START = datetime(2004, 3, 16, 12, 0, 0)


def body(i: int) -> bytes:
    """Message i has its own sensor and second, so a lost message cannot be hidden by dedup."""
    t = START + timedelta(seconds=i // 54)
    return (
        f'{{"moteid": {i % 54 + 1}, "timestamp": "{t:%Y-%m-%d %H:%M:%S}", "epoch": {i}, '
        f'"temperature": 21.0, "humidity": 35.0, "light": 900.0, "voltage": 2.6}}'
    ).encode()


def run_spike(testcase: unittest.TestCase, phases: list[tuple[int, int]]) -> None:
    """Send the phases (seconds, messages per second) while a consumer stores; print and check."""
    topic = new_topic(testcase, "spike-t")
    sent = 0
    samples: list[tuple[int, int, int]] = []  # second, rate, backlog (sent minus stored)
    with tempfile.TemporaryDirectory() as d:
        writer = RawWriter(Path(d))
        worker = threading.Thread(
            target=consume, args=(SERVERS, topic, uuid.uuid4().hex, 8), kwargs={"raw": writer}
        )
        worker.start()
        time.sleep(6)  # the consumer joins its group first, as a running one already has
        producer = Producer({"bootstrap.servers": SERVERS})
        second = 0
        for length, rate in phases:
            for _ in range(length):
                tick = time.monotonic()
                for _ in range(rate):
                    producer.produce(topic, key=str(sent % 54 + 1), value=body(sent))
                    sent += 1
                    if sent % 200 == 0:
                        producer.poll(0)
                time.sleep(max(0.0, 1.0 - (time.monotonic() - tick)))
                samples.append((second, rate, sent - len(writer.seen)))
                second += 1
        producer.flush(10)
        drain = 0
        while len(writer.seen) < sent and drain < 30:
            time.sleep(1)
            drain += 1
            samples.append((second + drain - 1, 0, sent - len(writer.seen)))
        worker.join()
        stored = len(stored_rows(Path(d)))
    print(f"phases (seconds, msgs/s): {phases}")
    print("second  rate  backlog")
    for sec, rate, backlog in samples:
        print(f"{sec:6d} {rate:5d} {backlog:8d}")
    print(f"sent {sent}, stored {stored}, peak backlog {max(b for *_, b in samples)}")
    testcase.assertEqual(stored, sent)
    testcase.assertLessEqual(samples[-1][2], NORMAL)  # under a second of normal traffic is left


@unittest.skipUnless(broker_up(SERVERS), "needs a Kafka broker")
class SpikeTest(unittest.TestCase):
    def test_a_10x_spike_keeps_every_message(self):
        run_spike(self, [(5, NORMAL), (10, NORMAL * 10), (5, NORMAL)])

    def test_a_50x_spike_builds_a_backlog_that_drains_without_loss(self):
        run_spike(self, [(3, NORMAL), (5, NORMAL * 50), (3, NORMAL)])


if __name__ == "__main__":
    unittest.main()
