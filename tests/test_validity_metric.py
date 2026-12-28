"""Known good and bad messages through a real broker; the scraped metric must match the counts."""

import re
import unittest
import urllib.request
import uuid

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client import start_http_server

from src.config import get_settings
from src.ingestion.consumer import consume
from src.streamer.publish import to_message
from tests.test_kafka_order import broker_up

GOOD_ROW = "2004-03-16 14:03:45.357532 50531 {sensor} 21.4 35.5 920 2.49"
BAD_ROWS = [
    "2004-03-16 14:03:45.357532 50531 48 122.0 35.5 920 2.49",  # temperature too high
    "2004-03-16 14:03:45.357532 50531 48 21.4 -4.0 920 2.49",  # humidity negative
    "2004-03-16 14:03:45.357532 50531 48 21.4",  # short row: nulls
]
GOOD, BAD = 12, len(BAD_ROWS) + 1  # plus one body that is not JSON


def scrape(port: int, result: str) -> float:
    text = urllib.request.urlopen(f"http://localhost:{port}/metrics").read().decode()
    m = re.search(rf'labsense_messages_total\{{result="{result}"\}} ([0-9.]+)', text)
    return float(m.group(1)) if m else 0.0


@unittest.skipUnless(broker_up(get_settings().kafka_bootstrap_servers), "needs a Kafka broker")
class ValidityMetricTest(unittest.TestCase):
    def test_metric_counts_equal_messages_sent(self):
        servers = get_settings().kafka_bootstrap_servers
        topic = f"validity-test-{uuid.uuid4().hex[:8]}"
        admin = AdminClient({"bootstrap.servers": servers})
        new = NewTopic(topic, num_partitions=2, replication_factor=1)
        admin.create_topics([new])[topic].result(10)
        self.addCleanup(lambda: admin.delete_topics([topic]))

        producer = Producer({"bootstrap.servers": servers})
        for i in range(GOOD):
            key, value = to_message(GOOD_ROW.format(sensor=1 + i % 5))
            producer.produce(topic, key=key, value=value)
        for row in BAD_ROWS:
            key, value = to_message(row)
            producer.produce(topic, key=key, value=value)
        producer.produce(topic, key="48", value="{not json")
        producer.flush(10)

        port = 18000 + uuid.uuid4().int % 1000
        start_http_server(port)
        before = (scrape(port, "valid"), scrape(port, "invalid"))
        seen = len(consume(servers, topic, topic, idle_seconds=4))
        valid, invalid = scrape(port, "valid") - before[0], scrape(port, "invalid") - before[1]

        print(f"sent {GOOD} good + {BAD} bad = {GOOD + BAD}; consumed {seen}")
        print(f'labsense_messages_total{{result="valid"}} {valid:.0f}')
        print(f'labsense_messages_total{{result="invalid"}} {invalid:.0f}')
        self.assertEqual((seen, valid, invalid), (GOOD + BAD, GOOD, BAD))


if __name__ == "__main__":
    unittest.main()
