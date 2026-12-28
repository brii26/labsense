"""Interleaved sensors go through a real broker; each sensor must come back in order."""

import json
import time
import unittest
import uuid

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from src.config import get_settings
from src.streamer.publish import to_message

SENSORS = [1, 7, 13, 21, 33, 48]
PER_SENSOR = 40


def broker_up(servers: str) -> bool:
    try:
        AdminClient({"bootstrap.servers": servers}).list_topics(timeout=3)
        return True
    except Exception:
        return False


@unittest.skipUnless(broker_up(get_settings().kafka_bootstrap_servers), "needs a Kafka broker")
class OrderTest(unittest.TestCase):
    def test_each_sensor_is_read_back_in_order_from_one_partition(self):
        servers = get_settings().kafka_bootstrap_servers
        topic = f"order-test-{uuid.uuid4().hex[:8]}"
        admin = AdminClient({"bootstrap.servers": servers})
        new = NewTopic(topic, num_partitions=6, replication_factor=1)
        admin.create_topics([new])[topic].result(10)
        self.addCleanup(lambda: admin.delete_topics([topic]))

        producer = Producer({"bootstrap.servers": servers})
        for i in range(PER_SENSOR):  # sensors interleaved: 1, 7, 13, ... then 1, 7, 13, ... again
            for s in SENSORS:
                row = f"2004-03-16 14:{i // 60:02d}:{i % 60:02d}.0 {i} {s} 20.0 40.0 45.0 2.7"
                key, value = to_message(row)
                producer.produce(topic, key=key, value=value)
        producer.flush(10)

        consumer = Consumer(
            {
                "bootstrap.servers": servers,
                "group.id": topic,
                "auto.offset.reset": "earliest",
            }
        )
        consumer.subscribe([topic])
        got: dict[str, list[tuple[int, str]]] = {}
        deadline = time.time() + 30
        while sum(map(len, got.values())) < PER_SENSOR * len(SENSORS) and time.time() < deadline:
            msg = consumer.poll(1.0)
            if msg is not None and not msg.error():
                got.setdefault(msg.key().decode(), []).append(
                    (msg.partition(), json.loads(msg.value())["timestamp"])
                )
        consumer.close()

        self.assertEqual(sorted(got), sorted(str(s) for s in SENSORS))
        for sensor, items in got.items():
            stamps = [t for _, t in items]
            self.assertEqual(len(items), PER_SENSOR, sensor)
            self.assertEqual(stamps, sorted(stamps), f"sensor {sensor} out of order")
            self.assertEqual(len({p for p, _ in items}), 1, f"sensor {sensor} spans partitions")
            print(f"sensor {sensor}: {len(items)} messages, partition {items[0][0]}, in order")


if __name__ == "__main__":
    unittest.main()
