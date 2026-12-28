"""A late message lands in the window of its event time, not the window of its arrival."""

import tempfile
import unittest
import uuid
from pathlib import Path

import pandas as pd

from src.features.windows import aggregate
from src.ingestion.consumer import consume
from src.ingestion.raw_store import RawWriter
from src.streamer.publish import to_message
from tests.test_dedup import stored_rows
from tests.test_dlq import SERVERS, new_topic, send
from tests.test_kafka_order import broker_up

ON_TIME = [
    "2004-03-16 14:01:00.0 1 10 21.0 35.0 900 2.6",
    "2004-03-16 14:12:00.0 2 10 22.0 36.0 900 2.6",
]
LATE = "2004-03-16 14:02:00.0 3 10 23.0 35.0 900 2.6"  # sent last, belongs to the 14:00 window


def table(raw_dir: Path) -> pd.DataFrame:
    rows = stored_rows(raw_dir)
    out = aggregate(rows)[["window_start", "n_readings", "temperature_mean"]]
    return out.sort_values("window_start").reset_index(drop=True)


@unittest.skipUnless(broker_up(SERVERS), "needs a Kafka broker")
class LateMessageTest(unittest.TestCase):
    def test_late_reading_joins_the_window_of_its_event_time(self):
        topic = new_topic(self, "late-t")
        with tempfile.TemporaryDirectory() as d:
            writer = RawWriter(Path(d))
            send(topic, [(k, v.encode()) for k, v in map(to_message, ON_TIME)])
            consume(SERVERS, topic, uuid.uuid4().hex, 6, raw=writer)
            before = table(Path(d))
            send(topic, [(k, v.encode()) for k, v in [to_message(LATE)]])
            consume(SERVERS, topic, uuid.uuid4().hex, 6, raw=writer)
            after = table(Path(d))
            parts = sorted(p.parent.name for p in Path(d).rglob("*.parquet"))
        print("window table before the late message:\n" + before.to_string(index=False))
        print("window table after the late message:\n" + after.to_string(index=False))
        self.assertEqual(list(before["n_readings"]), [1, 1])
        self.assertEqual(list(after["n_readings"]), [2, 1])
        self.assertAlmostEqual(after.loc[0, "temperature_mean"], 22.0)
        self.assertEqual(len(after), 2, "no window may appear at the arrival time")
        self.assertEqual(set(parts), {"hour=14"})


if __name__ == "__main__":
    unittest.main()
