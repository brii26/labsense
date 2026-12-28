"""Replaying one batch twice must not add rows to the raw store or to the window features."""

import json
import tempfile
import unittest
import uuid
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from src.features.windows import add_more_features, aggregate
from src.ingestion.consumer import consume
from src.ingestion.raw_store import RawWriter
from src.quality.gate import COLUMNS
from src.streamer.publish import to_message
from tests.test_dlq import SERVERS, new_topic, send
from tests.test_kafka_order import broker_up

BATCH = [
    "2004-03-16 14:01:00.0 1 10 21.0 35.0 900 2.6",
    "2004-03-16 14:02:00.0 2 10 22.0 36.0 900 2.6",
    "2004-03-16 14:03:00.0 3 11 20.0 34.0 900 2.6",
    "2004-03-16 14:07:00.0 4 11 23.0 37.0 900 2.6",
]


def stored_rows(raw_dir: Path) -> pd.DataFrame:
    bodies = [
        json.loads(p)
        for f in raw_dir.rglob("*.parquet")
        for p in pq.read_table(f).column("raw_payload").to_pylist()
    ]
    return pd.DataFrame(bodies, columns=COLUMNS)


def feature_rows(readings: pd.DataFrame) -> int:
    return len(add_more_features(aggregate(readings), readings))


@unittest.skipUnless(broker_up(SERVERS), "needs a Kafka broker")
class ReplayTwiceTest(unittest.TestCase):
    def test_second_replay_adds_no_rows_to_storage_or_features(self):
        topic = new_topic(self, "dedup-t")
        messages = [(k, v.encode()) for k, v in (to_message(r) for r in BATCH)]
        with tempfile.TemporaryDirectory() as d:
            writer = RawWriter(Path(d))
            send(topic, messages)
            consume(SERVERS, topic, uuid.uuid4().hex, 6, raw=writer)
            before = (len(stored_rows(Path(d))), feature_rows(stored_rows(Path(d))))
            send(topic, messages)
            consume(SERVERS, topic, uuid.uuid4().hex, 6, raw=writer)
            after = (len(stored_rows(Path(d))), feature_rows(stored_rows(Path(d))))
        print(f"after one replay:  storage {before[0]} rows, features {before[1]} rows")
        print(f"after two replays: storage {after[0]} rows, features {after[1]} rows")
        # sensor 10 has one window, sensor 11 has two
        self.assertEqual(before, (4, 3))
        self.assertEqual(before, after)

    def test_the_feature_builder_alone_ignores_repeated_readings(self):
        once = pd.DataFrame(
            [(1, "2004-03-16 14:01:00", 1, 21.0, 35.0, 900.0, 2.6)] * 1, columns=COLUMNS
        )
        twice = pd.concat([once, once], ignore_index=True)
        self.assertEqual(aggregate(twice).loc[0, "n_readings"], 1)


if __name__ == "__main__":
    unittest.main()
