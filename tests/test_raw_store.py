"""Raw store through a real broker: time partitions, as-received rows, file-age metric."""

import json
import math
import os
import re
import tempfile
import threading
import time
import unittest
import urllib.request
import uuid
from pathlib import Path

import pyarrow.parquet as pq
from prometheus_client import start_http_server

from src.ingestion import raw_store
from src.ingestion.consumer import consume
from src.ingestion.raw_store import RawWriter
from src.streamer.publish import to_message
from src.streamer.run_c07 import reconcile_raw
from tests.test_dlq import SERVERS, new_topic, send
from tests.test_kafka_order import broker_up

ROWS = [
    "2004-03-16 14:03:45.0 1 48 21.4 35.5 920 2.49",
    "2004-03-16 14:59:59.0 2 48 21.5 35.5 920 2.49",
    "2004-03-16 15:00:01.0 3 7 20.1 36.0 100 2.60",
    "2004-03-17 00:10:00.0 4 7 19.9 36.2 90 2.61",
    "2004-03-16 14:10:00.0 5 48 122.0 35.5 920 2.49",  # bad value: kept as is
    "2004-03-16 14:11:00.0 6 48 21.4",  # short row: kept as is
]


def run(testcase: unittest.TestCase, raw_dir: Path) -> tuple[list[bytes], list]:
    topic = new_topic(testcase, "raw-t")
    sent = [to_message(r) for r in ROWS] + [("48", b"\xff\xfe garbage")]
    send(topic, [(k, v.encode() if isinstance(v, str) else v) for k, v in sent])
    # the first poll waits for the group join, which can take a few seconds
    results = consume(SERVERS, topic, uuid.uuid4().hex, 6, raw=RawWriter(raw_dir))
    return [v.encode() if isinstance(v, str) else v for _, v in sent], results


@unittest.skipUnless(broker_up(SERVERS), "needs a Kafka broker")
class RawStoreTest(unittest.TestCase):
    def test_files_sit_under_date_and_hour_partitions_and_open_as_parquet(self):
        with tempfile.TemporaryDirectory() as d:
            run(self, Path(d))
            files = sorted(Path(d).rglob("*.parquet"))
            for f in files:
                print(f.relative_to(d), f"({pq.read_table(f).num_rows} rows)")
            parts = {str(f.parent.relative_to(d)) for f in files}
        event_parts = {
            "date=2004-03-16/hour=14",
            "date=2004-03-16/hour=15",
            "date=2004-03-17/hour=00",
        }
        # the garbage body has no event time, so it is filed under the time Kafka stored it
        self.assertTrue(event_parts <= parts)
        self.assertEqual(len(parts), 4)

    def test_stored_rows_equal_consumed_messages_with_bad_values_intact(self):
        with tempfile.TemporaryDirectory() as d:
            sent, results = run(self, Path(d))
            stored = [
                row for f in Path(d).rglob("*.parquet") for row in pq.read_table(f).to_pylist()
            ]
        bodies = sorted(r["raw_payload"] for r in stored)
        print(f"consumed {len(results)} messages, stored {len(stored)} rows")
        kept = [b[:40] for b in bodies if b"122.0" in b or b"garbage" in b]
        print("bad rows kept as received:", kept)
        self.assertEqual((len(stored), bodies), (len(results), sorted(sent)))

    def test_file_age_metric_is_near_zero_then_grows_during_a_pause(self):
        port = 19000 + uuid.uuid4().int % 1000

        def age() -> float:
            text = urllib.request.urlopen(f"http://localhost:{port}/metrics").read().decode()
            m = re.search(r"labsense_raw_newest_file_age_seconds ([0-9.e+-]+|NaN)", text)
            return float(m[1])

        start_http_server(port)
        topic = new_topic(self, "raw-t")
        with tempfile.TemporaryDirectory() as d:
            worker = threading.Thread(
                target=consume,
                args=(SERVERS, topic, uuid.uuid4().hex, 4),
                kwargs={"raw": RawWriter(Path(d))},
            )
            worker.start()
            flowing = []
            for i in range(20):  # one message every 0.7 s, about 14 s of flow
                # a new time each time, since a repeat of sensor and time is skipped
                key, value = to_message(ROWS[0].replace("14:03:45.0", f"14:03:{i:02d}.0"))
                send(topic, [(key, value)])
                time.sleep(0.7)
                a = age()
                if i >= 8 and a == a:  # skip the group join and the NaN before the first file
                    flowing.append(a)
            worker.join()
            time.sleep(5)
            paused = age()
        print(f"file age while data flows: max {max(flowing):.1f} s over {len(flowing)} scrapes")
        print(f"file age after a 5 s pause with no data: {paused:.1f} s")
        self.assertLess(max(flowing), 3.5)
        self.assertGreater(paused, 5)


class _FakeMsg:
    def __init__(self, key: str | None, payload: bytes, offset: int = 0):
        self._key = key.encode() if key is not None else None
        self._payload = payload
        self._offset = offset

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes:
        return self._payload

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return self._offset

    def timestamp(self) -> tuple[int, int]:
        return (1, 1_700_000_000_000)


class FreshnessAndAccountingTest(unittest.TestCase):
    def test_stale_parquet_on_disk_does_not_skew_startup_freshness(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            stale_dir = root / "date=2004-03-01" / "hour=00"
            stale_dir.mkdir(parents=True)
            stale = stale_dir / "part-stale.parquet"
            stale.write_bytes(b"old")
            old_ts = time.time() - 3600
            os.utime(stale, (old_ts, old_ts))

            writer = RawWriter(root)
            self.assertTrue(math.isnan(raw_store._newest_file_age()))

            key, body = to_message(ROWS[0])
            writer.add(_FakeMsg(key, body.encode(), offset=1))
            writer.flush()
            self.assertLess(raw_store._newest_file_age(), 2.0)

            raw_store._last_flush_time = time.time() - 400
            self.assertGreater(raw_store._newest_file_age(), 300)

    def test_writer_reconciles_written_and_deduplicated_messages(self):
        with tempfile.TemporaryDirectory() as d:
            writer = RawWriter(Path(d))
            msgs = [to_message(r) for r in ROWS[:3]]
            for i, (k, v) in enumerate(msgs):
                self.assertTrue(writer.add(_FakeMsg(k, v.encode(), offset=i)))
            # Duplicate sensor+timestamp skipped and counted
            self.assertFalse(writer.add(_FakeMsg(msgs[0][0], msgs[0][1].encode(), offset=10)))
            self.assertFalse(writer.add(_FakeMsg(msgs[1][0], msgs[1][1].encode(), offset=11)))
            # Malformed body still stored as received
            self.assertTrue(writer.add(_FakeMsg("48", b"{bad json", offset=12)))
            writer.flush()

            stats = writer.stats()
            self.assertEqual(stats, {"written": 4, "deduped": 2, "buffered": 0})
            self.assertEqual(stats["written"] + stats["deduped"], 6)

    def test_c07_raw_reconciliation_matches_valid_epochs_and_dedupes(self):
        with tempfile.TemporaryDirectory() as d:
            writer = RawWriter(Path(d))
            valid_epochs: set[int] = set()
            for i in range(20):
                k, v = to_message(ROWS[0].replace("14:03:45.0", f"14:03:{i:02d}.0"))
                epoch = 9_000_000 + i
                body = json.loads(v) | {"epoch": epoch}
                writer.add(_FakeMsg(k, json.dumps(body).encode(), offset=i))
                valid_epochs.add(epoch)
            writer.flush()

            rec = reconcile_raw(Path(d), valid_epochs, deduped=0)
            self.assertEqual(rec["written_valid"], 20)
            self.assertEqual(rec["unexplained"], 0)
            self.assertEqual(rec["valid_ratio"], 1.0)

            # Missing 2 valid messages out of 20 -> 90% (< 95%), unexplained == 2
            extra = valid_epochs | {9_000_998, 9_000_999}
            rec_gap = reconcile_raw(Path(d), extra, deduped=0)
            self.assertEqual(rec_gap["unexplained"], 2)
            self.assertLess(rec_gap["valid_ratio"], 0.95)


if __name__ == "__main__":
    unittest.main()
