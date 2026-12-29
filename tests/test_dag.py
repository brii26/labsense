"""The Airflow DAG parses and runs gate, features, drift, retrain in that order."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pyarrow.parquet as pq

os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")

from airflow.models import DagBag  # noqa: E402

from src.ingestion.raw_store import SCHEMA  # noqa: E402
from src.pipeline import steps  # noqa: E402
from src.pipeline.notify import notify_failure  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"


class DagTest(unittest.TestCase):
    def test_four_steps_in_order(self):
        bag = DagBag(dag_folder=str(DAGS))
        self.assertEqual(bag.import_errors, {})
        dag = bag.dags["labsense_pipeline"]
        order = [t.task_id for t in dag.topological_sort()]
        self.assertEqual(order, ["gate", "features", "drift", "retrain"])
        self.assertGreaterEqual(dag.default_args.get("retries", 0), 1)
        self.assertIs(dag.default_args.get("on_failure_callback"), notify_failure)

    def test_gate_and_features_read_live_raw_parquet_and_persist_quarantine(self):
        day = "2004-03-21"
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            raw_part = root / "raw" / f"date={day}" / "hour=10"
            raw_part.mkdir(parents=True)
            payloads = [
                json.dumps(
                    {
                        "moteid": 1,
                        "timestamp": f"{day}T10:00:00",
                        "epoch": 1,
                        "temperature": 21.0,
                        "humidity": 40.0,
                        "light": 100.0,
                        "voltage": 2.6,
                    }
                ).encode(),
                json.dumps(
                    {
                        "moteid": 2,
                        "timestamp": f"{day}T10:00:00",
                        "epoch": 1,
                        "temperature": 20.0,
                        "humidity": 40.0,
                        "light": 100.0,
                        "voltage": 2.6,
                    }
                ).encode(),
                json.dumps(
                    {
                        "moteid": 99,
                        "timestamp": f"{day}T10:00:00",
                        "epoch": 2,
                        "temperature": 21.0,
                        "humidity": 40.0,
                        "light": 100.0,
                        "voltage": 2.6,
                    }
                ).encode(),
            ]
            pq.write_table(
                pa.table(
                    {
                        "key": [b"1", b"2", b"99"],
                        "raw_payload": payloads,
                        "kafka_partition": [0, 1, 2],
                        "kafka_offset": [0, 1, 2],
                        "kafka_timestamp_ms": [0, 0, 0],
                    },
                    schema=SCHEMA,
                ),
                raw_part / "part-test.parquet",
            )
            locs = root / "mote_locs.txt"
            locs.write_text("1 0.0 0.0\n2 1.0 0.0\n")
            splits = root / "splits"
            splits.mkdir()
            out = root / "out"

            mock_conn = MagicMock()
            mock_cm = MagicMock()
            mock_cm.__enter__.return_value = mock_conn
            with patch("src.pipeline.steps.psycopg.connect", return_value=mock_cm):
                passed = steps.gate(
                    day, splits, out, dsn="postgresql://test", raw_dir=root / "raw"
                )

            self.assertEqual(passed, 2)
            # First statement deletes previous quarantine rows for this day; second inserts 1 row
            sqls = [call.args[0] for call in mock_conn.execute.call_args_list]
            self.assertTrue(any("DELETE FROM quarantine" in s for s in sqls))
            self.assertTrue(any("INSERT INTO quarantine" in s for s in sqls))

            windows_count = steps.features(day, splits, locs, out, raw_dir=root / "raw")
            self.assertEqual(windows_count, 2)
            feat_df = pq.read_table(out / "features" / f"day={day}" / "part.parquet").to_pandas()
            self.assertEqual(set(feat_df["moteid"].tolist()), {1, 2})


if __name__ == "__main__":
    unittest.main()
