"""Feast offline Parquet -> apply -> materialize -> online feature lookup round-trip test."""

import tempfile
import unittest
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd
from feast import Entity, FeatureStore, FeatureView, Field, FileSource, ValueType
from feast.types import Float64, Int64

from src.features.materialize import fetch_online_features, write_offline_features
from src.features.windows import add_more_features, add_temp_diff_nb, aggregate, nearest
from src.quality.gate import COLUMNS
from src.training.train import FEATURES


class FeastRoundTripTest(unittest.TestCase):
    def test_offline_parquet_materializes_and_serves_identical_online_columns(self):
        now = datetime.now(UTC).replace(second=0, microsecond=0)
        t0 = (now - timedelta(minutes=15)).strftime("%Y-%m-%d %H:%M:%S")
        t1 = (now - timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S")
        rows = [
            (1, t0, 1, 21.0, 35.0, 900.0, 2.6),
            (2, t0, 1, 20.0, 35.0, 900.0, 2.6),
            (1, t1, 2, 26.0, 36.0, 910.0, 2.5),
            (2, t1, 2, 20.0, 35.0, 900.0, 2.6),
        ]
        df = pd.DataFrame(rows, columns=COLUMNS)
        xy = pd.DataFrame({"x": [0.0, 1.0], "y": [0.0, 0.0]}, index=pd.Index([1, 2], name="moteid"))
        table = add_temp_diff_nb(add_more_features(aggregate(df), df), nearest(xy, k=1))

        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            parquet_path = write_offline_features(table, root / "windows.parquet")
            repo = root / "feast_repo"
            repo.mkdir()
            (repo / "feature_store.yaml").write_text(
                "project: labsense_test\n"
                "provider: local\n"
                f"registry: {root / 'registry.db'}\n"
                "online_store:\n"
                "  type: sqlite\n"
                f"  path: {root / 'online.db'}\n"
                "offline_store:\n"
                "  type: file\n"
                "entity_key_serialization_version: 3\n"
            )
            store = FeatureStore(repo_path=str(repo))
            ent = Entity(name="moteid", join_keys=["moteid"], value_type=ValueType.INT64)
            src = FileSource(path=str(parquet_path), timestamp_field="window_start")
            fv = FeatureView(
                name="window_5min",
                entities=[ent],
                ttl=timedelta(days=1),
                schema=[
                    Field(name="n_readings", dtype=Int64),
                    *[Field(name=f, dtype=Float64) for f in FEATURES if f != "n_readings"],
                ],
                source=src,
            )
            store.apply([ent, fv])
            store.materialize(now - timedelta(hours=1), now + timedelta(minutes=5))

            online = fetch_online_features(store, [1, 2])
            self.assertEqual([r["moteid"] for r in online], [1, 2])
            for row in online:
                self.assertEqual(set(row.keys()), {"moteid", *FEATURES})
            self.assertAlmostEqual(online[0]["temp_diff_nb"], 6.0)
            self.assertAlmostEqual(online[1]["temp_diff_nb"], -6.0)


if __name__ == "__main__":
    unittest.main()
