"""End-to-end live scorer test: raw Parquet -> gate -> window features -> scoring -> alerts."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

from src.ingestion.raw_store import RawWriter
from src.serving.live_scorer import LiveScorer, build_live_windows, read_raw_parquet
from src.serving.model import score
from src.streamer.publish import to_message
from src.training.tune import FIRST, fit
from tests.test_raw_store import _FakeMsg
from tests.test_tune import separable


def _locations() -> pd.DataFrame:
    return pd.DataFrame(
        {"x": [0.0, 1.0, 2.0, 3.0, 4.0, 5.0], "y": [0.0] * 6},
        index=pd.Index([1, 2, 3, 4, 5, 6], name="moteid"),
    )


class LiveScorerTest(unittest.TestCase):
    def test_raw_parquet_flows_into_features_scoring_and_idempotent_alerts(self):
        model = fit(separable(), FIRST)

        def fake_call(base: str, path: str, body: dict) -> str:
            if path == "/info":
                return json.dumps({"model_version": 7, "threshold": 0.5})
            return json.dumps(score(model, 0.5, body["windows"]))

        posted: list[dict] = []

        def fake_post(url: str, alert) -> int:
            posted.append(alert.model_dump())
            return 201

        with tempfile.TemporaryDirectory() as d:
            raw_dir = Path(d)
            writer = RawWriter(raw_dir)
            # Sensor 1 has +6 C offset relative to its 5 neighbours (sensors 2..6 at 21 C)
            rows = [
                "2004-03-16 14:01:00.0 1 1 27.0 35.0 900.0 2.6",
                "2004-03-16 14:02:00.0 2 1 27.2 35.0 900.0 2.6",
                "2004-03-16 14:01:00.0 1 2 21.0 35.0 900.0 2.6",
                "2004-03-16 14:01:00.0 1 3 21.1 35.0 900.0 2.6",
                "2004-03-16 14:01:00.0 1 4 21.0 35.0 900.0 2.6",
                "2004-03-16 14:01:00.0 1 5 20.9 35.0 900.0 2.6",
                "2004-03-16 14:01:00.0 1 6 21.0 35.0 900.0 2.6",
            ]
            for i, line in enumerate(rows):
                k, v = to_message(line)
                writer.add(_FakeMsg(k, v.encode(), offset=i))
            # Malformed body must be ignored cleanly by read_raw_parquet
            writer.add(_FakeMsg("1", b"not json", offset=99))
            writer.flush()

            decoded = read_raw_parquet(raw_dir)
            self.assertEqual(len(decoded), len(rows))
            windows = build_live_windows(raw_dir, _locations())
            self.assertEqual(len(windows), 6)

            scorer = LiveScorer(
                raw_dir,
                _locations(),
                service_url="http://127.0.0.1:3000",
                webhook_url="http://127.0.0.1:8001/alerts",
            )
            with (
                patch("src.alert_receiver.detect.call", side_effect=fake_call),
                patch("src.serving.live_scorer.post", side_effect=fake_post),
            ):
                first = scorer.step()
                second = scorer.step()

            self.assertEqual(first["windows_scored"], 6)
            self.assertEqual(first["model_version"], 7)
            self.assertEqual([a.moteid for a in first["alerts"]], [1])
            self.assertEqual(first["sent"], 1)
            self.assertEqual(len(posted), 1)

            # Idempotent: second step with no new Parquet data scores nothing
            self.assertEqual(second["windows_scored"], 0)
            self.assertEqual(second["alerts"], [])
            self.assertEqual(len(posted), 1)

            # Late reading arriving for an already-seen window triggers re-scoring of that window
            k_late, v_late = to_message("2004-03-16 14:03:00.0 3 1 27.5 35.0 900.0 2.6")
            writer.add(_FakeMsg(k_late, v_late.encode(), offset=100))
            writer.flush()
            with (
                patch("src.alert_receiver.detect.call", side_effect=fake_call),
                patch("src.serving.live_scorer.post", side_effect=fake_post),
            ):
                third = scorer.step()
            self.assertEqual(third["windows_scored"], 1)
            self.assertEqual([a.moteid for a in third["alerts"]], [1])


if __name__ == "__main__":
    unittest.main()
