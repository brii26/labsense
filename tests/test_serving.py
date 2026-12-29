import os
import tempfile
import unittest
from pathlib import Path

from src.serving import service as serving_service
from src.serving.model import load_production, score
from src.training.registry import promote, register
from src.training.track import log_run, use_store
from src.training.train import FEATURES
from src.training.tune import FIRST
from tests.test_tune import separable

VERSIONS = {"train": "a", "validation": "b", "canary": "c"}


def window(temperature: float, sensor: int) -> dict:
    return {f: 0.0 for f in FEATURES} | {"temp_diff_nb": temperature, "moteid": sensor}


class ServingTest(unittest.TestCase):
    def test_the_production_version_is_the_one_loaded_and_scores_are_per_sensor(self):
        table = separable()
        with tempfile.TemporaryDirectory() as d:
            use_store(Path(d))
            tables = {"train": table, "validation": table, "canary": table}
            run = log_run("m", FIRST, tables, VERSIONS)
            register(run)  # version 1, candidate only
            second = register(run)
            promote(second)
            model, version, threshold = load_production()
            answers = score(model, threshold, [window(0.5, 3), window(5.0, 9)])
        self.assertEqual(version, second)
        self.assertEqual(threshold, 0.5)
        self.assertEqual([a["moteid"] for a in answers], [3, 9])
        self.assertEqual([a["is_fault"] for a in answers], [False, True])
        self.assertTrue(all(0.0 <= a["fault_score"] <= 1.0 for a in answers))
        print(answers)

    def test_detector_health_reload_model_and_fault_score_gauge(self):
        table = separable()
        old_env = os.environ.get("LABSENSE_MLFLOW_STORE")
        with tempfile.TemporaryDirectory() as d:
            os.environ["LABSENSE_MLFLOW_STORE"] = d
            try:
                use_store(Path(d))
                tables = {"train": table, "validation": table, "canary": table}
                v1 = register(log_run("v1", FIRST, tables, VERSIONS))
                promote(v1)

                det = serving_service.Detector()
                self.assertEqual(det.health()["status"], "ok")
                self.assertEqual(det.health()["model_version"], v1)

                # Non-probe prediction updates labsense_sensor_fault_score gauge
                ans = det.predict([window(0.5, 12), window(5.0, 13)], probe=False)
                self.assertFalse(ans[0]["is_fault"])
                self.assertTrue(ans[1]["is_fault"])
                s12 = serving_service.FAULT_SCORE.labels(moteid="12")._value.get()
                s13 = serving_service.FAULT_SCORE.labels(moteid="13")._value.get()
                self.assertLess(s12, 0.5)
                self.assertGreaterEqual(s13, 0.5)

                # Probe prediction must NOT overwrite the fault_score gauge
                det.predict([window(5.0, 12)], probe=True)
                self.assertAlmostEqual(
                    serving_service.FAULT_SCORE.labels(moteid="12")._value.get(), s12
                )

                # Promote v2 with threshold and sensor baselines and reload without restart
                v2 = register(
                    log_run(
                        "v2",
                        FIRST | {"threshold": 0.6},
                        tables,
                        VERSIONS,
                        sensor_baselines={25: 3.5},
                    )
                )
                promote(v2)
                reloaded = det.reload_model()
                self.assertTrue(reloaded["reloaded"])
                self.assertEqual(reloaded["model_version"], v2)
                self.assertEqual(reloaded["threshold"], 0.6)
                self.assertEqual(det.info()["model_version"], v2)
                self.assertEqual(det.info()["sensor_baselines"], {"25": 3.5})
            finally:
                if old_env is None:
                    os.environ.pop("LABSENSE_MLFLOW_STORE", None)
                else:
                    os.environ["LABSENSE_MLFLOW_STORE"] = old_env


if __name__ == "__main__":
    unittest.main()
