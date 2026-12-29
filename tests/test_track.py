import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import mlflow

from src.training.track import EXPERIMENT, default_store, log_run, use_store
from src.training.tune import FIRST
from tests.test_tune import separable


class TrackTest(unittest.TestCase):
    def test_a_run_holds_params_features_data_versions_and_f1(self):
        table = separable()
        with tempfile.TemporaryDirectory() as d:
            use_store(Path(d))
            versions = {"train": "v-train", "validation": "v-valid", "canary": "v-canary"}
            tables = {"train": table, "validation": table, "canary": table}
            log_run("first", FIRST, tables, versions)
            run = mlflow.search_runs(experiment_names=[EXPERIMENT], output_format="list")[0]
        self.assertEqual(run.data.params["max_depth"], "4")
        self.assertIn("temp_diff_nb", run.data.params["features"])
        self.assertNotIn("temperature_mean", run.data.params["features"])
        self.assertEqual(run.data.params["data_version_canary"], "v-canary")
        self.assertEqual(run.data.metrics["f1_canary"], 1.0)

    def test_default_store_and_remote_tracking_uri(self):
        with patch.dict(
            os.environ,
            {"MLFLOW_TRACKING_URI": "http://mlflow:5000"},
            clear=False,
        ):
            os.environ.pop("LABSENSE_MLFLOW_STORE", None)
            self.assertEqual(default_store(), "http://mlflow:5000")
            with (
                patch("src.training.track.mlflow.set_tracking_uri") as mock_uri,
                patch("src.training.track.mlflow.get_experiment_by_name", return_value=object()),
                patch("src.training.track.mlflow.set_experiment") as mock_exp,
            ):
                use_store()
            mock_uri.assert_called_once_with("http://mlflow:5000")
            mock_exp.assert_called_once_with(EXPERIMENT)


if __name__ == "__main__":
    unittest.main()
