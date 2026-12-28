"""The Airflow DAG parses and runs gate, features, drift, retrain in that order."""

import os
import unittest
from pathlib import Path

os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")

from airflow.models import DagBag  # noqa: E402

DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"


class DagTest(unittest.TestCase):
    def test_four_steps_in_order(self):
        bag = DagBag(dag_folder=str(DAGS))
        self.assertEqual(bag.import_errors, {})
        dag = bag.dags["labsense_pipeline"]
        order = [t.task_id for t in dag.topological_sort()]
        self.assertEqual(order, ["gate", "features", "drift", "retrain"])


if __name__ == "__main__":
    unittest.main()
