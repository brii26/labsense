"""Scheduled pipeline: quality gate, then features, then drift check, then retrain if needed.

Every task works on the run's data interval (`ds`), never on the current time, and writes one
overwritten file per day, so a retry or a second run of the same day changes nothing.
"""

from argparse import Namespace
from datetime import datetime
from pathlib import Path

from airflow.sdk import dag, task

from src.pipeline.notify import notify_failure

DATA = Path("data")
SPLITS = DATA / "splits"
LOCATIONS = DATA / "raw" / "mote_locs.txt"
OUT = DATA / "pipeline"
RETRAIN_ARGS = Namespace(
    store=DATA / "mlflow", splits=SPLITS, locations=LOCATIONS, rows=100_000, faults=40
)


@dag(
    dag_id="labsense_pipeline",
    schedule="@daily",
    start_date=datetime(2004, 3, 1),
    catchup=False,
    tags=["labsense"],
    default_args={"on_failure_callback": notify_failure},
)
def labsense_pipeline():
    @task
    def gate(ds: str) -> int:
        from src.pipeline import steps

        return steps.gate(ds, SPLITS, OUT)

    @task
    def features(passed: int, ds: str) -> int:
        from src.pipeline import steps

        return steps.features(ds, SPLITS, LOCATIONS, OUT)

    @task
    def drift(window_count: int, ds: str) -> bool:
        from src.pipeline import steps

        return steps.drift(ds, SPLITS, LOCATIONS, OUT)

    @task
    def retrain(drifted: bool, ds: str) -> str:
        from src.pipeline import steps

        return steps.retrain_if_drifted(ds, drifted, RETRAIN_ARGS, OUT)

    retrain(drift(features(gate())))


labsense_pipeline()
