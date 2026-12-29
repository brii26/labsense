"""Scheduled pipeline: quality gate, then features, then drift check, then retrain if needed.

Every task works on the run's data interval (`ds`), never on the current time, and writes one
overwritten file per day, so a retry or a second run of the same day changes nothing.
"""

import os
from argparse import Namespace
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task

from src.config import get_settings
from src.pipeline.notify import notify_failure
from src.training.track import default_store

DATA = Path(get_settings().data_dir)
SPLITS = DATA / "splits"
LOCATIONS = DATA / "raw" / "mote_locs.txt"
RAW_DIR = Path(os.environ.get("LABSENSE_RAW_DIR", DATA / "raw"))
DEFAULT_FEAST_REPO = Path(__file__).resolve().parents[2] / "feast_repo"
FEAST_REPO = Path(os.environ.get("LABSENSE_FEAST_REPO", DEFAULT_FEAST_REPO))
OUT = DATA / "pipeline"
RETRAIN_ARGS = Namespace(
    store=default_store(),
    splits=SPLITS,
    locations=LOCATIONS,
    rows=100_000,
    faults=40,
    service=os.environ.get("LABSENSE_SERVING_URL") or None,
)


@dag(
    dag_id="labsense_pipeline",
    schedule="@daily",
    start_date=datetime(2004, 3, 1),
    catchup=False,
    tags=["labsense"],
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "on_failure_callback": notify_failure,
    },
)
def labsense_pipeline():
    @task
    def gate(ds: str) -> int:
        from src.pipeline import steps

        dsn = None if os.environ.get("LABSENSE_SKIP_QUARANTINE_DB") else get_settings().postgres_dsn
        return steps.gate(ds, SPLITS, OUT, dsn=dsn, raw_dir=RAW_DIR)

    @task
    def features(passed: int, ds: str) -> int:
        from src.pipeline import steps

        repo = FEAST_REPO if FEAST_REPO.exists() else None
        return steps.features(ds, SPLITS, LOCATIONS, OUT, raw_dir=RAW_DIR, feast_repo=repo)

    @task
    def drift(window_count: int, ds: str) -> dict:
        from src.pipeline import steps

        return steps.drift(ds, SPLITS, LOCATIONS, OUT, raw_dir=RAW_DIR)

    @task
    def retrain(report: dict, ds: str) -> str:
        from src.pipeline import steps

        return steps.retrain_if_drifted(ds, report, RETRAIN_ARGS, raw_dir=RAW_DIR)

    retrain(drift(features(gate())))


labsense_pipeline()
