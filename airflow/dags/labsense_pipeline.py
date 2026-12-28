"""Scheduled pipeline: quality gate, then features, then drift check, then retrain if needed."""

from datetime import datetime
from pathlib import Path

from airflow.sdk import dag, task

DATA = Path("data")
SPLITS = DATA / "splits"
LOCATIONS = DATA / "raw" / "mote_locs.txt"


@dag(
    dag_id="labsense_pipeline",
    schedule="@daily",
    start_date=datetime(2004, 3, 1),
    catchup=False,
    tags=["labsense"],
)
def labsense_pipeline():
    @task
    def gate(ds: str) -> int:
        """Rows of the day that pass the quality gate."""
        from src.drift.report import day_lines
        from src.quality.gate import route
        from src.training.labels import to_frame

        return len(route(to_frame(day_lines(SPLITS / "stream.txt", ds)))["pass"])

    @task
    def features(passed: int, ds: str) -> int:
        """5-minute window features of the day."""
        from src.drift.report import day_lines, windows
        from src.features.windows import read_locations

        return len(windows(day_lines(SPLITS / "stream.txt", ds), read_locations(LOCATIONS)))

    @task
    def drift(window_count: int, ds: str) -> bool:
        """True when the day's windows drifted from the training windows."""
        from src.drift.detector import check_feature_drift
        from src.drift.report import day_lines, windows
        from src.features.windows import read_locations
        from src.training.labels import read_lines

        locations = read_locations(LOCATIONS)
        reference = windows(read_lines(SPLITS / "train.txt", 10**9), locations)
        current = windows(day_lines(SPLITS / "stream.txt", ds), locations)
        return check_feature_drift(reference, current).is_drifted

    @task
    def retrain(drifted: bool) -> str:
        """Retrain only when drift was found; the promotion gate runs inside the job."""
        if not drifted:
            return "skipped: no drift"
        from argparse import Namespace

        from src.drift.run_retrain import retrain as job

        job(
            Namespace(
                store=DATA / "mlflow",
                splits=SPLITS,
                locations=LOCATIONS,
                rows=100_000,
                faults=40,
            )
        )
        return "retrained"

    retrain(drift(features(gate())))


labsense_pipeline()
