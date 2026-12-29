"""Check one day for drift and start the retrain job only if the gate allows it."""

import argparse
import logging
import sys
from datetime import datetime
from pathlib import Path

import mlflow
from mlflow import MlflowClient

from src.drift.detector import check_feature_drift
from src.drift.gate import evaluate_and_promote, should_retrain
from src.drift.report import day_lines, windows
from src.features.windows import fit_sensor_baselines, nearest, read_locations
from src.serving.client import call
from src.training.labels import read_lines
from src.training.registry import register
from src.training.track import EXPERIMENT, SEEDS, log_run, use_store
from src.training.train import clean_window_table, data_version, window_table
from src.training.tune import MIN_RECALL, tune_model

log = logging.getLogger(__name__)


def last_retrain_ts(store: Path | str | None) -> datetime | None:
    """The newest data time tagged on a retrain run, None when there was none."""
    use_store(store)
    runs = mlflow.search_runs(
        experiment_names=[EXPERIMENT], filter_string="run_name = 'retrain'", output_format="list"
    )
    stamps = [r.data.tags["data_time"] for r in runs if "data_time" in r.data.tags]
    return max(map(datetime.fromisoformat, stamps)) if stamps else None


def build_retrain_tables(
    train_lines: list[str],
    validation_lines: list[str],
    canary_lines: list[str],
    recent_lines: list[str] | None,
    neighbours: dict[int, list[int]],
    faults: int,
    seeds: dict[str, int] = SEEDS,
) -> tuple[dict, dict[str, str], dict[int, float]]:
    """Build retrain tables combining training data with recent gated stream rows and baselines."""
    base_baselines = fit_sensor_baselines(clean_window_table(train_lines, neighbours))
    recent = list(recent_lines) if recent_lines else []
    recent_baselines = (
        fit_sensor_baselines(clean_window_table(recent, neighbours)) if recent else {}
    )
    # Prefer fresh baselines from recent clean stream rows, falling back to train baselines
    baselines = base_baselines | recent_baselines
    combined_train = train_lines + recent
    split_lines = {
        "train": combined_train,
        "validation": validation_lines,
        "canary": canary_lines,
    }
    tables = {
        name: window_table(
            split_lines[name], seeds[name], faults, neighbours, sensor_baselines=baselines
        )
        for name in seeds
    }
    versions = {name: data_version(split_lines[name]) for name in seeds}
    return tables, versions, baselines


def retrain(
    a: argparse.Namespace,
    data_time: datetime | None = None,
    recent_lines: list[str] | None = None,
) -> int:
    """Fit a tuned challenger on training plus recent gated data, register, and run the F1 gate.

    `data_time` is tagged on the run so the cooldown check can find it again.
    """
    use_store(a.store)
    near = nearest(read_locations(a.locations))
    train_lines = read_lines(a.splits / "train.txt", a.rows)
    valid_lines = read_lines(a.splits / "validation.txt", a.rows)
    canary_lines = read_lines(a.splits / "canary.txt", a.rows)
    tables, versions, baselines = build_retrain_tables(
        train_lines, valid_lines, canary_lines, recent_lines, near, a.faults
    )
    trials = int(getattr(a, "trials", 10))
    best_params, _best_valid, _study = tune_model(
        tables["train"], tables["validation"], n_trials=trials, min_recall=MIN_RECALL
    )
    run_id = log_run("retrain", best_params, tables, versions, sensor_baselines=baselines)
    if data_time is not None:
        MlflowClient().set_tag(run_id, "data_time", data_time.isoformat())
    version = register(run_id)
    print(f"retrain job finished: version {version}")
    promoted, why = evaluate_and_promote(version)
    print(why)
    service = getattr(a, "service", None)
    if promoted and service:
        try:
            call(service, "/reload-model", {})
        except OSError as e:
            log.warning("service %s reload skipped: %s", service, e)
    return version


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--day", required=True, help="the 24 hours to check, as YYYY-MM-DD")
    p.add_argument("--last-retrain", type=datetime.fromisoformat, help="data time, ISO format")
    p.add_argument("--cooldown-hours", type=float, default=4.0)
    p.add_argument("--reference", type=Path, default=Path("data/splits/train.txt"))
    p.add_argument("--current", type=Path, default=Path("data/splits/stream.txt"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--store", default=None, help="MLflow tracking URI or local folder")
    p.add_argument("--splits", type=Path, default=Path("data/splits"))
    p.add_argument("--rows", type=int, default=100_000, help="rows read from each split")
    p.add_argument("--faults", type=int, default=40)
    p.add_argument("--trials", type=int, default=10)
    p.add_argument("--service", default=None, help="optional BentoML URL to call /reload-model")
    a = p.parse_args()
    locations = read_locations(a.locations)
    reference = windows(read_lines(a.reference, 10**9), locations)
    recent = day_lines(a.current, a.day)
    current = windows(recent, locations)
    result = check_feature_drift(reference, current)
    now = current["window_start"].max().to_pydatetime()
    go, why = should_retrain(result, a.last_retrain, now, a.cooldown_hours)
    print(f"{a.day}: drift share {result.drift_share:.2f}; data time {now}")
    print(why)
    if go:
        print("RETRAIN JOB STARTED")
        retrain(a, now, recent_lines=recent)
    else:
        print("RETRAIN JOB NOT STARTED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
