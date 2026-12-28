"""Check one day for drift and start the retrain job only if the gate allows it."""

import argparse
import sys
from datetime import datetime
from pathlib import Path

from src.drift.detector import check_feature_drift
from src.drift.gate import evaluate_and_promote, should_retrain
from src.drift.report import day_lines, windows
from src.features.windows import nearest, read_locations
from src.training.labels import read_lines
from src.training.registry import register
from src.training.track import SEEDS, log_run, use_store
from src.training.train import data_version, window_table
from src.training.tune import FIRST


def retrain(a: argparse.Namespace) -> int:
    """The retrain job: fit on the splits, log the run, register it, then ask the F1 gate."""
    use_store(a.store)
    near = nearest(read_locations(a.locations))
    lines = {n: read_lines(a.splits / f"{n}.txt", a.rows) for n in SEEDS}
    tables = {n: window_table(lines[n], SEEDS[n], a.faults, near) for n in SEEDS}
    versions = {n: data_version(lines[n]) for n in SEEDS}
    version = register(log_run("retrain", FIRST, tables, versions))
    print(f"retrain job finished: version {version}")
    print(evaluate_and_promote(version)[1])
    return version


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--day", required=True, help="the 24 hours to check, as YYYY-MM-DD")
    p.add_argument("--last-retrain", type=datetime.fromisoformat, help="data time, ISO format")
    p.add_argument("--cooldown-hours", type=float, default=4.0)
    p.add_argument("--reference", type=Path, default=Path("data/splits/train.txt"))
    p.add_argument("--current", type=Path, default=Path("data/splits/stream.txt"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--store", type=Path, default=Path("data/mlflow"))
    p.add_argument("--splits", type=Path, default=Path("data/splits"))
    p.add_argument("--rows", type=int, default=100_000, help="rows read from each split")
    p.add_argument("--faults", type=int, default=40)
    a = p.parse_args()
    locations = read_locations(a.locations)
    reference = windows(read_lines(a.reference, 10**9), locations)
    current = windows(day_lines(a.current, a.day), locations)
    result = check_feature_drift(reference, current)
    now = current["window_start"].max().to_pydatetime()
    go, why = should_retrain(result, a.last_retrain, now, a.cooldown_hours)
    print(f"{a.day}: drift share {result.drift_share:.2f}; data time {now}")
    print(why)
    if go:
        print("RETRAIN JOB STARTED")
        retrain(a)
    else:
        print("RETRAIN JOB NOT STARTED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
