"""The four pipeline steps for one day. Each writes one file named by the day and overwrites it,
so a rerun of the same day leaves the same files and rows; nothing reads the clock."""

import json
from argparse import Namespace
from pathlib import Path

from src.drift.detector import check_feature_drift
from src.drift.report import day_lines, windows
from src.drift.run_retrain import retrain
from src.features.windows import read_locations
from src.quality.gate import route
from src.training.labels import read_lines, to_frame


def _target(out: Path, step: str, day: str, suffix: str) -> Path:
    path = out / step / f"day={day}" / f"part.{suffix}"
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def gate(day: str, splits: Path, out: Path) -> int:
    """Rows of the day that pass the quality gate."""
    passed = route(to_frame(day_lines(splits / "stream.txt", day)))["pass"]
    passed.to_parquet(_target(out, "gate", day, "parquet"), index=False)
    return len(passed)


def features(day: str, splits: Path, locations: Path, out: Path) -> int:
    """5-minute window features of the day."""
    table = windows(day_lines(splits / "stream.txt", day), read_locations(locations))
    table.to_parquet(_target(out, "features", day, "parquet"), index=False)
    return len(table)


def drift(day: str, splits: Path, locations: Path, out: Path) -> bool:
    """The day's drift report; True when the windows drifted from the training windows."""
    locs = read_locations(locations)
    reference = windows(read_lines(splits / "train.txt", 10**9), locs)
    current = windows(day_lines(splits / "stream.txt", day), locs)
    result = check_feature_drift(reference, current)
    _target(out, "drift", day, "json").write_text(
        json.dumps({"drift_share": result.drift_share, "is_drifted": result.is_drifted}) + "\n"
    )
    return result.is_drifted


def retrain_if_drifted(day: str, drifted: bool, args: Namespace, out: Path) -> str:
    """Retrain once per drifted day: a marker file makes a rerun of the day skip the job."""
    if not drifted:
        return "skipped: no drift"
    marker = _target(out, "retrain", day, "done")
    if marker.exists():
        return "skipped: already retrained for this day"
    retrain(args)
    marker.write_text("done\n")
    return "retrained"
