"""The four pipeline steps for one day. Each writes one file named by the day and overwrites it,
so a rerun of the same day leaves the same files and rows; nothing reads the clock."""

import json
import os
from argparse import Namespace
from datetime import datetime, timedelta
from pathlib import Path

from src.drift.detector import DriftResult, check_feature_drift
from src.drift.gate import should_retrain
from src.drift.report import day_lines, windows
from src.drift.run_retrain import last_retrain_ts, retrain
from src.features.windows import read_locations
from src.quality.gate import export_slis, route
from src.training.labels import read_lines, to_frame


def _fail_if_forced(step: str) -> None:
    """Test switch for the failure case: LABSENSE_FAIL_TASK=<step> makes that step raise."""
    if os.environ.get("LABSENSE_FAIL_TASK") == step:
        raise RuntimeError(f"forced failure in {step}")


def _target(out: Path, step: str, day: str, suffix: str) -> Path:
    path = out / step / f"day={day}" / f"part.{suffix}"
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def gate(day: str, splits: Path, out: Path) -> int:
    """Rows of the day that pass the quality gate."""
    _fail_if_forced("gate")
    routed = route(to_frame(day_lines(splits / "stream.txt", day)))
    export_slis(routed)
    passed = routed["pass"]
    passed.to_parquet(_target(out, "gate", day, "parquet"), index=False)
    return len(passed)


def features(day: str, splits: Path, locations: Path, out: Path) -> int:
    """5-minute window features of the day."""
    _fail_if_forced("features")
    table = windows(day_lines(splits / "stream.txt", day), read_locations(locations))
    table.to_parquet(_target(out, "features", day, "parquet"), index=False)
    return len(table)


def drift(day: str, splits: Path, locations: Path, out: Path) -> dict:
    """The day's drift report: the share of drifted features and whether that is drift."""
    _fail_if_forced("drift")
    locs = read_locations(locations)
    reference = windows(read_lines(splits / "train.txt", 10**9), locs)
    current = windows(day_lines(splits / "stream.txt", day), locs)
    result = check_feature_drift(reference, current)
    report = {"drift_share": result.drift_share, "is_drifted": result.is_drifted}
    _target(out, "drift", day, "json").write_text(json.dumps(report) + "\n")
    return report


def retrain_if_drifted(day: str, report: dict, args: Namespace) -> str:
    """Retrain through the 352 gate. The run is tagged with the day's end, so a rerun of the
    same day (and any day within the gap) finds it and skips: the registry is the only state."""
    _fail_if_forced("retrain")
    result = DriftResult(report["drift_share"], report["is_drifted"], {}, {}, [])
    day_end = datetime.fromisoformat(day) + timedelta(days=1)
    go, why = should_retrain(result, last_retrain_ts(args.store), day_end)
    if go:
        recent = day_lines(args.splits / "stream.txt", day)
        retrain(args, day_end, recent_lines=recent)
    return why
