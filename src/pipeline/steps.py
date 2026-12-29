"""The four pipeline steps for one day. Each writes one file named by the day and overwrites it,
so a rerun of the same day leaves the same files and rows; nothing reads the clock."""

import json
import os
from argparse import Namespace
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import psycopg

from src.drift.detector import DriftResult, check_feature_drift
from src.drift.gate import should_retrain
from src.drift.report import day_lines, windows
from src.drift.run_retrain import last_retrain_ts, retrain
from src.features.materialize import materialize_features, write_offline_features
from src.features.windows import (
    add_more_features,
    add_temp_diff_nb,
    aggregate,
    nearest,
    read_locations,
)
from src.quality.gate import export_slis, route, write_quarantine
from src.serving.live_scorer import read_raw_parquet
from src.training.labels import read_lines, to_frame


def _fail_if_forced(step: str) -> None:
    """Test switch for the failure case: LABSENSE_FAIL_TASK=<step> makes that step raise."""
    if os.environ.get("LABSENSE_FAIL_TASK") == step:
        raise RuntimeError(f"forced failure in {step}")


def _target(out: Path, step: str, day: str, suffix: str) -> Path:
    path = out / step / f"day={day}" / f"part.{suffix}"
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def load_day_frame(day: str, splits: Path, raw_dir: Path | None = None) -> pd.DataFrame:
    """Read one day from live ingested raw Parquet when present, else from splits/stream.txt."""
    if raw_dir is not None:
        part_dir = Path(raw_dir) / f"date={day}"
        if part_dir.exists() and any(part_dir.rglob("*.parquet")):
            frame = read_raw_parquet(part_dir)
            if not frame.empty:
                return frame
    return to_frame(day_lines(splits / "stream.txt", day))


def _frame_to_lines(df: pd.DataFrame) -> list[str]:
    """Convert a reading DataFrame back into space-separated dataset lines for retrain tables."""
    lines: list[str] = []
    for row in df.to_dict("records"):
        ts = str(row["timestamp"]).replace("T", " ", 1)
        parts = ts.split(" ", 1)
        if len(parts) != 2:
            continue
        lines.append(
            f"{parts[0]} {parts[1]} {int(row['epoch'])} {int(row['moteid'])} "
            f"{float(row['temperature'])} {float(row['humidity'])} "
            f"{float(row['light'])} {float(row['voltage'])}"
        )
    return lines


def _persist_quarantine(dsn: str, rows: pd.DataFrame, partition_key: str) -> None:
    """Replace quarantined rows for `partition_key` atomically so reruns never duplicate rows."""
    with psycopg.connect(dsn) as conn:
        conn.execute("DELETE FROM quarantine WHERE partition_key = %s", (partition_key,))
        if not rows.empty:
            write_quarantine(conn, rows, partition_key)


def gate(
    day: str,
    splits: Path,
    out: Path,
    dsn: str | None = None,
    raw_dir: Path | None = None,
) -> int:
    """Rows of the day that pass the quality gate."""
    _fail_if_forced("gate")
    routed = route(load_day_frame(day, splits, raw_dir=raw_dir))
    export_slis(routed)
    if dsn is not None:
        _persist_quarantine(dsn, routed["quarantine"], day)
    passed = routed["pass"]
    passed.to_parquet(_target(out, "gate", day, "parquet"), index=False)
    return len(passed)


def features(
    day: str,
    splits: Path,
    locations: Path,
    out: Path,
    raw_dir: Path | None = None,
    feast_repo: Path | None = None,
) -> int:
    """5-minute window features of the day, built from gated rows."""
    _fail_if_forced("features")
    gate_file = _target(out, "gate", day, "parquet")
    if gate_file.exists():
        clean = pd.read_parquet(gate_file)
    else:
        clean = route(load_day_frame(day, splits, raw_dir=raw_dir))["pass"]
    table = add_temp_diff_nb(
        add_more_features(aggregate(clean), clean),
        nearest(read_locations(locations)),
    )
    table.to_parquet(_target(out, "features", day, "parquet"), index=False)
    if feast_repo is not None and not table.empty:
        repo = Path(feast_repo).resolve()
        write_offline_features(table, repo.parent / "data" / "features" / "windows.parquet")
        ts = pd.to_datetime(table["window_start"], format="mixed", utc=True)
        start = (ts.min() - timedelta(minutes=5)).to_pydatetime()
        end = (ts.max() + timedelta(minutes=5)).to_pydatetime()
        materialize_features(repo, start=start, end=end)
    return len(table)


def drift(
    day: str,
    splits: Path,
    locations: Path,
    out: Path,
    raw_dir: Path | None = None,
) -> dict:
    """The day's drift report: the share of drifted features and whether that is drift."""
    _fail_if_forced("drift")
    locs = read_locations(locations)
    reference = windows(read_lines(splits / "train.txt", 10**9), locs)
    feat_file = _target(out, "features", day, "parquet")
    if feat_file.exists():
        current = pd.read_parquet(feat_file)
    else:
        clean = route(load_day_frame(day, splits, raw_dir=raw_dir))["pass"]
        current = add_temp_diff_nb(
            add_more_features(aggregate(clean), clean),
            nearest(locs),
        )
    result = check_feature_drift(reference, current)
    report = {"drift_share": result.drift_share, "is_drifted": result.is_drifted}
    _target(out, "drift", day, "json").write_text(json.dumps(report) + "\n")
    return report


def retrain_if_drifted(
    day: str,
    report: dict,
    args: Namespace,
    raw_dir: Path | None = None,
) -> str:
    """Retrain through the 352 gate. The run is tagged with the day's end, so a rerun of the
    same day (and any day within the gap) finds it and skips: the registry is the only state."""
    _fail_if_forced("retrain")
    result = DriftResult(report["drift_share"], report["is_drifted"], {}, {}, [])
    day_end = datetime.fromisoformat(day) + timedelta(days=1)
    go, why = should_retrain(result, last_retrain_ts(args.store), day_end)
    if go:
        if raw_dir is not None and (Path(raw_dir) / f"date={day}").exists():
            recent = _frame_to_lines(route(load_day_frame(day, args.splits, raw_dir))["pass"])
        else:
            recent = day_lines(args.splits / "stream.txt", day)
        retrain(args, day_end, recent_lines=recent)
    return why
