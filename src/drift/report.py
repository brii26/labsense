"""Drift report for one day of readings: `python -m src.drift.report --day 2004-03-21`."""

import argparse
from pathlib import Path

import pandas as pd

from src.drift.detector import check_feature_drift
from src.features.windows import (
    add_more_features,
    add_temp_diff_nb,
    aggregate,
    nearest,
    read_locations,
)
from src.quality.gate import route
from src.training.labels import read_lines, to_frame


def day_lines(path: Path, day: str) -> list[str]:
    """Complete rows of one calendar day."""
    return [line for line in read_lines(path, 10**9) if line.startswith(day + " ")]


def shifted(line: str, celsius: float) -> str:
    """The row with every temperature raised by `celsius`: a room-wide change (C05)."""
    fields = line.split()
    fields[4] = f"{float(fields[4]) + celsius:.4f}"
    return " ".join(fields)


def windows(lines: list[str], locations: pd.DataFrame) -> pd.DataFrame:
    """5-minute window features of rows that pass the quality gate."""
    clean = route(to_frame(lines))["pass"]
    return add_temp_diff_nb(add_more_features(aggregate(clean), clean), nearest(locations))


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--reference", type=Path, default=Path("data/splits/train.txt"))
    p.add_argument("--reference-rows", type=int, default=10**9, help="default: the whole file")
    p.add_argument("--shift", type=float, default=0.0, help="add this many C to every sensor")
    p.add_argument("--current", type=Path, default=Path("data/splits/stream.txt"))
    p.add_argument("--day", required=True, help="the 24 hours to check, as YYYY-MM-DD")
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--out", type=Path, default=Path("data/drift"))
    a = p.parse_args()
    locations = read_locations(a.locations)
    reference = windows(read_lines(a.reference, a.reference_rows), locations)
    current = windows([shifted(x, a.shift) for x in day_lines(a.current, a.day)], locations)
    result = check_feature_drift(reference, current, report_dir=a.out)
    print(f"reference: {result.reference_rows} windows; {a.day}: {result.current_rows} windows")
    for f, value in result.psi.items():
        flag = "drifted" if f in result.drifted else "ok"
        print(f"  {f:18s} PSI {value:8.4f}  KS p {result.ks_p[f]:.4f}  {flag}")
    print(f"KS alone would flag {len(result.ks_drifted)} of {len(result.psi)} features")
    print(
        f"drift share {result.drift_share:.2f} (threshold {result.thresholds['drift_share']}): "
        f"{'DRIFT' if result.is_drifted else 'no drift'}"
    )


if __name__ == "__main__":
    main()
