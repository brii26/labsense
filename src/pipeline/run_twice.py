"""Run the four steps for one day twice and compare the files and rows left behind (C11)."""

import argparse
import sys
from argparse import Namespace
from pathlib import Path

import pyarrow.parquet as pq

from src.pipeline import steps


def snapshot(out: Path) -> dict[str, int]:
    """Rows per file: parquet row count, or 1 for a json report or a marker."""
    return {
        str(f.relative_to(out)): pq.read_metadata(f).num_rows if f.suffix == ".parquet" else 1
        for f in sorted(out.rglob("*"))
        if f.is_file()
    }


def run(a: argparse.Namespace) -> dict[str, int]:
    steps.gate(a.day, a.splits, a.out)
    steps.features(a.day, a.splits, a.locations, a.out)
    drifted = steps.drift(a.day, a.splits, a.locations, a.out)
    args = Namespace(
        store=a.store, splits=a.splits, locations=a.locations, rows=a.rows, faults=40
    )
    print("  retrain:", steps.retrain_if_drifted(a.day, drifted, args, a.out))
    return snapshot(a.out)


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--day", required=True)
    p.add_argument("--splits", type=Path, default=Path("data/splits"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--out", type=Path, default=Path("data/pipeline"))
    p.add_argument("--store", type=Path, default=Path("data/mlflow"))
    p.add_argument("--rows", type=int, default=100_000, help="rows of the retrain job")
    a = p.parse_args()
    runs = []
    for n in (1, 2):
        print(f"run {n} for {a.day}")
        runs.append(run(a))
        print(f"  {len(runs[-1])} files, {sum(runs[-1].values())} rows")
        for name, rows in runs[-1].items():
            print(f"    {name}: {rows}")
    same = runs[0] == runs[1]
    print("PASS: same files and rows after the second run" if same else "FAIL: counts differ")
    return 0 if same else 1


if __name__ == "__main__":
    sys.exit(main())
