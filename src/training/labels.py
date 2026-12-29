"""Label training rows from injected faults: the faults are the ground truth, no model."""

import argparse
import hashlib
import json
import random
from datetime import timedelta
from pathlib import Path

import pandas as pd

from src.features.windows import RAW_COLUMNS
from src.quality.gate import COLUMNS
from src.streamer.inject import TruthLog, inject
from src.streamer.replay import row_time
from src.streamer.scenario import Fault

FIELDS = len(RAW_COLUMNS)
DURATIONS = [20, 40, 60, 120, 180]  # minutes
CELSIUS = (2.0, 9.0)  # size of an offset, applied with a random sign
DRIFT_RATES = (0.5, 1.5)  # degrees C per hour for slow drift faults
DRIFT_CAPS = (4.0, 8.0)  # max drift amplitude in degrees C
DRIFT_DURATIONS = [180, 240, 360]  # minutes


def read_lines(path: Path, rows: int) -> list[str]:
    """The first `rows` complete rows of a readings file (short rows are left out)."""
    out: list[str] = []
    with open(path) as f:
        for line in f:
            if len(line.split()) == FIELDS:
                out.append(line.strip())
                if len(out) == rows:
                    break
    return out


def to_frame(lines: list[str]) -> pd.DataFrame:
    df = pd.DataFrame([line.split() for line in lines], columns=RAW_COLUMNS)
    df["timestamp"] = df["date"] + " " + df["time"]
    for col in ("moteid", "epoch"):
        df[col] = df[col].astype(int)
    for col in ("temperature", "humidity", "light", "voltage"):
        df[col] = df[col].astype(float)
    return df[COLUMNS]


def make_scenario(
    lines: list[str], count: int, seed: int, include_drift: bool = True
) -> list[Fault]:
    """`count` sustained offset and slow drift faults at random sensors and times."""
    rng = random.Random(seed)
    sensors = sorted({int(line.split()[3]) for line in lines})
    first, last = row_time(lines[0]), row_time(lines[-1])
    span = (last - first).total_seconds()
    faults = []
    for i in range(count):
        start = first + timedelta(seconds=rng.uniform(0, span * 0.9))
        if include_drift and count >= 3 and i % 3 == 2:
            faults.append(
                Fault(
                    id=f"T{i + 1:03d}",
                    type="drift",
                    sensor=rng.choice(sensors),
                    start=start.replace(microsecond=0),
                    duration_minutes=rng.choice(DRIFT_DURATIONS),
                    params={
                        "celsius_per_hour": round(rng.uniform(*DRIFT_RATES), 2),
                        "max_celsius": round(rng.uniform(*DRIFT_CAPS), 2),
                    },
                )
            )
        else:
            sign = rng.choice([-1, 1])
            faults.append(
                Fault(
                    id=f"T{i + 1:03d}",
                    type="offset",
                    sensor=rng.choice(sensors),
                    start=start.replace(microsecond=0),
                    duration_minutes=rng.choice(DURATIONS),
                    params={"celsius": round(sign * rng.uniform(*CELSIUS), 2)},
                )
            )
    return faults


def inside(df: pd.DataFrame, fault: Fault) -> pd.Series:
    """Rows of the fault's sensor whose time lies in the fault's window."""
    t = pd.to_datetime(df["timestamp"], format="mixed")  # some rows have no fractional seconds
    end = fault.start + timedelta(minutes=fault.duration_minutes)
    sensor_ok = True if fault.sensor == "all" else (df["moteid"] == fault.sensor)
    return sensor_ok & (t >= fault.start) & (t < end)


def apply_and_label(df: pd.DataFrame, faults: list[Fault]) -> pd.DataFrame:
    """Apply offset, spike, shift_all, and drift faults with `label` and `fault_id`."""
    out = df.copy()
    out["label"] = 0
    out["fault_id"] = ""
    t = pd.to_datetime(df["timestamp"], format="mixed")
    for f in faults:
        hit = inside(df, f)
        if not hit.any():
            continue
        if f.type in ("offset", "spike", "shift_all"):
            delta = pd.Series(float(f.params["celsius"]), index=df.index[hit])
        elif f.type == "drift":
            hours = (t.loc[hit] - pd.Timestamp(f.start)).dt.total_seconds() / 3600.0
            delta = (hours * float(f.params["celsius_per_hour"])).clip(
                upper=float(f.params["max_celsius"])
            )
        else:
            continue
        changed = delta != 0.0
        active_idx = delta.index[changed]
        if len(active_idx) == 0:
            continue
        out.loc[active_idx, "temperature"] += delta.loc[active_idx]
        out.loc[active_idx, "label"] = 1
        out.loc[active_idx, "fault_id"] = (
            out.loc[active_idx, "fault_id"] + ";" + f.id
        ).str.lstrip(";")
    return out


def mismatches(lines: list[str], faults: list[Fault], labelled: pd.DataFrame) -> list[str]:
    """Check the labels against what the streamer's own injection really changed, row by row.

    That code path works on text lines and writes a truth log, so it shares nothing with the
    table code above except the scenario.
    """
    truth = TruthLog(seed=0)
    problems = []
    changed = []
    for line in lines:
        was = float(line.split()[4])
        now = float(inject(line, faults).split()[4])
        did_change = was != now
        if did_change:
            truth.observe(line, faults)
        changed.append(did_change)
    for i, (c, label) in enumerate(zip(changed, labelled["label"], strict=True)):
        if c != bool(label):
            problems.append(f"row {i}: injection changed it={c}, label={label}")
    for f in faults:
        in_log = truth.hits[f.id]["rows"] if f.id in truth.hits else 0
        # two faults may overlap on a sensor, so a row can belong to both
        member = labelled["fault_id"].str.split(";").map(lambda ids, want=f.id: want in ids)
        labelled_rows = int(member.sum())
        if in_log != labelled_rows:
            problems.append(f"fault {f.id}: truth log {in_log} rows, labels {labelled_rows}")
    return problems


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--file", type=Path, default=Path("data/splits/train.txt"))
    p.add_argument("--rows", type=int, default=100_000)
    p.add_argument("--faults", type=int, default=40)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--out", type=Path, default=Path("data/features/train_labelled.csv"))
    a = p.parse_args()
    lines = read_lines(a.file, a.rows)
    faults = make_scenario(lines, a.faults, a.seed)
    labelled = apply_and_label(to_frame(lines), faults)
    problems = mismatches(lines, faults, labelled)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    labelled.to_csv(a.out, index=False)
    version = hashlib.sha256("\n".join(lines).encode()).hexdigest()[:12]
    meta = {
        "source": a.file.name,
        "rows": len(lines),
        "faults": a.faults,
        "seed": a.seed,
        "data_version": version,
    }
    a.out.with_suffix(".json").write_text(json.dumps(meta, indent=2))
    faulty = int(labelled["label"].sum())
    print(f"read {len(lines)} rows from {a.file.name} (data version {version}), seed {a.seed}")
    print(f"{a.faults} offset faults injected; {faulty} rows labelled faulty, "
          f"{len(lines) - faulty} normal")
    print(f"mismatches against the streamer's injection and truth log: {len(problems)}")
    for line in problems[:5]:
        print("  ", line)
    print(f"wrote {a.out}")


if __name__ == "__main__":
    main()
