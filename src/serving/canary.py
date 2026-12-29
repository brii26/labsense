"""Canary probe: windows with known injected faults go through the running service, and the share
it flags is exported as labsense_canary_probe_recall. No labels exist at run time, so this is the
only direct check that the served model still catches faults."""

import argparse
import json
import time
from pathlib import Path

import pandas as pd
from prometheus_client import CollectorRegistry, Gauge

from src.alert_receiver.detect import records
from src.features.windows import apply_sensor_baselines, nearest, read_locations
from src.metrics_push import push
from src.serving.client import call
from src.training.labels import read_lines
from src.training.train import window_table

CANARY_REGISTRY = CollectorRegistry()
RECALL = Gauge(
    "labsense_canary_probe_recall",
    "Share of known faulty canary windows the service flagged",
    registry=CANARY_REGISTRY,
)


def faulty_windows(
    canary: Path, locations: Path, rows: int, faults: int, seed: int
) -> pd.DataFrame:
    """Canary windows that hold an injected fault."""
    near = nearest(read_locations(locations))
    table = window_table(read_lines(canary, rows), seed, faults, near)
    return table[table["label"] == 1].reset_index(drop=True)


def probe(service: str, windows: pd.DataFrame) -> float:
    """Send the known faulty windows to /predict and export the share flagged."""
    try:
        info = json.loads(call(service, "/info", {}))
        raw_baselines = info.get("sensor_baselines") or {}
        if raw_baselines:
            baselines = {int(k): float(v) for k, v in raw_baselines.items()}
            windows = apply_sensor_baselines(windows, baselines)
    except Exception:
        pass
    answers = json.loads(call(service, "/predict", {"windows": records(windows), "probe": True}))
    recall = sum(a["is_fault"] for a in answers) / len(answers)
    RECALL.set(recall)
    push("canary-probe", registry=CANARY_REGISTRY)
    return recall


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--service", default="http://127.0.0.1:3000")
    p.add_argument("--canary", type=Path, default=Path("data/splits/canary.txt"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--rows", type=int, default=30_000, help="rows read from the canary split")
    p.add_argument("--faults", type=int, default=40)
    p.add_argument("--seed", type=int, default=11, help="each cycle adds 1 to get new faults")
    p.add_argument("--every", type=float, default=0, help="seconds between probes; 0 probes once")
    p.add_argument("--count", type=int, default=1, help="number of probes")
    a = p.parse_args()
    for i in range(a.count):
        windows = faulty_windows(a.canary, a.locations, a.rows, a.faults, a.seed + i)
        recall = probe(a.service, windows)
        print(f"probe {i + 1}: {len(windows)} faulty windows, recall {recall:.3f}", flush=True)
        if i + 1 < a.count:
            time.sleep(a.every)


if __name__ == "__main__":
    main()
