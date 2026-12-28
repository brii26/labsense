"""Run the C01 case end to end: inject the fault, score the windows, send the alerts."""

import argparse
from collections import Counter
from pathlib import Path

import pandas as pd

from src.alert_receiver.detect import build_alerts, post
from src.features.windows import (
    add_more_features,
    add_temp_diff_nb,
    aggregate,
    nearest,
    read_locations,
)
from src.quality.gate import route
from src.streamer.inject import inject
from src.streamer.scenario import load_scenario
from src.training.labels import to_frame

DAY = "2004-03-16"


def rows_between(path: Path, start: str, end: str) -> list[str]:
    """Complete rows of the day whose clock time lies in [start, end)."""
    out = []
    with open(path) as f:
        for line in f:
            fields = line.split()
            if len(fields) == 8 and fields[0] == DAY and start <= fields[1] < end:
                out.append(line.strip())
    return out


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--file", type=Path, default=Path("data/splits/holdout.txt"))
    p.add_argument("--scenario", type=Path, default=Path("tests/scenarios/c01-demo.json"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--service", default="http://127.0.0.1:3000")
    p.add_argument("--webhook", default="http://127.0.0.1:8001/alerts")
    p.add_argument("--no-send", action="store_true")
    a = p.parse_args()
    faults = load_scenario(a.scenario)
    lines = rows_between(a.file, "13:30", "15:30")
    clean = route(to_frame([inject(line, faults) for line in lines]))["pass"]
    locations = read_locations(a.locations)
    table = add_temp_diff_nb(
        add_more_features(aggregate(clean), clean), nearest(locations)
    )
    table = table[table["window_start"] >= pd.Timestamp(f"{DAY} 14:00")]
    alerts, version = build_alerts(table.reset_index(drop=True), a.service, locations)
    sent = 0 if a.no_send else sum(post(a.webhook, al) in (200, 201) for al in alerts)
    fault = faults[0]
    print(f"{len(lines)} rows, {len(table)} windows scored with model version {version}")
    print(f"fault {fault.id}: sensor {fault.sensor} from {fault.start}, "
          f"{fault.duration_minutes:.0f} min, +{fault.params['celsius']} C")
    per_sensor = Counter(al.moteid for al in alerts)
    print(f"{len(alerts)} alerts ({sent} delivered) for {len(per_sensor)} sensors")
    for al in alerts:
        names = ",".join(d.feature for d in al.deviating_features) or "-"
        print(f"  sensor {al.moteid:2d} window {al.window_start:%H:%M} "
              f"score {al.fault_score:.3f} deviating: {names}")
    others = [s for s in per_sensor if s != fault.sensor]
    print(f"alerts for the faulty sensor {fault.sensor}: {per_sensor.get(fault.sensor, 0)}; "
          f"sensors with alerts that are not faulty: {len(others)}")


if __name__ == "__main__":
    main()
