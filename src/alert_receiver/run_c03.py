"""Run the C03 case: a slow drift on one sensor for hours, scored through the running service."""

import argparse
from collections import Counter
from datetime import timedelta
from pathlib import Path

import pandas as pd

from src.alert_receiver.detect import build_alerts
from src.alert_receiver.run_c01 import DAY, rows_between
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


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--file", type=Path, default=Path("data/splits/holdout.txt"))
    p.add_argument("--scenario", type=Path, default=Path("tests/scenarios/c03-drift.json"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--service", default="http://127.0.0.1:3000")
    a = p.parse_args()
    fault = load_scenario(a.scenario)[0]
    start = fault.start.strftime("%H:%M")
    warmup = (fault.start - timedelta(minutes=30)).strftime("%H:%M")
    end = fault.start + timedelta(minutes=fault.duration_minutes)
    lines = rows_between(
        a.file, warmup, "24:00" if end.day != fault.start.day else end.strftime("%H:%M")
    )
    clean = route(to_frame([inject(line, [fault]) for line in lines]))["pass"]
    locations = read_locations(a.locations)
    table = add_temp_diff_nb(add_more_features(aggregate(clean), clean), nearest(locations))
    table = table[table["window_start"] >= pd.Timestamp(f"{DAY} {start}")].reset_index(drop=True)
    alerts, version = build_alerts(table, a.service, locations)
    per_sensor = Counter(al.moteid for al in alerts)
    own = [al for al in alerts if al.moteid == fault.sensor]
    windows = int((table["moteid"] == fault.sensor).sum())
    print(f"{len(lines)} rows, {len(table)} windows scored with model version {version}")
    rate, cap = fault.params["celsius_per_hour"], fault.params["max_celsius"]
    print(
        f"fault {fault.id}: sensor {fault.sensor} from {fault.start}, "
        f"{fault.duration_minutes:.0f} min, {rate} C/hour up to {cap} C"
    )
    print(f"windows of sensor {fault.sensor} scored: {windows}; flagged: {len(own)}")
    for al in own:
        hours = (al.window_start - fault.start).total_seconds() / 3600
        delta = min(hours * fault.params["celsius_per_hour"], fault.params["max_celsius"])
        print(f"  window {al.window_start:%H:%M} score {al.fault_score:.3f} drift {delta:.2f} C")
    others = {s: n for s, n in per_sensor.items() if s != fault.sensor}
    print(f"alerts on other sensors: {sum(others.values())} on {len(others)} sensors")


if __name__ == "__main__":
    main()
