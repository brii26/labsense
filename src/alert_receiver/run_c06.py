"""Run the C06 case: one sensor goes silent; its neighbours must not alert because of it."""

import argparse
import sys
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
from src.streamer.inject import silenced
from src.streamer.scenario import Fault, load_scenario
from src.training.labels import to_frame


def alerts_for(lines, faults, locations, service):
    """Alerts the running service raises for the day's windows, with the silent rows removed."""
    kept = [line for line in lines if not silenced(line, faults)]
    clean = route(to_frame(kept))["pass"]
    table = add_temp_diff_nb(add_more_features(aggregate(clean), clean), nearest(locations))
    table = table[table["window_start"] >= pd.Timestamp(f"{DAY} 14:00")].reset_index(drop=True)
    alerts, _ = build_alerts(table, service, locations)
    return alerts, len(table)


def show(alerts) -> None:
    for al in alerts:
        print(f"  sensor {al.moteid:2d} window {al.window_start:%H:%M} score {al.fault_score:.3f}")


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--file", type=Path, default=Path("data/splits/holdout.txt"))
    p.add_argument("--scenario", type=Path, default=Path("tests/scenarios/c06-silent.json"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--service", default="http://127.0.0.1:3000")
    a = p.parse_args()
    fault: Fault = load_scenario(a.scenario)[0]
    lines = rows_between(a.file, "13:30", "15:30")
    locations = read_locations(a.locations)
    neighbours = set(nearest(locations)[int(fault.sensor)])
    silent_rows = sum(silenced(line, [fault]) for line in lines)
    base, base_windows = alerts_for(lines, [], locations, a.service)
    run, run_windows = alerts_for(lines, [fault], locations, a.service)
    print(
        f"fault {fault.id}: sensor {fault.sensor} silent from {fault.start} for "
        f"{fault.duration_minutes:.0f} min, {silent_rows} of {len(lines)} rows dropped"
    )
    print(f"windows scored: {base_windows} without the fault, {run_windows} with it")
    print(f"neighbours of sensor {fault.sensor}: {sorted(neighbours)}")
    seen = {(al.moteid, al.window_start) for al in base}
    new = [al for al in run if (al.moteid, al.window_start) not in seen]
    on_neighbours = [al for al in new if al.moteid in neighbours]
    own = [al for al in run if al.moteid == fault.sensor and al.window_start >= fault.start]
    print(f"alerts without the fault: {len(base)}; with the silent sensor: {len(run)}")
    print(f"new alerts on the neighbours: {len(on_neighbours)}")
    show(on_neighbours)
    print(f"alerts for the silent sensor during the silence: {len(own)}")
    ok = not on_neighbours and not own
    print("PASS: the silence raised no alert on any neighbour" if ok else "FAIL: see above")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
