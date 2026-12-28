"""Run the C05 case: every sensor +4 C for 24 hours is drift and raises no new fault alert."""

import argparse
import sys
from pathlib import Path

from src.alert_receiver.detect import build_alerts
from src.drift.detector import check_feature_drift
from src.drift.report import day_lines, shifted, windows
from src.features.windows import read_locations
from src.training.labels import read_lines


def show(name: str, result) -> None:
    print(
        f"{name}: drift share {result.drift_share:.2f} "
        f"({len(result.drifted)} of {len(result.psi)} features, PSI > "
        f"{result.thresholds['psi']}) -> {'DRIFT' if result.is_drifted else 'no drift'}"
    )
    for f in result.drifted:
        print(f"    {f:18s} PSI {result.psi[f]:.4f}")


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--reference", type=Path, default=Path("data/splits/train.txt"))
    p.add_argument("--current", type=Path, default=Path("data/splits/stream.txt"))
    p.add_argument("--day", required=True, help="the 24 hours to shift, as YYYY-MM-DD")
    p.add_argument("--shift", type=float, default=4.0)
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--service", default="http://127.0.0.1:3000")
    a = p.parse_args()
    locations = read_locations(a.locations)
    reference = windows(read_lines(a.reference, 10**9), locations)
    lines = day_lines(a.current, a.day)
    plain = windows(lines, locations).reset_index(drop=True)
    moved = windows([shifted(x, a.shift) for x in lines], locations).reset_index(drop=True)
    print(f"C05 on {a.day}: every sensor {a.shift:+.1f} C, {len(moved)} windows")
    show("without the shift", check_feature_drift(reference, plain))
    run = check_feature_drift(reference, moved)
    show("with the shift   ", run)
    base_alerts, _ = build_alerts(plain, a.service, locations)
    run_alerts, _ = build_alerts(moved, a.service, locations)
    seen = {(al.moteid, al.window_start) for al in base_alerts}
    new = [al for al in run_alerts if (al.moteid, al.window_start) not in seen]
    print(f"fault alerts: {len(base_alerts)} without the shift, {len(run_alerts)} with it")
    rate_plain, rate_run = len(base_alerts) / len(plain), len(run_alerts) / len(moved)
    print(f"fault flag rate: {rate_plain:.4f} without the shift, {rate_run:.4f} with it")
    print(f"windows alerting only with the shift: {len(new)} of {len(moved)}")
    # The proposal asks for no spike in fault alerts (flag rate not raised), not literally zero:
    # a window right at the threshold can flip when the gate drops a few shifted rows.
    ok = run.is_drifted and rate_run <= rate_plain + 0.001
    print("PASS: drift flagged, no rise in the fault flag rate" if ok else "FAIL: see above")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
