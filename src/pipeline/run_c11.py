"""Run the C11 case: a forced failure of the features step, the failure notice to Alertmanager, a
retry, and a check that the retry leaves the same files and rows as a run that never failed."""

import argparse
import json
import os
import shutil
import sys
import urllib.request
from pathlib import Path
from types import SimpleNamespace

from src.pipeline import steps
from src.pipeline.notify import notify_failure
from src.pipeline.run_twice import snapshot


def alerts_for(alertmanager: str, task: str) -> list[dict]:
    found = json.load(urllib.request.urlopen(f"{alertmanager}/api/v2/alerts"))
    return [a for a in found if a["labels"].get("task") == task]


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--day", required=True)
    p.add_argument("--splits", type=Path, default=Path("data/splits"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--out", type=Path, required=True, help="scratch folder, emptied first")
    p.add_argument("--alertmanager", default="http://127.0.0.1:9093")
    a = p.parse_args()
    for folder in (a.out / "failed", a.out / "clean"):
        shutil.rmtree(folder, ignore_errors=True)
    broken, clean = a.out / "failed", a.out / "clean"

    steps.gate(a.day, a.splits, broken)
    os.environ["LABSENSE_FAIL_TASK"] = "features"
    try:
        steps.features(a.day, a.splits, a.locations, broken)
        raise SystemExit("FAIL: the forced failure did not raise")
    except RuntimeError as e:
        error = e
    print(f"features failed as forced: {error}")
    context = {
        "task_instance": SimpleNamespace(dag_id="labsense_pipeline", task_id="features"),
        "ds": a.day,
        "exception": error,
    }
    notify_failure(context, a.alertmanager)
    seen = alerts_for(a.alertmanager, "features")
    print(f"alert in Alertmanager for task features: {len(seen)}")
    del os.environ["LABSENSE_FAIL_TASK"]
    print("rows after the failure:", {k: v for k, v in snapshot(broken).items()})

    steps.features(a.day, a.splits, a.locations, broken)  # the retry
    steps.gate(a.day, a.splits, clean)
    steps.features(a.day, a.splits, a.locations, clean)
    after_retry, never_failed = snapshot(broken), snapshot(clean)
    print("after the retry:", after_retry)
    print("run that never failed:", never_failed)
    ok = bool(seen) and after_retry == never_failed
    print("PASS: notice arrived, the retry left the same files and rows" if ok else "FAIL")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
