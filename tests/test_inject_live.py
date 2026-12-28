"""Start the streamer, write a scenario file while it runs, check the fault appears, one PID."""

import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

ARGS = ["--sensor", "48", "--seed", "42", "--speed", "300", "--wall-seconds", "12"]
# the seed-42 run starts at 2004-03-16 14:03:45; the fault covers data 14:14 to 14:24
FAULT = (
    '[{"id": "C01", "type": "offset", "sensor": 48, "start": "2004-03-16T14:14:00",'
    ' "duration_minutes": 10, "params": {"celsius": 3.0}}]'
)


def run(scenario: Path, write_after: float | None) -> list[str]:
    proc = subprocess.Popen(
        [sys.executable, "-m", "src.streamer.replay", *ARGS, "--scenario", str(scenario)],
        stdout=subprocess.PIPE,
        text=True,
    )
    if write_after is not None:
        time.sleep(write_after)
        scenario.write_text(FAULT)  # the streamer is already running
    out, _ = proc.communicate(timeout=60)
    return out.splitlines()


def rows(lines: list[str]) -> list[list[str]]:
    return [x.split() for x in lines if not x.startswith("#")]


@unittest.skipUnless(Path("data/raw/data_shared.txt").exists(), "needs the dataset in data/raw")
class LiveInjectTest(unittest.TestCase):
    def test_fault_enters_a_running_stream(self):
        with tempfile.TemporaryDirectory() as d:
            base_file, live_file = Path(d) / "base.json", Path(d) / "live.json"
            base_file.write_text("[]")
            live_file.write_text("[]")
            base = run(base_file, None)
            live = run(live_file, 1.0)

        pids = {x for x in live if x.startswith("# pid=")}
        self.assertEqual(len(pids), 1, "one PID before and after the fault")
        print("\n".join(sorted(pids)), "(same PID at start and end)")

        shifted, same = [], []
        for b, f in zip(rows(base), rows(live), strict=True):
            diff = round(float(f[4]) - float(b[4]), 4)
            (shifted if f[1] >= "14:14" and f[1] < "14:24" else same).append((f[1], diff))
        self.assertTrue(shifted and same)
        # the injected value is printed with 4 decimals, so allow that rounding
        self.assertTrue(all(abs(d - 3.0) < 1e-3 for _, d in shifted), shifted[:3])
        self.assertTrue(all(d == 0.0 for _, d in same), same[:3])
        print(f"rows inside 14:14-14:24: {len(shifted)}, all +3.0 C")
        print(f"rows outside: {len(same)}, all +0.0 C")
        first = next(i for i, x in enumerate(rows(live)) if x[1] >= "14:14")
        for b, f in list(zip(rows(base), rows(live), strict=True))[first - 1 : first + 2]:
            print(f"{f[1]}  baseline {b[4]}  live {f[4]}")


if __name__ == "__main__":
    unittest.main()
