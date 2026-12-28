"""Check a truth log against the stream it describes: python -m src.streamer.check_truth LOG BASE LIVE.

BASE is the stream of the same run without faults, LIVE the stream with faults. A fault line is OK
when exactly the rows of its sensor inside [start, end) differ from BASE, by the logged offset.
"""

import json
import sys
from datetime import datetime
from pathlib import Path

from src.streamer.inject import TEMP_FIELD
from src.streamer.replay import row_time


def stream_rows(path: Path) -> list[list[str]]:
    return [x.split() for x in Path(path).read_text().splitlines() if x and not x.startswith("#")]


def check_line(entry: dict, base: list[list[str]], live: list[list[str]]) -> str | None:
    """Return None when the entry matches the stream, else the reason it does not."""
    start, end = datetime.fromisoformat(entry["start"]), datetime.fromisoformat(entry["end"])
    for b, f in zip(base, live, strict=True):
        inside = entry["sensor"] in ("all", int(f[3])) and start <= row_time(" ".join(f)) < end
        diff = float(f[TEMP_FIELD]) - float(b[TEMP_FIELD])
        want = entry["params"]["celsius"] if inside else 0.0
        if abs(diff - want) > 1e-3:
            return f"row at {f[0]} {f[1]}: changed by {diff:+.4f}, expected {want:+.4f}"
    return None


def main() -> int:
    log, base, live = (Path(a) for a in sys.argv[1:4])
    base_rows, live_rows = stream_rows(base), stream_rows(live)
    bad = 0
    for text in log.read_text().splitlines():
        entry = json.loads(text)
        why = check_line(entry, base_rows, live_rows)
        label = f"{entry['id']} sensor={entry['sensor']} type={entry['type']}"
        window = f"{entry['start']} to {entry['end']} ({entry['rows']} rows)"
        print(f"{'OK' if why is None else 'FAIL'} {label} {window}" + (f": {why}" if why else ""))
        bad += why is not None
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
