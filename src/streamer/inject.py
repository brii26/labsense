"""Apply scenario faults to replayed rows. The scenario file is re-read while the streamer runs."""

import json
import os
from datetime import timedelta
from pathlib import Path

from src.streamer.replay import row_time
from src.streamer.scenario import Fault, load_scenario

TEMP_FIELD = 4  # date time epoch moteid temperature ...


def active(fault: Fault, line: str) -> bool:
    fields = line.split()
    if fault.sensor != "all" and fields[3] != str(fault.sensor):
        return False
    t = row_time(line)
    return fault.start <= t < fault.start + timedelta(minutes=fault.duration_minutes)


IMPLEMENTED = {"offset", "silent", "drift", "shift_all"}


def applied(line: str, faults: list[Fault]) -> list[Fault]:
    """Faults that change this row. A row without a temperature is never changed."""
    if len(line.split()) <= TEMP_FIELD:
        return []
    return [f for f in faults if f.type in IMPLEMENTED and active(f, line)]


def inject(line: str, faults: list[Fault]) -> str:
    """Return the row with every active temperature fault applied. `silent` drops rows, see
    `silenced`."""
    fields = line.split()
    for fault in applied(line, faults):
        delta = 0.0
        if fault.type in ("offset", "shift_all"):
            delta = fault.params["celsius"]
        elif fault.type == "drift":
            hours = (row_time(line) - fault.start).total_seconds() / 3600
            delta = min(hours * fault.params["celsius_per_hour"], fault.params["max_celsius"])
        if delta:
            fields[TEMP_FIELD] = f"{float(fields[TEMP_FIELD]) + delta:.4f}"
    return " ".join(fields)


def silenced(line: str, faults: list[Fault]) -> bool:
    """True when a `silent` fault covers this row: the sensor sends nothing."""
    return any(f.type == "silent" for f in applied(line, faults))


class TruthLog:
    """What the streamer really changed: per fault, the planned window and the rows it hit."""

    def __init__(self, seed: int):
        self.seed = seed
        self.hits: dict[str, dict] = {}

    def observe(self, line: str, faults: list[Fault]) -> None:
        for f in applied(line, faults):
            seen = row_time(line).isoformat()
            new = {"first_row": seen, "last_row": None, "rows": 0, "fault": f}
            h = self.hits.setdefault(f.id, new)
            h["last_row"] = seen
            h["rows"] += 1

    def write(self, path: Path) -> None:
        """One JSON line per injected fault, in start order."""
        lines = []
        for h in sorted(self.hits.values(), key=lambda h: h["fault"].start):
            f = h["fault"]
            end = f.start + timedelta(minutes=f.duration_minutes)
            lines.append(
                json.dumps(
                    {
                        "id": f.id,
                        "sensor": f.sensor,
                        "type": f.type,
                        "start": f.start.isoformat(),
                        "end": end.isoformat(),
                        "params": f.params,
                        "first_row": h["first_row"],
                        "last_row": h["last_row"],
                        "rows": h["rows"],
                        "seed": self.seed,
                    }
                )
            )
        Path(path).write_text("\n".join(lines) + ("\n" if lines else ""))


class ScenarioWatcher:
    """Reloads the scenario file whenever its modification time changes; no restart needed."""

    def __init__(self, path: Path):
        self.path = Path(path)
        self._mtime_ns = -1
        self._faults: list[Fault] = []

    def faults(self) -> list[Fault]:
        try:
            mtime_ns = self.path.stat().st_mtime_ns
        except FileNotFoundError:
            return []
        if mtime_ns != self._mtime_ns:
            self._faults = load_scenario(self.path)
            self._mtime_ns = mtime_ns
        return self._faults


def pid_line() -> str:
    return f"# pid={os.getpid()}"
