"""Apply scenario faults to replayed rows. The scenario file is re-read while the streamer runs."""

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


def inject(line: str, faults: list[Fault]) -> str:
    """Return the row with every active fault applied. Only `offset` exists so far."""
    fields = line.split()
    if len(fields) <= TEMP_FIELD:
        return line
    for fault in faults:
        if fault.type == "offset" and active(fault, line):
            fields[TEMP_FIELD] = f"{float(fields[TEMP_FIELD]) + fault.params['celsius']:.4f}"
    return " ".join(fields)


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
