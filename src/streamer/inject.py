"""Apply scenario faults to replayed rows. The scenario file is re-read while the streamer runs."""

import json
import os
import random
from datetime import timedelta
from pathlib import Path

from src.streamer.replay import row_time
from src.streamer.scenario import FAULT_TYPES, Fault, load_scenario

TEMP_FIELD = 4  # date time epoch moteid temperature ...


def active(fault: Fault, line: str) -> bool:
    fields = line.split()
    if fault.sensor != "all" and fields[3] != str(fault.sensor):
        return False
    t = row_time(line)
    return fault.start <= t < fault.start + timedelta(minutes=fault.duration_minutes)


IMPLEMENTED = set(FAULT_TYPES)


def applied(line: str, faults: list[Fault]) -> list[Fault]:
    """Faults that change this row. A row without a temperature is never changed."""
    if len(line.split()) <= TEMP_FIELD:
        return []
    return [f for f in faults if f.type in IMPLEMENTED and active(f, line)]


def inject(line: str, faults: list[Fault]) -> str:
    """Return the row with every active stateless temperature fault applied.

    Stateful faults (`silent`, `stuck`, `corrupt`, `replay`) are handled by `LiveInjector`.
    """
    fields = line.split()
    for fault in applied(line, faults):
        delta = 0.0
        if fault.type in ("offset", "shift_all", "spike"):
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


class LiveInjector:
    """Stateful live fault injector supporting every fault type in `FAULT_TYPES`."""

    def __init__(self, seed: int = 0):
        self._rng = random.Random(seed)
        self._stuck: dict[tuple[str, int], str] = {}
        self._corrupt_idx = 0

    def _corrupt_line(self, fields: list[str]) -> str:
        kind = self._corrupt_idx % 4
        self._corrupt_idx += 1
        damaged = list(fields)
        if kind == 0:
            return " ".join(damaged[:TEMP_FIELD])  # missing temperature and trailing fields
        if kind == 1:
            damaged[3] = "99"  # moteid out of range
        elif kind == 2:
            damaged[0], damaged[1] = "not-a-date", "bad-time"
        else:
            damaged[TEMP_FIELD] = "500.0"  # temperature out of range
        return " ".join(damaged)

    def apply(self, line: str, faults: list[Fault]) -> tuple[list[str], list[Fault]]:
        """Return `(emitted_lines, fired_faults)` for one replayed row."""
        hits = applied(line, faults)
        if not hits:
            return [line], []
        if any(f.type == "silent" for f in hits):
            return [], [f for f in hits if f.type == "silent"]

        fired: list[Fault] = []
        fields = line.split()
        mote = int(fields[3])

        for f in hits:
            if f.type == "stuck":
                key = (f.id, mote)
                if key not in self._stuck:
                    self._stuck[key] = fields[TEMP_FIELD]
                fields[TEMP_FIELD] = self._stuck[key]
                fired.append(f)

        temp_faults = [f for f in hits if f.type in ("offset", "shift_all", "drift", "spike")]
        if temp_faults:
            fields = inject(" ".join(fields), temp_faults).split()
            fired.extend(temp_faults)

        out_line = " ".join(fields)
        for f in hits:
            if f.type == "corrupt" and self._rng.random() < f.params["fraction"]:
                out_line = self._corrupt_line(fields)
                fired.append(f)
                break

        emitted = [out_line]
        replay_faults = [f for f in hits if f.type == "replay"]
        if replay_faults:
            emitted.append(out_line)
            fired.extend(replay_faults)

        return emitted, fired


class TruthLog:
    """What the streamer really changed: per fault, the planned window and the rows it hit."""

    def __init__(self, seed: int):
        self.seed = seed
        self.hits: dict[str, dict] = {}

    def observe_fired(self, line: str, fired: list[Fault]) -> None:
        for f in fired:
            seen = row_time(line).isoformat()
            new = {"first_row": seen, "last_row": None, "rows": 0, "fault": f}
            h = self.hits.setdefault(f.id, new)
            h["last_row"] = seen
            h["rows"] += 1

    def observe(self, line: str, faults: list[Fault]) -> None:
        self.observe_fired(line, applied(line, faults))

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
