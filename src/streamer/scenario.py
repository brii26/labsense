"""Scenario file: a JSON list of faults to inject. Format table: docs/specs/scenario-format.md."""

import json
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

# fault type -> parameters it requires
FAULT_TYPES: dict[str, tuple[str, ...]] = {
    "offset": ("celsius",),
    "drift": ("celsius_per_hour", "max_celsius"),
    "stuck": (),
    "silent": (),
    "spike": ("celsius",),
    "shift_all": ("celsius",),
    "corrupt": ("fraction",),
    "replay": (),
}
ALL_SENSORS = "all"


class ScenarioError(ValueError):
    pass


@dataclass(frozen=True)
class Fault:
    id: str
    type: str
    sensor: int | str
    start: datetime
    duration_minutes: float
    params: dict[str, float] = field(default_factory=dict)


def parse_fault(raw: dict, index: int) -> Fault:
    where = f"fault #{index}"
    for key in ("id", "type", "sensor", "start", "duration_minutes"):
        if key not in raw:
            raise ScenarioError(f"{where}: missing '{key}'")
    where = f"fault '{raw['id']}'"
    if raw["type"] not in FAULT_TYPES:
        valid = sorted(FAULT_TYPES)
        raise ScenarioError(f"{where}: unknown type '{raw['type']}', use one of {valid}")
    sensor = raw["sensor"]
    if sensor != ALL_SENSORS and not (isinstance(sensor, int) and sensor > 0):
        raise ScenarioError(f"{where}: sensor must be a positive mote id or '{ALL_SENSORS}'")
    try:
        start = datetime.fromisoformat(raw["start"])
    except (TypeError, ValueError):
        raise ScenarioError(f"{where}: start '{raw['start']}' is not an ISO date time") from None
    if not isinstance(raw["duration_minutes"], (int, float)) or raw["duration_minutes"] <= 0:
        raise ScenarioError(f"{where}: duration_minutes must be a positive number")
    params = raw.get("params", {})
    missing = [p for p in FAULT_TYPES[raw["type"]] if p not in params]
    if missing:
        raise ScenarioError(f"{where}: type '{raw['type']}' needs params {missing}")
    return Fault(raw["id"], raw["type"], sensor, start, float(raw["duration_minutes"]), params)


def load_scenario(path: Path) -> list[Fault]:
    try:
        raw = json.loads(Path(path).read_text())
    except json.JSONDecodeError as e:
        raise ScenarioError(f"not valid JSON: {e}") from None
    if not isinstance(raw, list):
        raise ScenarioError("a scenario file is a JSON list of faults")
    faults = [parse_fault(r, i) for i, r in enumerate(raw)]
    ids = [f.id for f in faults]
    if len(ids) != len(set(ids)):
        raise ScenarioError("fault ids must be unique")
    return faults
