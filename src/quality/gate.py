"""Quality gate: the 8 rules of docs/quality-rules.md as pandas checks, each with a decision."""

from collections.abc import Callable
from dataclasses import dataclass

import pandas as pd
from prometheus_client import CollectorRegistry, Gauge

from src.metrics_push import push

WINDOW = ("2004-02-28", "2004-04-05")
COLUMNS = ["moteid", "timestamp", "epoch", "temperature", "humidity", "light", "voltage"]


@dataclass(frozen=True)
class Rule:
    number: int
    name: str
    decision: str  # "quarantine", "drop" or "pass"
    fails: Callable[[pd.DataFrame], pd.Series]  # True where a row breaks the rule


def _bad_range(col: str, low: float, high: float | None = None):
    def fails(df: pd.DataFrame) -> pd.Series:
        bad = df[col].isna() | (df[col] < low)
        return bad | (df[col] > high) if high is not None else bad

    return fails


def _bad_timestamp(df: pd.DataFrame) -> pd.Series:
    t = pd.to_datetime(df["timestamp"], errors="coerce", format="mixed")
    end = pd.Timestamp(WINDOW[1]) + pd.Timedelta(days=1)
    return t.isna() | (t < pd.Timestamp(WINDOW[0])) | (t >= end)


RULES = [
    Rule(1, "moteid_in_1_to_54", "quarantine", _bad_range("moteid", 1, 54)),
    Rule(2, "timestamp_in_dataset_window", "quarantine", _bad_timestamp),
    Rule(3, "temperature_in_minus40_to_60", "quarantine", _bad_range("temperature", -40, 60)),
    Rule(4, "humidity_in_0_to_100", "quarantine", _bad_range("humidity", 0, 100)),
    Rule(5, "voltage_in_0_to_3_5", "quarantine", _bad_range("voltage", 0, 3.5)),
    Rule(6, "light_not_negative", "quarantine", _bad_range("light", 0)),
    Rule(7, "no_repeat_of_sensor_time", "drop", lambda d: d.duplicated(["moteid", "timestamp"])),
    Rule(8, "voltage_at_least_2_1", "pass", _bad_range("voltage", 2.1)),
]


def route(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """Split a batch into `pass`, `quarantine` (with its `rule`) and `drop`.

    The first failed quarantine rule decides; a row that only repeats an earlier one is dropped.
    Rules whose decision is `pass` never remove a row.
    """
    quarantine_rule = pd.Series(0, index=df.index)
    for r in RULES:
        if r.decision == "quarantine":
            hit = r.fails(df) & (quarantine_rule == 0)
            quarantine_rule[hit] = r.number
    dropped = pd.Series(False, index=df.index)
    for r in RULES:
        if r.decision == "drop":
            dropped |= r.fails(df)
    is_quarantined = quarantine_rule > 0
    is_dropped = dropped & ~is_quarantined
    return {
        "pass": df[~is_quarantined & ~is_dropped],
        "quarantine": df[is_quarantined].assign(rule=quarantine_rule[is_quarantined]),
        "drop": df[is_dropped],
    }


GATE_REGISTRY = CollectorRegistry()
VALIDITY = Gauge(
    "labsense_gate_validity_ratio",
    "Rows that passed the gate over rows received",
    registry=GATE_REGISTRY,
)
COMPLETENESS = Gauge(
    "labsense_gate_completeness_ratio",
    "Sensor and 5-minute window cells with a passed row over all cells in the batch's span",
    registry=GATE_REGISTRY,
)
VALID_ROWS = Gauge(
    "labsense_gate_valid_rows",
    "Rows that passed the quality gate in the last run",
    registry=GATE_REGISTRY,
)
TOTAL_ROWS = Gauge(
    "labsense_gate_total_rows",
    "Total rows evaluated by the quality gate in the last run",
    registry=GATE_REGISTRY,
)
PRESENT_CELLS = Gauge(
    "labsense_gate_present_cells",
    "Sensor and 5-minute window cells with a passed row in the last run",
    registry=GATE_REGISTRY,
)
EXPECTED_CELLS = Gauge(
    "labsense_gate_expected_cells",
    "Expected sensor and 5-minute window cells in the last run",
    registry=GATE_REGISTRY,
)
WINDOW_MINUTES = 5


def export_slis(routed: dict[str, pd.DataFrame]) -> tuple[float, float]:
    """Set and return (validity, completeness) for one gate run.

    validity = passed rows / all rows. completeness = (sensor, 5-minute window) cells holding at
    least one passed row / (sensors in passed rows x windows between their first and last row).
    """
    total = sum(len(part) for part in routed.values())
    passed = routed["pass"]
    valid_rows = len(passed)
    validity = valid_rows / total if total else float("nan")
    if passed.empty:
        cells = 0
        expected_cells = 0
        completeness = 0.0
    else:
        times = pd.to_datetime(passed["timestamp"], format="mixed")
        windows = times.dt.floor(f"{WINDOW_MINUTES}min")
        n_windows = int((windows.max() - windows.min()) / pd.Timedelta(minutes=WINDOW_MINUTES)) + 1
        cells = len(set(zip(passed["moteid"], windows, strict=True)))
        expected_cells = int(passed["moteid"].nunique()) * n_windows
        completeness = cells / expected_cells
    VALID_ROWS.set(valid_rows)
    TOTAL_ROWS.set(total)
    PRESENT_CELLS.set(cells)
    EXPECTED_CELLS.set(expected_cells)
    VALIDITY.set(validity)
    COMPLETENESS.set(completeness)
    push("quality-gate", registry=GATE_REGISTRY)
    return validity, completeness


def write_quarantine(db, rows: pd.DataFrame, partition_key: str) -> None:
    """Insert quarantined rows into the `quarantine` table with the rule name that caught them."""
    names = {r.number: r.name for r in RULES}
    for _, row in rows.iterrows():
        payload = row.drop("rule").to_json(date_format="iso")
        ts = pd.to_datetime(row["timestamp"], errors="coerce")
        db.execute(
            "INSERT INTO quarantine (partition_key, rule_name, moteid, event_time, raw_payload)"
            " VALUES (%s, %s, %s, %s, %s::jsonb)",
            (
                partition_key,
                names[int(row["rule"])],
                int(row["moteid"]) if pd.notna(row["moteid"]) else None,
                None if pd.isna(ts) else ts.to_pydatetime(),
                payload,
            ),
        )


def run_rules(df: pd.DataFrame, numbers: range | list[int]) -> pd.DataFrame:
    """One line per rule: rows that failed. Does not change the batch."""
    return pd.DataFrame(
        [
            {
                "rule": r.number,
                "name": r.name,
                "decision": r.decision,
                "failed_rows": int(r.fails(df).sum()),
                "result": "PASS" if not r.fails(df).any() else "FAIL",
            }
            for r in RULES
            if r.number in numbers
        ]
    )
