"""Quality gate: the 8 rules of docs/quality-rules.md as pandas checks, each with a decision."""

from collections.abc import Callable
from dataclasses import dataclass

import pandas as pd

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
    t = pd.to_datetime(df["timestamp"], errors="coerce")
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
