"""Turn scored windows into fault alerts and post them to the receiver."""

import json
import urllib.request

import pandas as pd

from src.alert_receiver.payload import Alert, Deviation, Location, alert_id
from src.features.windows import apply_sensor_baselines
from src.serving.client import call
from src.training.train import FEATURES

DEVIATION_Z = 3.0  # a feature deviates when it is this many robust deviations from the batch


def records(table: pd.DataFrame) -> list[dict]:
    """Window rows as JSON-safe dicts: missing values become null."""
    out = []
    for row in table.to_dict("records"):
        clean = {f: (None if pd.isna(row.get(f)) else float(row[f])) for f in FEATURES}
        out.append({"moteid": int(row["moteid"])} | clean)
    return out


def deviating(row: dict, batch: pd.DataFrame) -> list[Deviation]:
    """Features of one window that stand far from the same feature across the batch."""
    found = []
    for f in FEATURES:
        value = row[f]
        if value is None or batch[f].dropna().empty:
            continue
        median = batch[f].median()
        mad = (batch[f] - median).abs().median() or 1e-9
        if abs(value - median) / (1.4826 * mad) >= DEVIATION_Z:
            found.append(Deviation(feature=f, value=round(value, 4)))
    return found


def build_alerts(
    table: pd.DataFrame, base: str, locations: pd.DataFrame
) -> tuple[list[Alert], int]:
    """Score every window with the running service; one Alert per window flagged as a fault."""
    info = json.loads(call(base, "/info", {}))
    raw_baselines = info.get("sensor_baselines") or {}
    if raw_baselines:
        baselines = {int(k): float(v) for k, v in raw_baselines.items()}
        table = apply_sensor_baselines(table, baselines)
    rows = records(table)
    answers = json.loads(call(base, "/predict", {"windows": rows}))
    alerts = []
    for window, row, answer in zip(table.to_dict("records"), rows, answers, strict=True):
        if not answer["is_fault"]:
            continue
        sensor = int(row["moteid"])
        x, y = locations.loc[sensor, ["x", "y"]]
        alerts.append(
            Alert(
                alert_id=alert_id(sensor, window["window_start"]),
                moteid=sensor,
                location=Location(x=float(x), y=float(y)),
                window_start=window["window_start"].to_pydatetime(),
                fault_score=min(max(answer["fault_score"], 0.0), 1.0),
                threshold=info["threshold"],
                deviating_features=deviating(row, table),
                model_version=info["model_version"],
            )
        )
    return alerts, info["model_version"]


def post(url: str, alert: Alert) -> int:
    request = urllib.request.Request(
        url,
        data=alert.model_dump_json().encode(),
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return response.status
