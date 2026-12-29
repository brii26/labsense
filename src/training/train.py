"""First model: XGBoost on 5-minute window features, scored by F1 on the canary split."""

import argparse
import hashlib
import json
from pathlib import Path

import pandas as pd
from sklearn.metrics import f1_score, precision_score, recall_score
from xgboost import XGBClassifier

from src.features.windows import (
    WINDOW,
    add_more_features,
    add_temp_diff_nb,
    aggregate,
    fit_sensor_baselines,
    nearest,
    read_locations,
)
from src.quality.gate import route
from src.training.labels import apply_and_label, make_scenario, read_lines, to_frame

FEATURES = [
    "n_readings",
    "temperature_mean",
    "humidity_mean",
    "light_mean",
    "voltage_mean",
    "temperature_std",
    "humidity_range",
    "temp_delta_prev",
    "temp_diff_nb",
    "temp_diff_nb_trend",
]

# What the model reads: only values relative to the sensor's own window and its neighbours, so a
# room-wide shift of every sensor (C05) does not look like a fault. FEATURES stays the full set.
MODEL_FEATURES = [
    "n_readings",
    "temperature_std",
    "humidity_range",
    "temp_delta_prev",
    "temp_diff_nb",
    "temp_diff_nb_trend",
]


def clean_window_table(lines: list[str], neighbours: dict) -> pd.DataFrame:
    """Window features on clean gated rows with no injected faults (used to fit baselines)."""
    clean = route(to_frame(lines))["pass"]
    table = add_more_features(aggregate(clean), clean)
    return add_temp_diff_nb(table, neighbours)


def window_table(
    lines: list[str],
    seed: int,
    faults: int,
    neighbours: dict,
    sensor_baselines: dict[int, float] | None = None,
) -> pd.DataFrame:
    """Window features with a `label` that is 1 when any row of the window lies in a fault.

    Natural faults are left to the quality gate: only rows that pass it are used, so the label
    carries the injected faults alone.
    """
    clean = route(to_frame(lines))["pass"]
    scenario = make_scenario(lines, faults, seed)
    rows = apply_and_label(clean, scenario)
    table = add_more_features(aggregate(rows), rows)
    t = pd.to_datetime(rows["timestamp"], format="mixed").dt.floor(WINDOW)
    label = rows.assign(window_start=t).groupby(["moteid", "window_start"])["label"].max()
    table = table.merge(label.reset_index(), on=["moteid", "window_start"])
    return add_temp_diff_nb(table, neighbours, sensor_baselines=sensor_baselines)


def data_version(lines: list[str]) -> str:
    return hashlib.sha256("\n".join(lines).encode()).hexdigest()[:12]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--train", type=Path, default=Path("data/splits/train.txt"))
    p.add_argument("--canary", type=Path, default=Path("data/splits/canary.txt"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--rows", type=int, default=100_000, help="rows read from each split")
    p.add_argument("--faults", type=int, default=40)
    p.add_argument("--train-seed", type=int, default=7)
    p.add_argument("--canary-seed", type=int, default=11)
    p.add_argument("--out", type=Path, default=Path("data/models/xgb-first"))
    a = p.parse_args()
    near = nearest(read_locations(a.locations))
    train_lines = read_lines(a.train, a.rows)
    canary_lines = read_lines(a.canary, a.rows)
    baselines = fit_sensor_baselines(clean_window_table(train_lines, near))
    train = window_table(train_lines, a.train_seed, a.faults, near, sensor_baselines=baselines)
    canary = window_table(canary_lines, a.canary_seed, a.faults, near, sensor_baselines=baselines)
    positives = int(train["label"].sum())
    model = XGBClassifier(
        n_estimators=200,
        max_depth=4,
        learning_rate=0.1,
        scale_pos_weight=(len(train) - positives) / max(positives, 1),
        n_jobs=2,
        random_state=0,
    )
    model.fit(train[MODEL_FEATURES], train["label"])
    predicted = model.predict(canary[MODEL_FEATURES])
    result = {
        "model": "xgboost",
        "f1": round(float(f1_score(canary["label"], predicted)), 4),
        "precision": round(float(precision_score(canary["label"], predicted)), 4),
        "recall": round(float(recall_score(canary["label"], predicted)), 4),
        "train_windows": len(train),
        "train_faulty_windows": positives,
        "canary_windows": len(canary),
        "canary_faulty_windows": int(canary["label"].sum()),
        "train_data_version": data_version(train_lines),
        "canary_data_version": data_version(canary_lines),
        "train_seed": a.train_seed,
        "canary_seed": a.canary_seed,
        "features": MODEL_FEATURES,
    }
    a.out.parent.mkdir(parents=True, exist_ok=True)
    model.save_model(str(a.out.with_suffix(".json")))
    a.out.with_suffix(".metrics.json").write_text(json.dumps(result, indent=2))
    print(
        f"train: {len(train)} windows ({positives} faulty), data {result['train_data_version']}"
    )
    print(
        f"canary: {len(canary)} windows ({result['canary_faulty_windows']} faulty), "
        f"data {result['canary_data_version']}"
    )
    print(f"F1 on the canary set: {result['f1']} "
          f"(precision {result['precision']}, recall {result['recall']})")


if __name__ == "__main__":
    main()
