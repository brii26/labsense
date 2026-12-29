"""5-minute window features per sensor, built from readings that passed the quality gate."""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

from src.quality.gate import COLUMNS, route

RAW_COLUMNS = ["date", "time", "epoch", "moteid", "temperature", "humidity", "light", "voltage"]
WINDOW = "5min"
NEIGHBOURS = 5


def read_readings(path: Path, nrows: int | None = None) -> pd.DataFrame:
    """Read a raw readings file (whitespace separated, 8 columns) into gate columns."""
    df = pd.read_csv(path, sep=r"\s+", names=RAW_COLUMNS, nrows=nrows, on_bad_lines="skip")
    df["timestamp"] = df["date"] + " " + df["time"]
    return df[COLUMNS]


def read_locations(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, sep=r"\s+", names=["moteid", "x", "y"]).set_index("moteid")


def nearest(locations: pd.DataFrame, k: int = NEIGHBOURS) -> dict[int, list[int]]:
    """For each sensor the k closest other sensors by distance on the lab floor plan."""
    xy = locations[["x", "y"]].to_numpy()
    dist = np.linalg.norm(xy[:, None, :] - xy[None, :, :], axis=2)
    ids = locations.index.to_numpy()
    return {
        int(ids[i]): [int(j) for j in ids[np.argsort(dist[i])[1 : k + 1]]] for i in range(len(ids))
    }


def unique(readings: pd.DataFrame) -> pd.DataFrame:
    """Keep the first reading of each sensor and time, so a replayed batch changes nothing."""
    return readings.drop_duplicates(["moteid", "timestamp"])


def aggregate(clean: pd.DataFrame) -> pd.DataFrame:
    """One row per sensor and 5-minute window of event time."""
    clean = unique(clean)
    t = pd.to_datetime(clean["timestamp"], format="mixed")
    g = clean.assign(window_start=t.dt.floor(WINDOW)).groupby(["moteid", "window_start"])
    out = g.agg(
        n_readings=("temperature", "size"),
        temperature_mean=("temperature", "mean"),
        humidity_mean=("humidity", "mean"),
        light_mean=("light", "mean"),
        voltage_mean=("voltage", "mean"),
    )
    return out.reset_index()


def add_more_features(table: pd.DataFrame, readings: pd.DataFrame) -> pd.DataFrame:
    """Add `temperature_std`, `temp_delta_prev`, `humidity_range` (formulas: docs/features.md)."""
    readings = unique(readings)
    t = pd.to_datetime(readings["timestamp"], format="mixed")
    g = readings.assign(window_start=t.dt.floor(WINDOW)).groupby(["moteid", "window_start"])
    extra = pd.DataFrame(
        {
            "temperature_std": g["temperature"].std(),
            "humidity_range": g["humidity"].max() - g["humidity"].min(),
        }
    ).reset_index()
    out = table.merge(extra, on=["moteid", "window_start"], how="left")
    out = out.sort_values(["moteid", "window_start"])
    prev = out.groupby("moteid")["temperature_mean"].shift(1)
    gap = out.groupby("moteid")["window_start"].diff() == pd.Timedelta(WINDOW)
    out["temp_delta_prev"] = (out["temperature_mean"] - prev).where(gap)
    return out.reset_index(drop=True)


def fit_sensor_baselines(table: pd.DataFrame) -> dict[int, float]:
    """Per-sensor median `temp_diff_nb` on clean training windows (zero future leakage)."""
    if table.empty or "temp_diff_nb" not in table.columns:
        return {}
    medians = table.groupby("moteid")["temp_diff_nb"].median().dropna()
    return {int(mote): float(val) for mote, val in medians.items()}


def apply_sensor_baselines(
    table: pd.DataFrame, sensor_baselines: dict[int, float] | None
) -> pd.DataFrame:
    """Center `temp_diff_nb` by each sensor's training baseline so warm/dry spots stay near 0."""
    if not sensor_baselines or table.empty or "temp_diff_nb" not in table.columns:
        return table
    out = table.copy()
    offset = out["moteid"].map(sensor_baselines).fillna(0.0)
    out["temp_diff_nb"] = out["temp_diff_nb"] - offset
    return out


def save_sensor_baselines(baselines: dict[int, float], path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({str(k): v for k, v in sorted(baselines.items())}, indent=2) + "\n")
    return path


def load_sensor_baselines(path: Path) -> dict[int, float]:
    if not path.exists():
        return {}
    raw = json.loads(path.read_text())
    return {int(k): float(v) for k, v in raw.items()}


def add_temp_diff_nb(
    table: pd.DataFrame,
    neighbours: dict[int, list[int]],
    sensor_baselines: dict[int, float] | None = None,
) -> pd.DataFrame:
    """Add `temp_diff_nb` (against the median of the 5 nearest sensors) and `temp_diff_nb_trend`.

    Neighbours without a reading in that window are left out of the median; a window where none of
    them has data gets NaN. Optional `sensor_baselines` (fitted on training data only) centers
    per-sensor microclimate offsets. `temp_diff_nb_trend` compares the current window against the
    mean of the sensor's previous 6 windows (strictly past-only, point-in-time safe).
    """
    wide = table.pivot(index="window_start", columns="moteid", values="temperature_mean")
    diff = pd.DataFrame(index=wide.index, columns=wide.columns, dtype=float)
    for sensor in wide.columns:
        near = [n for n in neighbours.get(int(sensor), []) if n in wide.columns]
        diff[sensor] = wide[sensor] - wide[near].median(axis=1) if near else np.nan
    long = diff.stack(future_stack=True).rename("temp_diff_nb").reset_index()
    out = table.merge(long, on=["moteid", "window_start"], how="left")
    out = apply_sensor_baselines(out, sensor_baselines)
    out = out.sort_values(["moteid", "window_start"]).reset_index(drop=True)
    prev_roll = out.groupby("moteid")["temp_diff_nb"].transform(
        lambda s: s.shift(1).rolling(6, min_periods=1).mean()
    )
    out["temp_diff_nb_trend"] = out["temp_diff_nb"] - prev_roll
    return out


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--file", type=Path, default=Path("data/splits/stream.txt"))
    p.add_argument("--rows", type=int, default=200_000, help="read only the first rows of the file")
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--out", type=Path, help="write the window table as Parquet")
    a = p.parse_args()
    raw = read_readings(a.file, a.rows)
    routed = route(raw)
    table = add_more_features(aggregate(routed["pass"]), routed["pass"])
    dup = table.duplicated(["moteid", "window_start"]).sum()
    if a.locations.exists():
        table = add_temp_diff_nb(table, nearest(read_locations(a.locations)))
    if a.out:
        a.out.parent.mkdir(parents=True, exist_ok=True)
        table.to_parquet(a.out, index=False)
    print(f"read {len(raw)} rows from {a.file}; {len(routed['pass'])} passed the gate")
    print(f"window table: {len(table)} rows, {table['moteid'].nunique()} sensors, "
          f"{table['window_start'].nunique()} windows, duplicate (sensor, window) rows: {dup}")
    shown = ["moteid", "window_start", "temperature_mean", "temp_diff_nb", "temperature_std",
             "temp_delta_prev", "humidity_range"]
    print(table[[c for c in shown if c in table.columns]].dropna().head(8).to_string(index=False))


if __name__ == "__main__":
    main()
