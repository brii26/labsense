"""5-minute window features per sensor, built from readings that passed the quality gate."""

import argparse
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


def aggregate(clean: pd.DataFrame) -> pd.DataFrame:
    """One row per sensor and 5-minute window of event time."""
    t = pd.to_datetime(clean["timestamp"])
    g = clean.assign(window_start=t.dt.floor(WINDOW)).groupby(["moteid", "window_start"])
    out = g.agg(
        n_readings=("temperature", "size"),
        temperature_mean=("temperature", "mean"),
        humidity_mean=("humidity", "mean"),
        light_mean=("light", "mean"),
        voltage_mean=("voltage", "mean"),
    )
    return out.reset_index()


def add_temp_diff_nb(table: pd.DataFrame, neighbours: dict[int, list[int]]) -> pd.DataFrame:
    """Add `temp_diff_nb`: window temperature minus the mean of the 5 nearest sensors' temperatures.

    Neighbours without a reading in that window are left out of the mean; a window where none of
    them has data gets NaN.
    """
    wide = table.pivot(index="window_start", columns="moteid", values="temperature_mean")
    diff = pd.DataFrame(index=wide.index, columns=wide.columns, dtype=float)
    for sensor in wide.columns:
        near = [n for n in neighbours.get(int(sensor), []) if n in wide.columns]
        diff[sensor] = wide[sensor] - wide[near].mean(axis=1) if near else np.nan
    long = diff.stack(future_stack=True).rename("temp_diff_nb").reset_index()
    return table.merge(long, on=["moteid", "window_start"], how="left")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--file", type=Path, default=Path("data/splits/stream.txt"))
    p.add_argument("--rows", type=int, default=200_000, help="read only the first rows of the file")
    a = p.parse_args()
    raw = read_readings(a.file, a.rows)
    routed = route(raw)
    table = aggregate(routed["pass"])
    dup = table.duplicated(["moteid", "window_start"]).sum()
    print(f"read {len(raw)} rows from {a.file}; {len(routed['pass'])} passed the gate")
    print(f"window table: {len(table)} rows, {table['moteid'].nunique()} sensors, "
          f"{table['window_start'].nunique()} windows, duplicate (sensor, window) rows: {dup}")
    print(table.head(8).to_string(index=False))


if __name__ == "__main__":
    main()
