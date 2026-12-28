"""Point-in-time check: a feature at time T must not change when readings after T are removed."""

from collections.abc import Callable

import pandas as pd

from src.features.windows import WINDOW, add_more_features, aggregate

FEATURES = ["temperature_mean", "temperature_std", "humidity_range", "temp_delta_prev"]


def build(readings: pd.DataFrame) -> pd.DataFrame:
    return add_more_features(aggregate(readings), readings)


def future_dependence(
    builder: Callable[[pd.DataFrame], pd.DataFrame], readings: pd.DataFrame, cut: str
) -> pd.DataFrame:
    """Rows whose features differ once readings at or after `cut` are removed.

    Only windows that end at or before `cut` are compared; a clean feature builder returns none.
    """
    t = pd.to_datetime(readings["timestamp"], format="mixed")
    full = builder(readings)
    early = builder(readings[t < pd.Timestamp(cut)])
    key = ["moteid", "window_start"]
    window_end = full["window_start"] + pd.Timedelta(WINDOW)
    full = full[window_end <= pd.Timestamp(cut)]
    both = full.merge(early, on=key, suffixes=("", "_early"))
    differs = pd.Series(False, index=both.index)
    for f in FEATURES:
        a, b = both[f], both[f + "_early"]
        differs |= ~((a - b).abs() < 1e-9) & ~(a.isna() & b.isna())
    return both.loc[differs, key + FEATURES]
