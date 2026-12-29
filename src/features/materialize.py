"""Feast feature store helpers: write offline Parquet, apply, materialize, and fetch online."""

import argparse
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
from feast import FeatureStore

from feast_repo.features import sensor, window_features
from src.training.train import FEATURES

ONLINE_REFS = [f"window_5min:{f}" for f in FEATURES]


def write_offline_features(table: pd.DataFrame, path: Path) -> Path:
    """Write 5-minute window features to Parquet with UTC `window_start` for Feast offline store."""
    out = table.copy()
    ts = pd.to_datetime(out["window_start"], format="mixed")
    if ts.dt.tz is None:
        ts = ts.dt.tz_localize("UTC")
    else:
        ts = ts.dt.tz_convert("UTC")
    out["window_start"] = ts
    out["moteid"] = out["moteid"].astype("int64")
    path.parent.mkdir(parents=True, exist_ok=True)
    out.to_parquet(path, index=False)
    return path


def materialize_features(
    repo_path: Path = Path("feast_repo"),
    start: datetime | None = None,
    end: datetime | None = None,
) -> FeatureStore:
    """Apply Feast definitions and materialize features into the online store idempotently."""
    store = FeatureStore(repo_path=str(repo_path))
    store.apply([sensor, window_features])
    end_ts = end or datetime.now(UTC)
    if start is not None:
        store.materialize(start, end_ts)
    else:
        store.materialize_incremental(end_ts)
    return store


def fetch_online_features(
    store: FeatureStore, moteids: list[int]
) -> list[dict]:
    """Fetch latest feature vectors per sensor from Feast online store with identical names."""
    entity_rows = [{"moteid": int(m)} for m in moteids]
    resp = store.get_online_features(features=ONLINE_REFS, entity_rows=entity_rows).to_dict()
    n = len(moteids)
    out = []
    for i in range(n):
        row = {"moteid": int(resp["moteid"][i])}
        for f in FEATURES:
            row[f] = resp[f][i]
        out.append(row)
    return out


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--repo", type=Path, default=Path("feast_repo"))
    p.add_argument("--start", type=datetime.fromisoformat, default=None)
    p.add_argument("--end", type=datetime.fromisoformat, default=None)
    a = p.parse_args()
    materialize_features(a.repo, start=a.start, end=a.end)
    print(f"Feast apply and materialization completed for {a.repo}")


if __name__ == "__main__":
    main()
