"""Live scorer: wires raw Parquet written by ingestion into gate, features, BentoML, and alerts."""

import argparse
import json
import logging
import time
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from src.alert_receiver.detect import build_alerts, post
from src.features.windows import (
    add_more_features,
    add_temp_diff_nb,
    aggregate,
    nearest,
    read_locations,
)
from src.quality.gate import COLUMNS, route

log = logging.getLogger(__name__)


def read_raw_parquet(raw_dir: Path) -> pd.DataFrame:
    """Decode JSON reading payloads from raw Parquet files, skipping malformed rows."""
    rows: list[dict] = []
    if not raw_dir.exists():
        return pd.DataFrame(columns=COLUMNS)
    for path in sorted(raw_dir.rglob("*.parquet")):
        col = pq.read_table(path, columns=["raw_payload"]).column("raw_payload")
        for payload in col.to_pylist():
            try:
                body = json.loads(payload)
            except (ValueError, TypeError):
                continue
            if isinstance(body, dict) and all(k in body for k in COLUMNS):
                rows.append({k: body[k] for k in COLUMNS})
    if not rows:
        return pd.DataFrame(columns=COLUMNS)
    df = pd.DataFrame(rows, columns=COLUMNS)
    for col_name in ("temperature", "humidity", "light", "voltage"):
        df[col_name] = pd.to_numeric(df[col_name], errors="coerce")
    return df


def build_live_windows(raw_dir: Path, locations: pd.DataFrame) -> pd.DataFrame:
    """Gate raw Parquet rows and compute 5-minute window features with neighbour differences."""
    raw = read_raw_parquet(raw_dir)
    if raw.empty:
        return pd.DataFrame()
    clean = route(raw)["pass"]
    if clean.empty:
        return pd.DataFrame()
    table = add_more_features(aggregate(clean), clean)
    return add_temp_diff_nb(table, nearest(locations))


class LiveScorer:
    """Polls raw Parquet partitions, scores unseen 5-minute windows, and posts fault alerts."""

    def __init__(
        self,
        raw_dir: Path,
        locations: pd.DataFrame,
        service_url: str,
        webhook_url: str | None = None,
        send_alerts: bool = True,
    ):
        self.raw_dir = Path(raw_dir)
        self.locations = locations
        self.service_url = service_url
        self.webhook_url = webhook_url
        self.send_alerts = send_alerts
        self.scored_windows: set[tuple[int, pd.Timestamp]] = set()
        self.scored_counts: dict[tuple[int, pd.Timestamp], int] = {}

    def step(self) -> dict:
        """Build features from raw Parquet and score new or newly updated windows."""
        table = build_live_windows(self.raw_dir, self.locations)
        if table.empty:
            return {"windows_scored": 0, "alerts": [], "sent": 0, "model_version": None}
        keys = list(zip(table["moteid"].astype(int), table["window_start"], strict=True))
        counts = [int(n) for n in table["n_readings"]]
        mask = [self.scored_counts.get(k) != n for k, n in zip(keys, counts, strict=True)]
        unseen = table.loc[mask].reset_index(drop=True)
        if unseen.empty:
            return {"windows_scored": 0, "alerts": [], "sent": 0, "model_version": None}

        alerts, version = build_alerts(unseen, self.service_url, self.locations)
        sent = 0
        if self.send_alerts and self.webhook_url:
            for al in alerts:
                if post(self.webhook_url, al) in (200, 201):
                    sent += 1
        for k, n in zip(keys, counts, strict=True):
            self.scored_windows.add(k)
            self.scored_counts[k] = n
        return {
            "windows_scored": len(unseen),
            "alerts": alerts,
            "sent": sent,
            "model_version": version,
        }


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    p.add_argument("--locations", type=Path, default=Path("data/raw/mote_locs.txt"))
    p.add_argument("--service", default="http://127.0.0.1:3000")
    p.add_argument("--webhook", default="http://127.0.0.1:8001/alerts")
    p.add_argument("--interval", type=float, default=5.0)
    p.add_argument("--once", action="store_true")
    p.add_argument("--no-send", action="store_true")
    a = p.parse_args()
    scorer = LiveScorer(
        a.raw_dir,
        read_locations(a.locations),
        a.service,
        webhook_url=a.webhook,
        send_alerts=not a.no_send,
    )
    while True:
        out = scorer.step()
        if out["windows_scored"]:
            log.info(
                "scored %d new windows (v%s), %d alerts (%d sent)",
                out["windows_scored"],
                out["model_version"],
                len(out["alerts"]),
                out["sent"],
            )
        if a.once:
            break
        time.sleep(a.interval)


if __name__ == "__main__":
    main()
