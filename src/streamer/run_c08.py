"""Run the C08 case: the same chunk of rows is sent to Kafka a second time.

Raw storage must keep one row per (mote, time), and the window features must equal those of a run
without the duplicate."""

import argparse
import glob
import json
import time
from pathlib import Path

import pandas as pd

from src.config import get_settings
from src.features.windows import add_more_features, aggregate
from src.quality.gate import route
from src.streamer.publish import KafkaSink
from src.training.labels import to_frame


def stored_keys(raw_dir: Path) -> pd.Series:
    """The (mote, time) key of every payload in the raw Parquet files."""
    files = glob.glob(str(raw_dir / "**/*.parquet"), recursive=True)
    payloads = pd.concat(pd.read_parquet(f, columns=["raw_payload"]) for f in files)
    bodies = payloads["raw_payload"].map(lambda b: json.loads(b.decode()))
    return bodies.map(lambda d: (d.get("moteid"), d.get("timestamp")))


def send(rows: list[str], sink: KafkaSink) -> None:
    from src.streamer.publish import to_message

    for row in rows:
        key, value = to_message(row)
        sink.producer.produce(sink.topic, key=key, value=value)
        sink.producer.poll(0)
    sink.producer.flush(10)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--path", type=Path, default=Path("data/raw/data_shared.txt"))
    p.add_argument("--raw-dir", type=Path, default=Path("data/raw_store"))
    p.add_argument("--skip", type=int, default=3000, help="rows to skip, so the chunk is new")
    p.add_argument("--messages", type=int, default=900)
    a = p.parse_args()
    s = get_settings()
    with open(a.path) as f:
        rows = [line.strip() for line in f if len(line.split()) == 8][a.skip :]
    rows = rows[: a.messages]
    keys = {(int(r.split()[3]), f"{r.split()[0]}T{r.split()[1]}") for r in rows}
    sink = KafkaSink(s.kafka_bootstrap_servers, s.kafka_readings_topic)

    def stored() -> int:
        return int(stored_keys(a.raw_dir).isin(keys).sum())

    before = stored()
    send(rows, sink)
    time.sleep(12)
    once = stored()
    send(rows, sink)
    time.sleep(12)
    twice = stored()
    plain = aggregate(route(to_frame(rows))["pass"])
    doubled = aggregate(route(to_frame(rows + rows))["pass"])
    same = add_more_features(plain, route(to_frame(rows))["pass"]).equals(
        add_more_features(doubled, route(to_frame(rows + rows))["pass"])
    )
    print(f"chunk: {len(rows)} rows, {len(keys)} distinct (mote, time) keys")
    print(f"raw rows with these keys: {before} before, {once} after one send, {twice} after replay")
    print(f"window features with and without the duplicate: {'same' if same else 'different'}")
    ok = once == len(keys) and twice == once and same
    print("PASS: one stored row per key and identical features" if ok else "FAIL")
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
