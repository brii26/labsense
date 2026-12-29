"""Run the C07 case: 5 percent of the messages are damaged in 4 ways, and every damaged one must
reach the DLQ with a reason while the valid ones are still consumed."""

import argparse
import json
import time
import urllib.request
from itertools import cycle
from pathlib import Path

import psycopg
import pyarrow.parquet as pq

from src.config import get_settings
from src.streamer.publish import KafkaSink, to_message

DEFECTS = ("missing field", "mote id out of range", "bad timestamp", "temperature out of range")


def damage(body: dict, defect: str) -> str:
    body = dict(body)
    if defect == "missing field":
        del body["temperature"]
    elif defect == "mote id out of range":
        body["moteid"] = 99
    elif defect == "bad timestamp":
        body["timestamp"] = "not-a-time"
    else:
        body["temperature"] = 500.0
    return json.dumps(body)


def counts(metrics_url: str) -> dict[str, float]:
    text = urllib.request.urlopen(metrics_url).read().decode()
    return {
        line.split('"')[1]: float(line.split()[-1])
        for line in text.splitlines()
        if line.startswith("labsense_messages_total{")
    }


def metric_value(metrics_url: str, name: str) -> float:
    text = urllib.request.urlopen(metrics_url).read().decode()
    for line in text.splitlines():
        if line.startswith(f"{name} "):
            return float(line.split()[-1])
    return 0.0


def reconcile_raw(
    raw_dir: Path, valid_epochs: set[int], deduped: int = 0
) -> dict[str, int | float]:
    """Count valid C07 messages present in raw Parquet by their unique run epoch."""
    matched: set[int] = set()
    for path in raw_dir.rglob("*.parquet"):
        col = pq.read_table(path, columns=["raw_payload"]).column("raw_payload")
        for payload in col.to_pylist():
            try:
                body = json.loads(payload)
            except (ValueError, TypeError):
                continue
            epoch = body.get("epoch")
            if epoch in valid_epochs:
                matched.add(epoch)
    expected = len(valid_epochs)
    written = len(matched)
    unexplained = max(0, expected - written - deduped)
    ratio = (written / expected) if expected else 1.0
    return {
        "expected_valid": expected,
        "written_valid": written,
        "deduped": deduped,
        "unexplained": unexplained,
        "valid_ratio": ratio,
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--path", type=Path, default=Path("data/raw/data_shared.txt"))
    p.add_argument("--messages", type=int, default=900)
    p.add_argument("--skip", type=int, default=0, help="rows to skip so repeated runs stay fresh")
    p.add_argument("--every", type=int, default=20, help="damage one message in this many")
    p.add_argument("--metrics", default="http://127.0.0.1:8000/metrics")
    p.add_argument("--raw-dir", type=Path, default=None, help="verify >=95% valid rows in Parquet")
    a = p.parse_args()
    s = get_settings()
    rows = []
    skipped = 0
    with open(a.path) as f:
        for line in f:
            if len(line.split()) == 8:
                if skipped < a.skip:
                    skipped += 1
                    continue
                rows.append(line.strip())
            if len(rows) == a.messages:
                break
    before = counts(a.metrics)
    before_dedup = metric_value(a.metrics, "labsense_raw_deduplicated_total")
    sink, kinds, damaged = (
        KafkaSink(s.kafka_bootstrap_servers, s.kafka_readings_topic),
        cycle(DEFECTS),
        {},
    )
    valid_epochs: set[int] = set()
    for i, row in enumerate(rows):
        key, value = to_message(row)
        epoch = 9_000_000 + a.skip + i
        body = json.loads(value) | {"epoch": epoch}
        value = json.dumps(body)
        if (i + 1) % a.every == 0:
            defect = next(kinds)
            value = damage(body, defect)
            damaged[value] = defect
        else:
            valid_epochs.add(epoch)
        sink.producer.produce(sink.topic, key=key, value=value)
        sink.producer.poll(0)
    sink.close()
    want_bad, want_good = len(damaged), len(rows) - len(damaged)
    for _ in range(60):
        now = counts(a.metrics)
        bad = now.get("invalid", 0) - before.get("invalid", 0)
        good = now.get("valid", 0) - before.get("valid", 0)
        if bad >= want_bad and good >= want_good:
            break
        time.sleep(1)
    with psycopg.connect(s.postgres_dsn) as db:
        in_dlq = db.execute(
            "SELECT raw_payload, error_reason FROM dlq WHERE raw_payload = ANY(%s)",
            (list(damaged),),
        ).fetchall()
    reasons = {payload: reason for payload, reason in in_dlq}
    share = want_bad / len(rows)
    print(f"sent {len(rows)} messages, {want_bad} damaged ({share:.1%}), 4 defect types")
    print(f"consumer counted {bad:.0f} invalid, {good:.0f} valid (planned {want_bad}, {want_good})")
    print(f"damaged messages found in the DLQ table: {len(reasons)} of {want_bad}")
    for defect in DEFECTS:
        got = [reasons[v] for v, d in damaged.items() if d == defect and v in reasons]
        print(f"  {defect}: {len(got)} in DLQ, e.g. {got[0] if got else '-'}")
    raw_ok = True
    if a.raw_dir is not None and a.raw_dir.exists():
        time.sleep(2)
        dedup_delta = int(
            metric_value(a.metrics, "labsense_raw_deduplicated_total") - before_dedup
        )
        rec = reconcile_raw(a.raw_dir, valid_epochs, deduped=dedup_delta)
        print(
            f"raw Parquet reconciliation: {rec['written_valid']}/{rec['expected_valid']} valid "
            f"({rec['valid_ratio']:.1%}), deduped={rec['deduped']}, "
            f"unexplained={rec['unexplained']}"
        )
        raw_ok = rec["valid_ratio"] >= 0.95 and rec["unexplained"] == 0
    ok = len(reasons) == want_bad and bad == want_bad and good >= want_good and raw_ok
    print(
        "PASS: every damaged message is in the DLQ and valid rows reconciled" if ok else "FAIL"
    )
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
