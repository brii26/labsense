"""Run the C07 case: 5 percent of the messages are damaged in 4 ways, and every damaged one must
reach the DLQ with a reason while the valid ones are still consumed."""

import argparse
import json
import time
import urllib.request
from itertools import cycle
from pathlib import Path

import psycopg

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


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--path", type=Path, default=Path("data/raw/data_shared.txt"))
    p.add_argument("--messages", type=int, default=900)
    p.add_argument("--every", type=int, default=20, help="damage one message in this many")
    p.add_argument("--metrics", default="http://127.0.0.1:8000/metrics")
    a = p.parse_args()
    s = get_settings()
    rows = []
    with open(a.path) as f:
        for line in f:
            if len(line.split()) == 8:
                rows.append(line.strip())
            if len(rows) == a.messages:
                break
    before = counts(a.metrics)
    sink, kinds, damaged = (
        KafkaSink(s.kafka_bootstrap_servers, s.kafka_readings_topic),
        cycle(DEFECTS),
        {},
    )
    for i, row in enumerate(rows):
        key, value = to_message(row)
        body = json.loads(value) | {"epoch": 9_000_000 + i}
        value = json.dumps(body)
        if (i + 1) % a.every == 0:
            defect = next(kinds)
            value = damage(body, defect)
            damaged[value] = defect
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
    ok = len(reasons) == want_bad and bad == want_bad and good >= want_good
    print(
        "PASS: every damaged message is in the DLQ and the consumer kept running" if ok else "FAIL"
    )
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
