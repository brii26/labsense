# Chaos C08: replayed rows

Case (proposal III.3): the same chunk of 900 messages is sent a second time; stored rows and
features must not double, and feature values must equal those of a run without the duplicate.
Result row: [chaos-c08.csv](chaos-c08.csv).

## Re-run against live Docker Compose stack (2026-12-30)

`docker compose exec -T -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 airflow uv run --no-dev python -m src.streamer.run_c08 --path /data/raw/data_shared.txt --skip 20000 --messages 900 --raw-dir /raw_live/raw`

| Step | Raw Parquet rows with the 900 distinct `(moteid, timestamp)` keys |
|:---|---:|
| Before send | 0 |
| After first send | 900 |
| After duplicate replay | 900 |

- Window features with and without the duplicate: **identical**.
- Verified against the live Docker `labsense-consumer` writing to `/raw_live/raw` (`raw_data` volume),
  and also covered by `tests/test_dedup.py` (passed in 121/121 pytest suite). Exits 0 (`PASS`).

## Against the case

- Outcome: **met**. Deduplication holds both at `RawWriter` (`seen` key tracking) and at quality gate
  Rule 7 (`no_repeat_of_sensor_time`, decision `drop`).
- Stop condition (raw data lost or duplicate reaching features): **not hit**.
