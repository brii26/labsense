# Chaos C07: corrupt messages

Case (proposal III.3): 5% of messages are damaged in 4 ways; every damaged one must reach the DLQ
with a field-level reason matching the truth log, and at least 95% of valid messages must be written
to raw Parquet without stopping the consumer. Result row: [chaos-c07.csv](chaos-c07.csv).

## Re-run with raw Parquet reconciliation and live streamer injection (2026-12-30)

1. **Deterministic 900-message run with full raw Parquet reconciliation (`run_c07`):**
   `docker compose exec -T -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 airflow uv run --no-dev python -m src.streamer.run_c07 --path /data/raw/data_shared.txt --skip 10000 --messages 900 --metrics http://consumer:8000/metrics --raw-dir /raw_live/raw`

| Defect | Damaged | In Postgres DLQ | Reason recorded (example) |
|:---|---:|---:|:---|
| Missing field | 12 | 12 | `temperature: missing` |
| Mote id out of range | 11 | 11 | `moteid: less_than_equal` |
| Bad timestamp | 11 | 11 | `timestamp: datetime_from_date_parsing` |
| Temperature out of range | 11 | 11 | `temperature: less_than_equal` |
| **Total** | **45** | **45** | |

- Consumer metrics moved by `45` invalid and `855` valid (exact match).
- **Raw Parquet reconciliation:** `855/855` valid messages present (**100.0%**, `deduped=10`,
  `unexplained=0`). Exits 0 (`PASS`).

2. **Live streamer injection via `LiveInjector` + truth log matching:**
   Streamed 300 rows from `data/splits/holdout.txt` (`2004-03-16 14:00..14:30`) with a live `corrupt`
   scenario (`fraction: 0.1`, `seed: 42`) through Kafka -> `labsense-consumer` -> PostgreSQL `dlq`.
   - Truth log recorded **34** corrupted rows.
   - PostgreSQL `dlq` table increased by **34** rows (**34/34 exact match**).

## Against the case

- Outcome: **fully met** (100% DLQ routing with accurate reasons, 100% valid raw Parquet
  reconciliation closing Defect #8, and 34/34 live streamer truth-log match).
- Stop condition (consumer crash or message loss): **not hit**.
