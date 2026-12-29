# Chaos C01: sensor offset

Case (proposal III.3): temperature offset on sensor 48; +5.0 C must be caught (`is_fault`, alert
delivered, canary recall near 80%, matched against truth log), +1.5 C records the sensitivity limit.
Result rows: [chaos-c01.csv](chaos-c01.csv).

## Re-run after model and wiring fixes (2026-12-30)

Verified in two ways against the live Docker Compose stack (MLflow `http://mlflow:5000`, BentoML
`serving:3000` with model version 2, threshold `0.8256`, `temp_diff_nb_trend`, median neighbours,
training sensor baselines, and PostgreSQL `alerts` via `alert-receiver:8001`):

1. **Direct holdout run with live webhook delivery (`--no-send` removed):**
   - `uv run python -m src.alert_receiver.run_c01 --scenario tests/scenarios/c01-plus5.json`
   - `uv run python -m src.alert_receiver.run_c01 --scenario tests/scenarios/c01-plus1p5.json --no-send`
2. **Full live streamer injection -> Kafka -> consumer -> raw Parquet -> `LiveScorer` -> BentoML -> `alert-receiver` -> PostgreSQL `alerts`:**
   - `LiveInjector` applied `tests/scenarios/c01-plus5.json` onto `2004-03-16 13:30..15:30` and wrote truth log (`id: C01`, sensor `48`, `14:00:46..15:29:45`, `161` injected rows, `seed: 42`).
   - `LiveScorer` read `/raw_live/raw/date=2004-03-16`, scored `1,020` windows, sent `78` alerts, and PostgreSQL `alerts` recorded **17 of 18** windows on sensor 48 matching the truth log interval.

| Variant | Before fixes (v2, thr 0.92) | After fixes (v2, thr 0.8256 + baselines) | Live webhook to Postgres |
|:---|:---|:---|:---|
| +5.0 C (holdout runner) | 3 of 18 | **17 of 18** (scores 0.857 to 0.996) | **69/69 delivered** (17 on sensor 48) |
| +5.0 C (live streamer -> Kafka -> `LiveScorer`) | not run | **17 of 18** matching 161-row truth log | **78/78 delivered** (17 on sensor 48) |
| +1.5 C (sensitivity limit) | 0 of 18 | **1 of 18** (14:10, score 0.880) | `--no-send` |

## Against the case

- Outcome: **met for +5.0 C detection, live webhook delivery, and truth-log matching** (17 of 18
  windows caught on sensor 48, 94.4% window recall on the injected fault, vs 3 of 18 previously).
- Sensitivity limit: begins responding at +1.5 C (1 of 18 windows).
- Trade-off noted honestly: raising recall lowered the threshold from 0.92 to 0.8256, increasing
  alerts on non-target holdout sensors (11 other sensors, 52 alerts in the 2-hour window, including
  sensor 25 at 12/18 windows instead of 18/18). Training on full splits rather than 100k rows/split
  is the next lever to improve precision.
- Stop condition (latency above 200 ms): **not hit** (p95 latency 24.3 ms).
