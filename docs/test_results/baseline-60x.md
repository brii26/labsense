# Baseline run at 60x

Run on 2026-12-28, 21:28:10 to 21:34:13 (363 s of wall clock). SLIs are read from Prometheus
over the last 420 s by `python -m src.serving.baseline_report --seconds 420`; the table is in
[baseline-60x-slis.md](baseline-60x-slis.md).

## What ran

| Part | What it did |
|:---|:---|
| Streamer | Sensors 1 to 6, each at 60x for 360 s (6 hours of data per sensor), published to Kafka |
| Ingestion consumer | Validated every message, wrote raw Parquet, exported freshness and message counts |
| Prediction service | Production model (version 2), 100-window requests for 360 s: 68,200 windows in 710 requests |
| Canary probe | 8 probes, 35 s apart, about 400 known faulty windows each |
| Gate and drift steps | `steps.gate` and `steps.drift` on the day 2004-03-21 of the stream split, pushed to the Pushgateway |
| Prometheus | Scrape every 5 s; SLO rules evaluated every 5 s |

## What it did not cover

- Six of the 54 sensors were streamed, so the consumer saw a small share of the real rate.
- The scored windows come from a fixed holdout slice, not from the streamed sensors: the stream is not
  yet wired into feature building and scoring, so the service traffic and the stream are independent.
- Gate and drift ran on a whole day of the stream split, not on the 6 hours streamed here. Their SLIs
  are the values of that day.
- No chaos injection, no Alertmanager routing, no Airflow scheduler: the steps were called directly.
- One run, so no spread between runs. The canary recall (0.55 to 0.79 over 8 probes) shows how much one
  number moves between probes.

## Result against the proposed SLOs

| SLI | Measured | Proposed | Met |
|:---|---:|:---|:---|
| Freshness (under 300 s) | 0.961 | 99 % | no |
| Contract validity | 0.999 | 99 % | yes |
| Gate completeness | 0.882 | 99 % | no |
| Gate validity | 0.859 | 99 % | no |
| Drift share | 0.556 | below 30 % | no |
| Flag rate | 0.004 | at most 2 % (assumed) | yes |
| Canary probe recall (mean) | 0.653 | at least 80 % | no |
| Availability | 1.000 | 99 % | yes |
| Latency under 200 ms | 1.000 | 99 % | yes |
| Latency p95 | 9.7 ms | - | - |

Freshness: the maximum age of 2313 s is the age of the newest file already on disk when the window
opened, before the first file of this run was written; it counts against the 0.961.

The gate, drift and canary SLIs do not meet the proposed targets on this data. The targets are the
proposal's starting values, to be calibrated from this run.
