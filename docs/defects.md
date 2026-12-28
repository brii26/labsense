# Defects found by the baseline and chaos runs

Severity: **high** means a proposed SLO or a must requirement is missed because of it; **medium**
means a result cannot be trusted or a case cannot be run as specified; **low** means a nuisance or a
note for the next reader. Status is on the day of writing. Evidence files are under
`docs/test_results/`.

| # | Defect | Severity | Found by | Status |
|--:|:---|:---|:---|:---|
| 1 | The production model misses faults: canary recall 0.55 to 0.79 against the 0.80 target; version 4 has F1 0.19 | high | baseline run ([baseline-60x.md](test_results/baseline-60x.md)), proxy check ([proxy-vs-f1.md](test_results/proxy-vs-f1.md)) | open |
| 2 | On the stream day the model flags 21.6 percent of windows with no fault injected (holdout baseline 0.4 percent) and the day already drifts (share 0.56); the retrain never passes the +0.02 F1 gate | high | C05 ([chaos-c05.md](test_results/chaos-c05.md)) | open |
| 3 | Most of a fault goes unflagged: +5.0 C offset flagged in 3 of 18 windows, +1.5 C in none; a +0.5 C/hour drift flagged in 2 of 120 windows, first at 9.2 hours | high | C01 ([chaos-c01.md](test_results/chaos-c01.md)), C03 ([chaos-c03.md](test_results/chaos-c03.md)) | open |
| 4 | Sensor 25 alerts in every window of the C01 holdout run: a warm dry spot reads as a fault (task 433) | high | first C01 run (agent monitor task 433) | open |
| 5 | The stream is not wired to feature building and scoring: scoring traffic in the baseline came from a holdout slice, not the streamed sensors | medium | baseline run | open |
| 6 | The live injector applied only `offset` and `silent`; a drift run changed no temperature and looked like a pass. `corrupt`, `replay`, `stuck` and `spike` are still not applied live | medium | C03 first run | `drift` and `shift_all` fixed (!21); the rest open |
| 7 | Gate validity 0.859 and completeness 0.882 on the stream day, far below the 99 percent starting targets; mostly a property of the Intel Lab data | medium | baseline run | targets recalibrated ([slo-targets.md](slo-targets.md)) |
| 8 | Raw Parquet: 890 of the 1000 C07 payloads found over two runs; the gap was not reconciled | medium | C07 ([chaos-c07.md](test_results/chaos-c07.md)) | open |
| 9 | Batch metrics pushed to the Pushgateway also carry the other modules' gauges at 0 (same process registry); a query without a job filter averages in zeros | medium | live SLO run | open; rules and panels filter by job |
| 10 | Completeness, validity and drift share are last-run gauges, averaged over time, not weighted by events | low | SLO design | open |
| 11 | The freshness SLI opens a window with the age of the file already on disk, which counts against the first minutes of a run | low | baseline run | open |
| 12 | Restarting only the BentoML worker leaves a respawned worker without the custom counters; restart the whole service | low | SLO panel run | known, not a code change |
| 13 | `uv.lock` recorded `evidently>=0.7.0` while `pyproject.toml` pins `==0.7.23` | low | README install test | fixed (!14) |

## Tests that did not run as the case describes

These are gaps in the testing, not defects: no Airflow scheduler ran C11 (steps called directly), the
alert webhook and Alertmanager routing were not exercised in C01, C05 did not run the retrain and F1
gate live, and the baseline covered 6 of 54 sensors for 6 minutes.
