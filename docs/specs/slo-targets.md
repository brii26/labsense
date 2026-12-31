# SLO targets calibrated from the baseline

The starting targets are the proposal's (99 % for service and data, drift share below 30 %, flag rate
in range, canary recall at least 80 %). The baseline run ([baseline-60x.md](test_results/baseline-60x.md),
one run of 363 s) gives the number beside each. A target is lowered only when the miss comes from the
data itself; it stays where the miss is a model or pipeline problem the project should fix.

| SLO | Starting target | Baseline | Calibrated target | Reason |
|:---|:---|---:|:---|:---|
| Service availability (non-5xx) | 99 % | 100 % | 99 % | Met with margin; the run had no faults injected, so no evidence to tighten |
| Service latency under 200 ms | 99 % | 100 % (p95 9.7 ms) | 99 % | Met with margin |
| Data freshness (under 300 s) | 99 % | 96.1 % | 95 % | The run started with an old file on disk; a 95 % target leaves room for the first batch after a restart |
| Contract validity (valid messages) | 99 % | 99.9 % | 99 % | Met |
| Gate completeness | 99 % | 88.2 % | 85 % | Intel Lab has gaps by itself (light empty in 3.9 % of rows, silent sensors); the pipeline cannot create data a sensor never sent |
| Gate validity | 99 % | 85.9 % | 85 % | 5.2 % of temperatures and 15.4 % of voltages are out of range in the raw data (proposal, data quality section); the gate removes them |
| Drift share below 0.3 | 90 % of the period | 0.556 (one day) | 90 % | Not lowered: a share above 0.3 means the inputs moved away from training, which is a real problem and triggers the retrain gate |
| Flag rate in range | at most 2 % (assumed) | 0.4 % | 0.1 % to 2 % | A flag rate near 0 means the model stopped flagging; the band comes from the baseline |
| Canary probe recall at least 0.8 | 95 % of probes | 0.65 mean (0.55 to 0.79) | 95 % | Not lowered: the production model misses faults, which the retrain and promotion gate should fix |

Changed here: freshness (99 to 95 %), gate completeness (99 to 85 %), gate validity (99 to 85 %).
The flag-rate lower bound is added to the table but not yet to the rules. The other SLOs keep their
starting targets and show as missed on the dashboard until the system improves.

One run is not a distribution. The calibrated targets should be checked again after the chaos runs.
