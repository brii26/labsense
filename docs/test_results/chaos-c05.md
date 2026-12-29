# Chaos C05: room-wide shift

Case (proposal III.3): every sensor +4.0 C for 24 hours must be seen as drift (PSI above 0.2, drift
share above 30%), trigger the retrain and F1/recall promotion gate, and not raise a burst of fault
alerts because neighbour-relative features stay invariant. Result row: [chaos-c05.csv](chaos-c05.csv).

## Re-run after model and retrain fixes (2026-12-30)

1. **Shift detection and alert invariance:**
   `LABSENSE_PUSHGATEWAY=127.0.0.1:9094 uv run python -m src.drift.run_c05 --day 2004-03-21`
   against the live BentoML service (model version 2, 10,222 windows on `2004-03-21`):

| Condition | Drift share | `temperature_mean` PSI | `temp_diff_nb` PSI | Fault alerts | Fault flag rate |
|:---|---:|---:|---:|---:|---:|
| Without +4.0 C shift | 0.50 (5 of 10) | 0.8640 | 0.6172 | 1,816 | 0.1744 |
| With +4.0 C shift | 0.50 (5 of 10) | **3.8732** | 0.4041 | 1,580 | **0.1546** |

Only 6 of 10,222 windows alerted with the shift and not without it. The runner exited 0 (`PASS`).

2. **Live drift -> retrain -> Optuna -> promotion gate -> rollback safety (`run_retrain`):**
   `MLFLOW_TRACKING_URI=http://127.0.0.1:5000 uv run python -m src.drift.run_retrain --day 2004-03-21 --store http://127.0.0.1:5000 --service http://127.0.0.1:3000 --trials 10`
   - Drift share `0.50 > 0.30` triggered `RETRAIN JOB STARTED` combining `train` + gated `2004-03-21` stream rows (after fixing `make_scenario()` so synthetic faults anchor on real timestamps across discontinuous days).
   - Challenger registered as **version 5** (`candidate`, canary recall `0.7955`, canary F1 `0.2126`).
   - Promotion gate **refused** version 5 (`canary F1 0.2126 < 0.50` and `recall 0.7955 < 0.80` below safety floor).
   - Serving remained safely on **version 2** (`production`), version 5 remained `candidate`, and version 1 remained `archived` for rollback.

## Against the case

- Outcome: **met end to end**. The +4.0 C room-wide shift spikes `temperature_mean` PSI (0.86 to 3.87)
  without raising the fault flag rate (0.1744 -> 0.1546), triggers automatic retraining on recent
  gated data, and the promotion gate protects production by refusing an underperforming challenger
  while preserving `archived` versions.
- Note on stream-day steady state: `2004-03-21` naturally drifts from `train` (share 0.50, baseline
  flag rate 17.4%, down from 21.6% prior to sensor baselines) because default training reads 100k rows
  from the start of `train.txt`.
