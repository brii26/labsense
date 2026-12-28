# Chaos C05: room-wide shift

Case (proposal III.3): every sensor +4.0 C for 24 hours must be seen as drift (PSI above 0.2, drift
share above 30 %), trigger the retrain and F1 gate, and not raise a burst of fault alerts because the
neighbour-relative feature `temp_diff_nb` stays small. Result row: [chaos-c05.csv](chaos-c05.csv).

## Run

`python -m src.drift.run_c05 --day 2004-03-21` with the train split as reference and the stream split
as current data (10222 windows), scored through the running service.

| | Drift share | temperature_mean PSI | temp_diff_nb PSI | Fault alerts | Fault flag rate |
|:---|---:|---:|---:|---:|---:|
| Without the shift | 0.56 (5 of 9) | 0.86 | 1.32 | 2251 | 0.216 |
| With +4.0 C | 0.56 (5 of 9) | 3.87 | 0.84 | 1555 | 0.152 |

Only 2 of 10222 windows alert with the shift and not without it. The runner reports PASS.

## Against the case

- Steady state (drift share below 30 %, flag rate in range): **not met**, and not because of the
  shift: the day already drifts from the training data (share 0.56) and the production model flags
  21.6 % of its windows, far above the 0.4 % of the holdout baseline.
- Outcome: **met for detection**. The +4.0 C shift is visible (temperature_mean PSI 0.86 to 3.87) and
  the fault flag rate does not rise. **Not run**: the retrain trigger and the F1 gate that should follow.
- Stop condition (a challenger promoted without passing the F1 gate): **not hit**, since no retrain ran
  here.

## What this run does not show

- The shift does not change the share of drifted features, because the same 5 features already drift;
  the signal is in the PSI values, not in the share.
- The shift is applied to the features by the runner, not through the live streamer and Kafka.
- The high flag rate on the stream day (0.216) is a finding of its own: the model, trained on earlier
  days, flags many windows on a day that has moved.
- One day, one shift.
