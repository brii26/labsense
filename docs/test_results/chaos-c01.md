# Chaos C01: sensor offset

Case (proposal III.3): temperature offset on sensor 48; +5.0 C must be caught (is_fault, alert, canary
at least 80 %, F1 against the truth log), +1.5 C records the sensitivity limit without alerts on other
sensors. Result rows: [chaos-c01.csv](chaos-c01.csv).

## Run

`python -m src.alert_receiver.run_c01 --scenario tests/scenarios/c01-plus5.json --no-send` and the same
with `c01-plus1p5.json`. Holdout day 2004-03-16, rows from 13:30 to 15:30, windows scored from 14:00
(775 windows, model version 2 behind the running service). The fault runs 14:00 to 15:30 (18 windows of
sensor 48).

| Variant | Windows flagged on sensor 48 | Alerts on other sensors |
|:---|:---|---:|
| +5.0 C | 3 of 18 (14:00, 14:15, 14:25), scores 0.93 to 0.98 | 0 |
| +1.5 C | 0 of 18 | 0 |

## Against the case

- Steady state (flag rate in the baseline range, canary recall at least 80 %): **not met**. The canary
  recall of the production model was 0.65 on average in the baseline run, below 0.80.
- Outcome: **partly met** at +5.0 C. The service flags the fault in the first window, but in only 3
  of the 18 windows of the fault, so most of the fault goes unflagged. No other sensor alerts. At +1.5 C
  nothing is flagged: the sensitivity limit lies above +1.5 C.
- Stop condition (mass flagging or latency above 200 ms): **not hit**.

## Not covered

- The alert webhook was not called (`--no-send`); delivery to the receiver and Alertmanager is covered by
  other tests.
- The fault lasts 90 minutes, not the proposed 2 hours: the run script holds 2 hours of rows, 30 minutes
  of which only warm up the features.
- F1 against the truth log was not computed in this run; see the proxy check for F1 of the model on
  injected faults.
- One run per amplitude, sensor 48 only.
