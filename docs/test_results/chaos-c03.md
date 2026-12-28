# Chaos C03: slow drift

Case (proposal III.3): a temperature drift of +0.5 C per hour on sensor 45; the model must flag it after
it passes the natural p99 (2.19 C, about hour 5) and before the 50 C gate limit, with a normal flag
rate on the other sensors. Result row: [chaos-c03.csv](chaos-c03.csv).

## Run

`python -m src.alert_receiver.run_c03` (scenario `tests/scenarios/c03-drift.json`) against the running
service, holdout day 2004-03-16, rows from 13:30 to midnight. The same run with a drift of 0 C per
hour is the comparison.

| Run | Windows of sensor 45 flagged | Alerts on other sensors |
|:---|:---|:---|
| Drift +0.5 C/hour, cap +5.0 C | 2 of 120 (23:10 at +4.58 C, 23:20 at +4.67 C) | 1, on 1 sensor |
| No drift | 0 of 120 | 5, on 1 sensor |

## Against the case

- Steady state (drift share below 30 %, flag rate in range): **not met**. The drift share was 0.556
  in the baseline run; the flag rate (0.004) was in range.
- Outcome: **partly met**. The fault is flagged and before the 50 C limit, but 9.2 hours after it started,
  almost 5 hours after the drift passed the natural p99, and in 2 of 120 windows. No extra alerts on
  other sensors.
- Stop condition (flag rate jumps on most sensors): **not hit**.

## Differences from the proposed case

- A first run with the scenario from 03:00 for 12 hours flagged nothing, and so did the run without
  drift: the live injector did not apply `drift` at all (fixed, see the injector issue), and sensor 45
  has almost no rows before 13:00 on that day. This run uses 14:00 for 10 hours (to +5.0 C), where
  sensor 45 reports.
- Alerts were counted from the service answers; the webhook was not called.
- One run, one sensor, one day.
