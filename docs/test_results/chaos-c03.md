# Chaos C03: slow drift

Case (proposal III.3): a temperature drift of +0.5 C per hour on sensor 45; the model must flag it
after it passes the natural p99 (2.19 C, about hour 5) and before the 50 C gate limit.
Result row: [chaos-c03.csv](chaos-c03.csv).

## Re-run after drift labeling and feature fixes (2026-12-30)

`uv run python -m src.alert_receiver.run_c03 --scenario tests/scenarios/c03-drift.json` against the
running Docker BentoML service (model version 2, threshold `0.8256`, trained with synthetic slow
drift faults and `temp_diff_nb_trend`). Holdout day `2004-03-16`, `13:30` to `24:00` (`35,001` rows,
`5,310` windows scored, `120` windows on sensor 45 from `14:00` to `23:55`).

| Run | Windows of sensor 45 flagged | First detection | Continuous detection | Alerts on other sensors |
|:---|:---|:---|:---|:---|
| Before fixes (v2, thr 0.92) | 2 of 120 | 23:10 (9.2 h, +4.58 C) | none | 1 on 1 sensor |
| After fixes (v2, thr 0.8256 + drift training) | **72 of 120** | **16:40 (2.7 h, +1.33 C)** | **18:10 (+2.08 C) to 23:55 (+4.96 C)** | 114 on 27 sensors (2.2% of other windows) |

## Against the case

- Outcome: **met** (36x increase in detected windows, from 2/120 to 72/120). The fault is first
  flagged at 2.7 hours (+1.33 C) and caught every single 5-minute window continuously once drift
  reaches +2.08 C (just ahead of the 2.19 C natural p99) all the way to +4.96 C, well before the
  50 C quality gate limit.
- Trade-off noted honestly: alerts on other holdout sensors rose to 114 across 5,190 non-target
  windows (2.2% background rate on holdout) due to the higher-recall operating point.
- Stop condition (mass flagging across most sensors): **not hit**.
