# Chaos C11: forced failure and retry

Case (proposal III.3): one scheduled run of the features task is forced to fail; the failure notice
must reach Airflow's failure callback, the automatic retry must overwrite the partition without
duplicates, and the freshness SLI must recover. Result row: [chaos-c11.csv](chaos-c11.csv).

## Run

`python -m src.pipeline.run_c11 --day 2004-03-21` with Alertmanager running:

1. the gate step runs for the day (58,425 rows);
2. `LABSENSE_FAIL_TASK=features` makes the features step raise `forced failure in features`;
3. `notify_failure` (the function the DAG uses as `on_failure_callback`) posts the alert; Alertmanager
   lists 1 alert for task `features`;
4. the switch is removed and the features step runs again (the retry);
5. a second folder gets the same two steps with no failure.

| | gate rows | feature rows |
|:---|---:|---:|
| After the failure | 58,425 | none |
| After the retry | 58,425 | 10,411 |
| Run that never failed | 58,425 | 10,411 |

The files and rows are identical. The script exits 0.

## Against the case

- Steady state (freshness and DAG success within the SLO): **not measured**; no scheduler ran.
- Outcome: **partly met**. The notice arrives in Alertmanager and the retry produces the same files and
  rows. **Not shown**: Airflow itself calling the callback and retrying, and the freshness SLI coming
  back.
- Stop condition (an old partition damaged, or freshness not recovering): **not hit** for the
  partition; freshness was not measured.

## Not covered

- The steps are called by the script. The DAG, its retry settings and the scheduler were not run.
- The failed run left no feature partition, so this run shows a retry into an empty partition; that
  a rerun over an existing partition changes nothing is shown by the two-run check
  (`python -m src.pipeline.run_twice`).
- The alert reached Alertmanager; delivery to its receiver was not checked.
- One day, one failure.
