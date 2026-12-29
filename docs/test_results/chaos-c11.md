# Chaos C11: forced failure, retry, and live Airflow DAG run

Case (proposal III.3): one scheduled run of the `features` task is forced to fail; the failure notice
must reach Alertmanager and its webhook receiver, automatic retry must overwrite the partition
without duplicates, and scheduled execution must run cleanly under Airflow.
Result row: [chaos-c11.csv](chaos-c11.csv).

## Re-run with live Alertmanager webhook delivery and real Airflow 3.4.1 scheduler (2026-12-30)

1. **Forced failure, Alertmanager webhook delivery, and retry idempotency (`run_c11`):**
   `uv run python -m src.pipeline.run_c11 --day 2004-03-21 --out /tmp/labsense-c11`
   - `gate` wrote `58,425` rows; `LABSENSE_FAIL_TASK=features` raised `forced failure in features`.
   - `notify_failure` posted `PipelineTaskFailed` to Alertmanager (`http://127.0.0.1:9093/api/v2/alerts`).
   - Alertmanager matched `alert_type="pipeline_failure"` and delivered the webhook to
     `http://alert-receiver:8001/alertmanager` (confirmed in `labsense-alert-receiver` logs:
     `alert=PipelineTaskFailed status=firing labels={"alert_type": "pipeline_failure", "dag": "labsense_pipeline", "day": "2004-03-21", "task": "features"}`).
   - Retry produced exact parity with a clean run (`58,425` gate rows, `10,411` feature rows). Exits 0 (`PASS`).

2. **Full scheduled DAG execution via real Airflow 3.4.1 `LocalExecutor` in Docker Compose:**
   Unpaused and triggered `labsense_pipeline` (`dag_run_id: e2e_verify_2004_03_21`, `logical_date: 2004-03-21T00:00:00Z`) via `POST http://127.0.0.1:8080/api/v2/dags/labsense_pipeline/dagRuns`:

| Task | State | Duration | Verified side effect |
|:---|:---|---:|:---|
| `gate` | `success` | 28.9 s | Wrote gated Parquet, pushed gate SLIs, persisted **9,585** rows to PostgreSQL `quarantine` |
| `features` | `success` | 11.0 s | Built 5-min features, wrote `data/features/windows.parquet`, materialized Feast `data/feast/online.db` |
| `drift` | `success` | 27.4 s | Computed Evidently PSI/KS report (`drift_share=0.50`) and pushed to Pushgateway |
| `retrain` | `success` | 12.7 s | Checked retrain cooldown against live `http://mlflow:5000` |

## Against the case

- Outcome: **met**. Both failure delivery through Alertmanager -> `alert-receiver` and full 4-task
  execution under the live Airflow 3.4.1 `LocalExecutor` scheduler (configured with `retries: 2`,
  `retry_delay: 30s`, and `on_failure_callback: notify_failure`) succeeded without duplicating data.
- Stop condition (old partition damaged or duplicates created): **not hit**.
