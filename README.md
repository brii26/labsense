# LabSense

## About

LabSense is an automated DataOps and MLOps loop that detects faulty sensors in a research lab.

The system monitors 54 environmental sensors from the [Intel Berkeley Research Lab dataset](https://db.csail.mit.edu/labdata/labdata.html). Each sensor records temperature, humidity, light, and voltage about every 31 seconds. The system:

1. Replays the dataset as a live sensor stream, with injectable faults for testing.
2. Validates incoming messages. Invalid ones go to a dead-letter queue (DLQ) with a reason.
3. Runs a quality gate with at least 8 rules before data can be used for training.
4. Builds features per sensor per 5-minute window, including `temp_diff_nb` (the difference between a sensor and its neighbours).
5. Predicts `fault_score` and `is_fault` per sensor per window, and sends alerts to a webhook.
6. Monitors feature drift. When drift crosses a threshold, it retrains a challenger model, tests it on a canary set, and promotes it only if it passes the gate.

The main challenge is telling a **broken sensor** (one sensor behaving differently from its neighbours) apart from a **room that actually changed** (all sensors shifting together, for example when the AC turns off). The system must also stay healthy under chaos tests such as malformed messages, duplicates, late or out-of-order messages, traffic spikes, and failed pipeline steps.

## Planned Tech Stack

| Component | Technology | Justification |
|:---|:---|:---|
| Language | Python 3.12, `uv`, `ruff` | Python has the most complete data and ML ecosystem. `uv` gives every team member an identical environment from one lockfile, and `ruff` keeps the code style consistent. |
| Message broker | Redpanda | Lightweight: a single container with no JVM, plus the `rpk` CLI and Redpanda Console for inspection. Partitioning by `moteid` keeps per-sensor ordering. It speaks the Kafka protocol, so it can be swapped for Apache Kafka without code changes. |
| Broker client | confluent-kafka | The most stable and fastest Kafka protocol client for Python. |
| Data contract | Pydantic | Validates the schema of each message and produces a clear error reason for the DLQ. |
| Dead-letter queue | Redpanda `dlq` topic, mirrored to a PostgreSQL table | The topic keeps the streaming flow. The table makes it easy to query DLQ contents and match them against the truth log. |
| Raw storage | Parquet files on a Docker volume | The dataset is only about 130 MB, so object storage is unnecessary. Data is written in micro-batches and partitioned by event time (`date=/hour=`). Duplicates are kept as received and removed in later stages. |
| Database | PostgreSQL | Stores the DLQ table, quarantined data, MLflow metadata, and the Feast online store, so one database covers several needs. |
| Quality gate | Pandera with custom rules | Lighter than Great Expectations and has a stable API. Each rule has an explicit decision: pass, quarantine, or drop. |
| Data transformation | pandas | The most common Python data tool. Around 2 million rows fit comfortably in memory, and it integrates directly with Pandera, Feast, and scikit-learn. Spark would be overkill for this data size. |
| Feature store | Feast | Built-in point-in-time correct joins, and a single feature definition shared by training (offline store) and serving (online store). Features are computed in one pandas pipeline, and Feast stores and serves them. |
| Orchestration | Prefect 3 | Lightweight (1 to 2 containers) and pure Python. Retries and failure notifications are built in. Airflow was considered but needs 4 to 5 containers and much more memory. |
| Model | XGBoost | Supervised model trained on normal data injected with synthetic faults (offset, spike, slow drift, stuck), plus natural faults in the dataset (low battery voltage). The canary set needs fault labels for F1 anyway, so the same labels are used for training. A rule-based baseline and Isolation Forest are trained for comparison. |
| Experiment tracking and model registry | MLflow | Tracks parameters, features, data version, and metrics for every run, and manages model stages (candidate, production, archived) for promotion and rollback. |
| Drift detection | SciPy (Kolmogorov-Smirnov test) and PSI | Simple, well-known statistical tests that are easy to justify and explain. |
| Model serving | FastAPI | Lightweight, and makes it easy to expose `/predict` and `/metrics`. |
| Monitoring | Prometheus and Grafana | Standard stack for operational metrics such as faults per sensor, prediction latency, and consumer lag. |
| Alert receiver | FastAPI | A small webhook endpoint that receives fault alerts and stores them for comparison with the truth log. |
| Failure notifications | Discord webhook | Free and simple way to notify the team when a pipeline step fails. |
| Deployment | Docker Compose | Starts the whole system from a clean state with a single command. |
