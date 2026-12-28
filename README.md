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
| Message broker | Apache Kafka (KRaft mode) | The primary broker taught in the course and the industry standard. It is open source and actively maintained, and KRaft mode removes the need for ZooKeeper. Partitioning by `moteid` keeps per-sensor ordering. |
| Broker client | confluent-kafka | The most stable and fastest Kafka protocol client for Python. |
| Data contract | Pydantic (JSON messages) | Validates each message at the consumer and produces a clear error reason for the DLQ. Avro with a schema registry was considered, but it rejects malformed messages at the producer, while the specification requires broken rows and injected malformed messages to reach the broker so they can be routed to the DLQ. |
| Dead-letter queue | Kafka `dlq` topic with an `error_reason` header, mirrored to a PostgreSQL table | The topic keeps the streaming flow. The table makes it easy to query DLQ contents and match them against the truth log. |
| Raw storage | Parquet files on a Docker volume | The specification only requires raw data stored as received and partitioned by time. The dataset is about 130 MB, so object storage is unnecessary. Data is written in micro-batches and partitioned by event time (`date=/hour=`). Duplicates are kept as received and removed in later stages. MLflow artifacts and the DVC remote also live on local volumes. |
| Database | PostgreSQL | Stores the DLQ table, quarantined data, Airflow and MLflow metadata, and the Feast online store, so one database covers several needs. |
| Quality gate | Great Expectations 1.x | Used in the course and widely adopted in industry. Each rule (at least 8) maps to an explicit decision: pass, quarantine, or drop. |
| Data transformation | pandas | The most common Python data tool. Around 2 million rows fit comfortably in memory, and it integrates directly with Great Expectations, Feast, and scikit-learn. Spark would be overkill for this data size. |
| Feature store | Feast | Built-in point-in-time correct joins, and a single feature definition shared by training (offline store) and serving (online store). Features are computed in one pandas pipeline, and Feast stores and serves them. The offline store reads Parquet files from a local Docker volume, and the online store uses PostgreSQL. |
| Data versioning | DVC (remote on a local volume) | Taught in the course. Versions datasets produced by the pipeline (features, training sets, canary and holdout sets), and every training run records the DVC hash of its data. |
| Dataset | Public download | The data files are too large for normal Git history. Download `dataset.zip` and `splits.zip` by hand from Drive (`dataset.zip`: https://drive.google.com/open?id=1h2yNn8us4zJjmZlKScrFm9EmN9M3Q480, `splits.zip`: https://drive.google.com/open?id=1YrdRP28PNoNDRGl2MeqycpH691bm4xif) and unzip them into `data/raw/` and `data/splits/`. |
| Orchestration | Apache Airflow | Used in the course and the industry standard. Backfills, retries, and failure callbacks are built in. Runs with the LocalExecutor on the existing PostgreSQL, so no Celery or Redis is needed. |
| Training pipeline | Airflow DAG | Training runs as tasks in the same orchestrator. Kubeflow Pipelines was considered, but it requires Kubernetes and conflicts with running the whole system from a single command. |
| Model | XGBoost | Supervised model trained on normal data injected with synthetic faults (offset, spike, slow drift, stuck), plus natural faults in the dataset (low battery voltage). The canary set needs fault labels for F1 anyway, so the same labels are used for training. A rule-based baseline and Isolation Forest are trained for comparison. |
| Hyperparameter optimisation | Optuna | Taught in the course. Uses the TPE sampler with a fixed seed, and logs each trial as an MLflow nested run. The holdout set used by the promotion gate is kept separate from the HPO validation set. |
| Experiment tracking and model registry | MLflow | Tracks parameters, features, data version, and metrics for every run, with nested runs for hyperparameter search. Manages model stages (candidate, production, archived) for promotion and rollback, and keeps old versions instead of deleting them. Run metadata is stored in PostgreSQL and model artifacts on a local Docker volume. |
| Drift detection | Evidently AI (Kolmogorov-Smirnov test and PSI) | Used in the course for data drift reports. PSI and KS are well-known tests that are easy to justify and explain. The version is pinned because its API changes between releases. |
| Model serving | BentoML | Used in the course (UAS L14) and separates the model runner from the API service. Implemented as a thin BentoML service loading the `production` model directly from MLflow Registry and fetching online features from Feast, exposing `/predict`, `/reload-model`, and `/metrics`. |
| Monitoring | Prometheus and Grafana | Standard stack for operational metrics (faults per sensor, prediction latency, consumer lag) and 3-layer SLI/SLO, error budget, and burn-rate tracking. |
| Alert routing | Alertmanager | Taught in the course. Groups, deduplicates, and routes alerts from Prometheus rules to the alert webhook. |
| Alert receiver | FastAPI | A small webhook endpoint that receives fault alerts and stores them for comparison with the truth log. |
| Failure notifications | Alertmanager | Already in the stack: a failed pipeline step raises an alert beside the sensor fault alerts. |
| Deployment | Docker Compose | Starts the whole system from a clean state with a single command. |
| CI/CD | GitLab CI, `ruff`, `pytest`, Trivy | Automates linting, unit tests, Docker image builds, and container vulnerability scanning on every push and Merge Request. |
