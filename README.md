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

## Installation

Works on Linux, Windows and macOS. You need:

- [Git](https://git-scm.com/downloads)
- [Docker](https://docs.docker.com/get-started/get-docker/) (Docker Desktop on Windows and macOS, Docker Engine on Linux)
- [uv](https://docs.astral.sh/uv/getting-started/installation/), which also installs Python 3.12 for you

### 1. Code and Python packages

Linux and macOS:

```bash
git clone https://gitlab-edu.itb.ac.id/if4054-2026-t2-13523097-13523126-13523142/labsense.git
cd labsense
uv sync --frozen
uv run pytest
```

Windows (PowerShell):

```powershell
git clone https://gitlab-edu.itb.ac.id/if4054-2026-t2-13523097-13523126-13523142/labsense.git
cd labsense
uv sync --frozen
uv run pytest
```

### 2. Dataset

Download `dataset.zip` and `splits.zip` from the links in the tech stack table below, and unzip them into `data/raw/` and `data/splits/`.

### 3. Kafka, PostgreSQL and Alertmanager

The same command on every system:

```bash
docker compose up -d
```

This starts PostgreSQL (port 5432), Kafka (port 19092, with the `readings` and `dlq` topics) and Alertmanager (port 9093).

### 4. Prometheus, Pushgateway and Grafana

These run as plain programs. Download the release for your system (the Windows builds are `.zip` files with `.exe` programs):

| Program | Version | Download |
|:---|:---|:---|
| Prometheus | 3.x | https://prometheus.io/download/ |
| Pushgateway | 1.11 | https://prometheus.io/download/#pushgateway |
| Grafana OSS | 12.3 (Grafana 13 has no bundled Prometheus datasource) | https://grafana.com/grafana/download?edition=oss |

Run each from the repository root, in its own terminal. Linux and macOS:

```bash
prometheus --config.file=infra/monitoring/prometheus.yml --storage.tsdb.path=data/prometheus --web.listen-address=127.0.0.1:9090
pushgateway --web.listen-address=127.0.0.1:9094
GF_PATHS_PROVISIONING=$PWD/infra/monitoring/grafana/provisioning GF_AUTH_ANONYMOUS_ENABLED=true \
  GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer GF_SERVER_HTTP_PORT=3001 \
  grafana server --homepath /path/to/grafana
```

Windows (PowerShell):

```powershell
prometheus.exe --config.file=infra/monitoring/prometheus.yml --storage.tsdb.path=data/prometheus --web.listen-address=127.0.0.1:9090
pushgateway.exe --web.listen-address=127.0.0.1:9094
$env:GF_PATHS_PROVISIONING = "$PWD\infra\monitoring\grafana\provisioning"
$env:GF_AUTH_ANONYMOUS_ENABLED = "true"; $env:GF_AUTH_ANONYMOUS_ORG_ROLE = "Viewer"; $env:GF_SERVER_HTTP_PORT = "3001"
grafana.exe server --homepath C:\path\to\grafana
```

Open http://127.0.0.1:3001/d/labsense for the dashboard. Prometheus is at http://127.0.0.1:9090.

### 5. Prediction service and batch metrics

```bash
uv run bentoml serve src.serving.service:Detector --port 3000
```

Batch jobs (the quality gate and the drift check) send their metrics to the Pushgateway when you set `LABSENSE_PUSHGATEWAY=127.0.0.1:9094` before running them (`$env:LABSENSE_PUSHGATEWAY = "127.0.0.1:9094"` in PowerShell). Set it in the Airflow environment too, so the `gate` and `drift` steps of the daily pipeline push their SLIs.

### If you use Nix

The repository has a `devenv.nix`, `devenv.yaml` and `devenv.lock` that provide every tool above (Python 3.12, uv, ruff, Kafka, PostgreSQL, Prometheus, Alertmanager, Pushgateway, Grafana 12), so you can skip the downloads in steps 1 and 4:

```bash
devenv shell
devenv shell labsense-sync   # uv sync, the only step that downloads Python packages
```

## Architecture decisions

Each component has an Architecture Decision Record (in Indonesian) with the choice, alternatives, rationale and consequences: [docs/adr/README.md](docs/adr/README.md). The table below is the original plan; where the two differ, the ADRs describe what is implemented.

## Report

The final report (in Indonesian): [docs/laporan.md](docs/laporan.md).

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
