<div align="center">
   <img width="100%" src="https://capsule-render.vercel.app/api?type=waving&height=260&color=0:0F172A,100:0EA5E9&text=LabSense&fontColor=F8FAFC&fontSize=62&desc=IF4054%20Pengoperasian%20Sistem%20Perangkat%20Lunak%20(X-Ops)&descAlignY=76&descSize=17&descColor=BAE6FD" />
</div>

<div align="center">
   <img src="https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white" />
   <img src="https://img.shields.io/badge/Apache%20Kafka-KRaft-231F20?style=for-the-badge&logo=apachekafka&logoColor=white" />
   <img src="https://img.shields.io/badge/PostgreSQL-16-4169E1?style=for-the-badge&logo=postgresql&logoColor=white" />
   <img src="https://img.shields.io/badge/Apache%20Airflow-3-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white" />
   <img src="https://img.shields.io/badge/MLflow-3-0194E2?style=for-the-badge&logo=mlflow&logoColor=white" />
   <img src="https://img.shields.io/badge/XGBoost-Optuna-189AB4?style=for-the-badge&logo=xgboost&logoColor=white" />
   <img src="https://img.shields.io/badge/BentoML-Serving-111827?style=for-the-badge&logo=bentoml&logoColor=white" />
   <img src="https://img.shields.io/badge/Prometheus-Alertmanager-E6522C?style=for-the-badge&logo=prometheus&logoColor=white" />
   <img src="https://img.shields.io/badge/Grafana-12.3-F46800?style=for-the-badge&logo=grafana&logoColor=white" />
   <img src="https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white" />
</div>

---

## About

LabSense is an automated DataOps and MLOps platform that continuously monitors 54 environmental sensors from the [Intel Berkeley Research Lab dataset](https://db.csail.mit.edu/labdata/labdata.html) and detects faulty sensors across 5-minute windows. The core challenge is separating a genuinely broken sensor, which deviates from its physical neighbours, from a room-wide environmental shift such as an AC failure, while staying resilient against malformed messages, duplicates, traffic bursts, and pipeline failures.

### Deliverables

- **Final Report (Laporan):** [docs/laporan.pdf](docs/laporan.pdf)
- **Demo Video:** [https://youtu.be/LJf1px8EESc](https://youtu.be/LJf1px8EESc)
- **Architecture Decision Records (ADRs):** [docs/adr/README.md](docs/adr/README.md) (11 entries, one per component)
- **Technical Specifications:** [docs/specs/](docs/specs/)
- **Test Results & Defect Log:** [docs/test_results/](docs/test_results/) and [docs/defects.md](docs/defects.md)

---

## Features

- **Accelerated Data Streamer & Live Fault Injection**
  Replays Intel Lab sensor readings at 60x or higher speed with deterministic logged seeds, separating event time from send time. Hot-reloads JSON fault scenarios without restarting (`offset`, `drift`, `spike`, `stuck`, `silent`, `shift_all`, `corrupt`, `replay`) and logs every mutated row to a truth log.

- **Contract-Validated Kafka Ingestion & Dual-Write DLQ**
  Streams readings through Apache Kafka in KRaft mode across 6 partitions keyed by `moteid` to preserve per-sensor ordering. Validates every payload with Pydantic, routes malformed messages with field-level reasons to both Kafka `dlq` and PostgreSQL `dlq`, and stores deduplicated raw bytes in hourly partitioned Parquet files.

- **8-Rule DMBOK Quality Gate**
  Enforces physical range, schema, completeness, and duplicate checks before data enters features or training. Assigns explicit `pass`, `quarantine`, or `drop` outcomes and writes quarantined rows idempotently to PostgreSQL.

- **Shared 5-Minute Neighbour-Relative Features & Feast**
  Resamples readings into 5-minute windows using a single shared pandas module (`src/features/windows.py`) for zero training-serving skew, computing spatial neighbour features (`temp_diff_nb`, `temp_diff_nb_trend`) and materializing 10 features to Feast.

- **XGBoost + Optuna Training & MLflow Model Registry**
  Compares Rule-based, Isolation Forest, and recall-constrained XGBoost tuned with Optuna TPE on chronological SHA-256 versioned splits. Tracks parameters, data hashes, canary metrics, and artifacts in MLflow 3 with explicit `candidate`, `production`, and `archived` aliases.

- **BentoML Serving, Live Scorer & Actionable Alerts**
  Serves the active `production` model via `/predict`, `/info`, `/health`, `/reload-model`, and `/metrics`. Posts structured fault alerts containing `moteid`, lab coordinates, timestamp, deviating features, and `fault_score` to the webhook receiver and PostgreSQL `alerts` table.

- **Daily Airflow Orchestration & Drift-Triggered Retraining**
  Runs an idempotent 4-task Apache Airflow 3 DAG (`gate -> features -> drift -> retrain`) with automatic retries and Alertmanager failure callbacks. Evaluates feature drift with Evidently (PSI and KS), retrains a challenger when drift exceeds 30%, enforces F1 and recall promotion gates, and hot-reloads BentoML on promotion.

- **Three-Layer SLI/SLO Observability**
  Monitors DataOps, MLOps (including synthetic Canary Probes with `probe=true`), and Service SLIs through Prometheus, Pushgateway, Alertmanager, and a pre-provisioned Grafana 12.3 dashboard with error budgets and burn-rate alerts.

---

## Tech Stack

| Layer | Technology |
|:---|:---|
| Language & Tooling | Python 3.12, `uv`, `ruff`, `pytest` |
| Data Streamer | Python 60x+ replay, hot-reloaded JSON scenarios, truth log ([ADR 011](docs/adr/011-data-streamer.md)) |
| Message Broker | Apache Kafka 3.9 (KRaft), `confluent-kafka` ([ADR 001](docs/adr/001-broker-kafka-kraft.md)) |
| Data Contract & DLQ | Pydantic JSON validation, Kafka `dlq`, PostgreSQL `dlq` ([ADR 002](docs/adr/002-contract-pydantic-and-dlq.md)) |
| Raw Storage & Database | Apache Parquet (`date=/hour=`), PostgreSQL 16 ([ADR 003](docs/adr/003-storage-parquet-and-postgres.md)) |
| Quality Gate | pandas 8-rule DMBOK gate (`pass`, `quarantine`, `drop`) ([ADR 004](docs/adr/004-quality-gate-pandas.md)) |
| Features & Feature Store | pandas (`src/features/windows.py`), Feast offline Parquet + online SQLite ([ADR 005](docs/adr/005-feature-store-feast-and-pandas.md)) |
| Data Versioning | Chronological YAML split, SHA-256 `manifest.json` + MLflow params ([ADR 006](docs/adr/006-data-versioning-sha256.md)) |
| Orchestration | Apache Airflow 3 (`LocalExecutor` on PostgreSQL) ([ADR 007](docs/adr/007-orchestration-airflow.md)) |
| Model, HPO & Registry | XGBoost, Optuna TPE, MLflow 3 Model Registry ([ADR 008](docs/adr/008-model-xgboost-optuna-mlflow.md)) |
| Drift & Retrain Gate | Evidently AI 0.7.23 (PSI & KS), 4h cooldown, F1/recall safety gate ([ADR 009](docs/adr/009-drift-evidently.md)) |
| Serving & Observability | BentoML, `live_scorer`, Alert Receiver, Prometheus, Alertmanager, Pushgateway, Grafana 12.3 ([ADR 010](docs/adr/010-serving-alerting-observability.md)) |
| Deployment & CI/CD | Docker Compose, GitLab CI (`ruff`, `pytest`, Kaniko build, Trivy scan) |

---

## Screenshots

### Orchestration & Alerting

<div align="center">

**Apache Airflow 3 Daily Pipeline DAG**

Four idempotent tasks (`gate -> features -> drift -> retrain`) running sequentially under `LocalExecutor`.

<img src="docs/screenshots/airflow-dag-graph.png" width="880" />

<br/>

**Alertmanager Pipeline Failure Routing**

Forced task failure in Chaos C11 firing `PipelineTaskFailed` through Alertmanager to the webhook receiver.

<img src="docs/screenshots/alertmanager-pipeline-failure.png" width="880" />

</div>

### Observability & SLI/SLO Dashboards

<div align="center">

**Prometheus Scrape Targets**

All platform exporters, BentoML serving, ingestion consumer, and Pushgateway reporting healthy `UP` status.

<img src="docs/screenshots/prometheus-targets.png" width="820" />

<br/>

**Grafana Three-Layer SLI Dashboard**

Unified monitoring across DataOps freshness/validity, MLOps drift/flag rate, and Service availability/latency.

<img src="docs/screenshots/grafana-sli-three-layers.png" width="820" />

<br/>

**Grafana SLO Error Budget**

Error budget tracking and multi-window burn-rate panels across DataOps, MLOps, and Service SLO targets.

<img src="docs/screenshots/grafana-slo-error-budget.png" width="720" />

<br/>

**Grafana Canary Probe Recall**

Continuous production quality proxy measuring recall against known injected canary faults using `probe=true`.

<img src="docs/screenshots/grafana-canary-probe.png" width="720" />

<br/>

**Grafana Faults per Sensor & p95 Inference Latency**

Per-sensor fault breakdown alongside BentoML `/predict` p95 latency staying well below the 200 ms SLO bound.

<img src="docs/screenshots/grafana-faults-per-sensor.png" width="780" />

<br/>

<img src="docs/screenshots/grafana-p95-latency.png" width="780" />

</div>

---

## Setup and Run

> **Prerequisites:** [Git](https://git-scm.com/downloads), [Docker](https://docs.docker.com/get-started/get-docker/) with Compose v2, and [uv](https://docs.astral.sh/uv/getting-started/installation/) (automatically manages Python 3.12). Works on Linux, Windows, and macOS.

### 1. Clone the repository and run tests

```bash
git clone https://github.com/brii26/labsense.git
cd labsense
uv sync --frozen
uv run pytest
```

### 2. Download and split the dataset

Download `dataset.zip` and `splits.zip` from Google Drive (`dataset.zip`: https://drive.google.com/open?id=1h2yNn8us4zJjmZlKScrFm9EmN9M3Q480, `splits.zip`: https://drive.google.com/open?id=1YrdRP28PNoNDRGl2MeqycpH691bm4xif) and unzip them into `data/raw/` and `data/splits/`.

If you only download `dataset.zip` into `data/raw/`, regenerate the deterministic chronological splits locally:

```bash
uv run python -m src.data.split_dataset
```

### 3. Start the full platform with one command

```bash
docker compose up -d --build --wait
```

| Service | Port | Purpose |
|:---|:---:|:---|
| PostgreSQL 16 | `5432` | Databases `labsense` (`dlq`, `quarantine`, `alerts`), `airflow`, `mlflow`, `feast_online` |
| Apache Kafka (KRaft) | `19092` | Topics `readings` (6 partitions keyed by `moteid`) and `dlq` (1 partition) |
| MLflow Server | `5000` | Experiment tracking, model registry (`candidate`, `production`, `archived`), HTTP artifact proxy |
| Apache Airflow 3 | `8080` | `LocalExecutor` running `labsense_pipeline` (`gate -> features -> drift -> retrain`) |
| Ingestion Consumer | `8000` | Validates Kafka `readings`, writes partitioned raw Parquet and DLQ, exports `/metrics` |
| Alert Receiver | `8001` | Receives `/alerts` (stored in PostgreSQL) and `/alertmanager` webhooks |
| Prometheus | `9090` | Scrapes all services and Pushgateway, evaluates alert, SLO, and burn-rate rules |
| Alertmanager | `9093` | Groups, deduplicates, and routes `sensor_fault` and `pipeline_failure` alerts |
| Pushgateway | `9094` | Receives batch SLI metrics from `gate`, `drift`, and `canary-probe` |
| Grafana OSS 12.3 | `3001` | Pre-provisioned dashboard at `http://127.0.0.1:3001/d/labsense` |

### 4. Train, register, and start live serving + demo stream

```bash
uv run python -m src.training.tune
MLFLOW_TRACKING_URI=http://127.0.0.1:5000 uv run python -m src.training.track --best data/models/optuna.summary.json --store http://127.0.0.1:5000
MLFLOW_TRACKING_URI=http://127.0.0.1:5000 uv run python -m src.training.registry --store http://127.0.0.1:5000 --demo
```

Start the BentoML prediction service (`http://127.0.0.1:3000`) alone, or start the full live streaming demo (`serving`, `live-scorer`, and 60x `streamer`):

```bash
docker compose --profile serving up -d   # BentoML serving only
docker compose --profile demo up -d      # serving + live-scorer + 60x streamer
```

### Optional: Nix (`devenv`)

```bash
devenv shell
devenv shell labsense-sync
```

---

## Project Structure

```text
labsense/
├── airflow/                # Airflow 3 DAG definitions (labsense_pipeline)
├── configs/                # Data split YAML config and hot-reload scenario directory
├── data/                   # Dataset splits SHA-256 manifest.json and local runtime data
├── docs/
│   ├── laporan.pdf         # Compiled final project report (18 pages)
│   ├── defects.md          # Recorded test defects and fixes
│   ├── adr/                # 11 Architecture Decision Records
│   ├── specs/              # Technical specs (quality rules, features, SLOs, alert payload)
│   ├── screenshots/        # Evidence screenshots (Airflow, Prometheus, Grafana, Alertmanager)
│   └── test_results/       # Baseline and chaos test logs, CSVs, and drift JSON reports
├── feast_repo/             # Feast feature store definitions and configuration
├── infra/                  # Dockerfiles, Kafka init, Postgres schema, monitoring configs
├── src/
│   ├── alert_receiver/     # Alert payload builder, HTTP webhook receiver, Postgres sink
│   ├── data/               # Deterministic chronological dataset splitter
│   ├── drift/              # Evidently PSI/KS detector, C05 runner, auto-retrain gate
│   ├── features/           # Shared 5-minute window features and Feast materialization
│   ├── ingestion/          # Kafka consumer, Pydantic contract, DLQ, raw Parquet writer
│   ├── pipeline/           # Idempotent Airflow task steps and C11 failure/retry runner
│   ├── quality/            # 8-rule DMBOK quality gate and Postgres quarantine sink
│   ├── serving/            # BentoML service, live_scorer, canary probe, SLI reports
│   ├── streamer/           # 60x+ replay, hot-reload fault injector, truth log, C01/C03/C07/C08
│   └── training/           # XGBoost, Optuna TPE, MLflow tracking, registry, promotion gate
├── tests/                  # 121 unit and integration tests (Kafka, Postgres, pipeline)
├── docker-compose.yml      # Single-command full platform stack and demo profile
├── pyproject.toml          # Project metadata, ruff config, and dependencies
└── uv.lock                 # Reproducible Python 3.12 lockfile
```

---

## Authors

<div align="center">

| NIM | Name | Role |
|:---:|:---|:---|
| `13523097` | Shanice Feodora Tjahjono | Data Quality Gate, Chaos Testing (C01, C03, C05, C07, C08, C11), ADRs & Final Report |
| `13523126` | Brian Ricardo Tamin | Streaming DataOps, Kafka & DLQ, Raw Parquet, Feast Features, BentoML Serving & Platform Integration |
| `13523142` | Nathanael Rachmat | Chronological Splits, XGBoost + Optuna, MLflow Registry, Airflow DAG, Evidently Drift & Observability |

</div>

---

<div align="center">
   <img width="100%" src="https://capsule-render.vercel.app/api?type=waving&height=120&color=0:0EA5E9,100:0F172A&section=footer" />
</div>
