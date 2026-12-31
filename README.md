# LabSense

## About

LabSense is an automated DataOps and MLOps loop that detects faulty sensors in a research lab.

The system monitors 54 environmental sensors from the [Intel Berkeley Research Lab dataset](https://db.csail.mit.edu/labdata/labdata.html). Each sensor records temperature, humidity, light, and voltage about every 31 seconds. The system:

1. Replays the dataset as a live sensor stream, with injectable faults and a truth log for testing.
2. Validates incoming messages against a Pydantic contract. Invalid ones go to a dead-letter queue (DLQ) with a field-level reason.
3. Runs a quality gate with 8 DMBOK rules before data can be used for features or training, persisting quarantined rows to PostgreSQL.
4. Builds 5-minute window features per sensor, including `temp_diff_nb` and `temp_diff_nb_trend`, and materializes them to Feast.
5. Predicts `fault_score` and `is_fault` per sensor per window via BentoML, exposes Prometheus metrics, and sends alerts to a webhook receiver and Alertmanager.
6. Monitors feature drift with Evidently (PSI and KS). When drift crosses 30%, it retrains a challenger model with Optuna, tests it on a canary set, promotes it only if it passes safety floors and F1 gain, and reloads the serving service.

The main challenge is telling a **broken sensor** (one sensor behaving differently from its neighbours) apart from a **room that actually changed** (all sensors shifting together, for example when the AC turns off). The system must also stay healthy under chaos tests such as malformed messages, duplicates, late or out-of-order messages, traffic spikes, and failed pipeline steps.

## Deliverables

- **Architecture Decision Records (ADRs):** [docs/adr/README.md](docs/adr/README.md) (11 entries, one per component)
- **Final Report (Laporan):** [docs/laporan.pdf](docs/laporan.pdf)
- **Technical Specs & Screenshots:** [docs/specs/](docs/specs/) and [docs/screenshots/](docs/screenshots/)
- **Test Results & Defect Log:** [docs/test_results/](docs/test_results/) and [docs/defects.md](docs/defects.md)
- **Demo Video:** https://youtu.be/LJf1px8EESc

## Clean-State Installation and Run

Works on Linux, Windows, and macOS. Prerequisites:

- [Git](https://git-scm.com/downloads)
- [Docker](https://docs.docker.com/get-started/get-docker/) (Docker Desktop on Windows/macOS, Docker Engine with Compose plugin on Linux)
- [uv](https://docs.astral.sh/uv/getting-started/installation/) (for running local CLI/tests; also installs Python 3.12 automatically)

### 1. Clone, install Python environment, and run unit tests

```bash
git clone https://gitlab-edu.itb.ac.id/if4054-2026-t2-13523097-13523126-13523142/labsense.git
cd labsense
uv sync --frozen
uv run pytest
```

### 2. Download and split the dataset

Download `dataset.zip` and `splits.zip` from Drive (`dataset.zip`: https://drive.google.com/open?id=1h2yNn8us4zJjmZlKScrFm9EmN9M3Q480, `splits.zip`: https://drive.google.com/open?id=1YrdRP28PNoNDRGl2MeqycpH691bm4xif) and unzip them into `data/raw/` and `data/splits/`.

Alternatively, if you only download `dataset.zip` into `data/raw/`, generate the deterministic chronological splits locally:

```bash
uv run python -m src.data.split_dataset
```

### 3. Start the full platform with one command

```bash
docker compose up -d --build --wait
```

This builds and starts the complete base platform from a clean state:

| Service | Port | Purpose |
|:---|:---|:---|
| PostgreSQL 16 | `5432` | Databases `labsense` (`dlq`, `quarantine`, `alerts`), `airflow`, `mlflow`, `feast_online` |
| Apache Kafka (KRaft) | `19092` | Topics `readings` (6 partitions keyed by `moteid`) and `dlq` (1 partition) |
| MLflow Server | `5000` | Experiment tracking, model registry (`candidate`/`production`/`archived`), HTTP artifact proxy |
| Apache Airflow 3 | `8080` | `LocalExecutor` running `labsense_pipeline` (`gate -> features -> drift -> retrain`) |
| Ingestion Consumer | `8000` | Validates Kafka `readings`, writes partitioned raw Parquet + DLQ, exports `/metrics` |
| Alert Receiver | `8001` | Receives `/alerts` (stored in PostgreSQL) and `/alertmanager` webhooks |
| Prometheus | `9090` | Scrapes all services + Pushgateway, evaluates alert, SLO, and burn-rate rules |
| Alertmanager | `9093` | Groups, deduplicates, and routes `sensor_fault` and `pipeline_failure` alerts |
| Pushgateway | `9094` | Receives batch SLI metrics from `gate`, `drift`, and `canary-probe` |
| Grafana OSS 12.3 | `3001` | Pre-provisioned dashboard at http://127.0.0.1:3001/d/labsense |

### 4. Train, register, and start live serving + demo stream

Train with Optuna and register/promote a `production` model in the live MLflow server:

```bash
uv run python -m src.training.tune
MLFLOW_TRACKING_URI=http://127.0.0.1:5000 uv run python -m src.training.track --best data/models/optuna.summary.json --store http://127.0.0.1:5000
MLFLOW_TRACKING_URI=http://127.0.0.1:5000 uv run python -m src.training.registry --store http://127.0.0.1:5000 --demo
```

Start the BentoML prediction service (`http://127.0.0.1:3000`) alone, or start the full live streaming demo (`serving` + `live-scorer` + 60x `streamer`):

```bash
docker compose --profile serving up -d   # BentoML serving only
docker compose --profile demo up -d      # serving + live-scorer + 60x streamer
```

### Optional: Nix (`devenv`)

The repository also includes `devenv.nix`, `devenv.yaml`, and `devenv.lock` for local non-Docker development:

```bash
devenv shell
devenv shell labsense-sync
```

## Implemented Tech Stack

Each component decision, alternatives considered, rationale, and known consequences are documented in [docs/adr/README.md](docs/adr/README.md).

| Component | Technology | Notes |
|:---|:---|:---|
| Language & tooling | Python 3.12, `uv`, `ruff` | Single lockfile `uv.lock`, `uvx ruff check .` in CI |
| Message broker | Apache Kafka (KRaft) + `confluent-kafka` | Partitioned by `moteid` for per-sensor ordering ([ADR 001](docs/adr/001-broker-kafka-kraft.md)) |
| Data contract & DLQ | Pydantic (JSON) + Kafka `dlq` + PostgreSQL `dlq` | Field-level `error_reason` for every malformed message ([ADR 002](docs/adr/002-contract-pydantic-and-dlq.md)) |
| Raw storage & DB | Parquet (`date=/hour=`) on Docker volume + PostgreSQL 16 | Raw payloads stored intact; Postgres backs `labsense`, `airflow`, and `mlflow` ([ADR 003](docs/adr/003-storage-parquet-and-postgres.md)) |
| Quality gate | 8 pandas rules (`pass` / `quarantine` / `drop`) | Persists quarantined rows idempotently to Postgres `quarantine` ([ADR 004](docs/adr/004-quality-gate-pandas.md)) |
| Features & feature store | pandas (`src/features/windows.py`) + Feast (offline Parquet + online SQLite) | 10 window features (6 neighbour-relative for model), materialized per DAG run ([ADR 005](docs/adr/005-feature-store-feast-and-pandas.md)) |
| Data versioning | Chronological YAML split + SHA-256 hashes (`manifest.json` + MLflow params) | Deterministic content hashes per split ([ADR 006](docs/adr/006-data-versioning-sha256.md)) |
| Orchestration | Apache Airflow 3 (`LocalExecutor` on PostgreSQL) | Daily DAG `gate -> features -> drift -> retrain`, `retries=2`, Alertmanager failure callback ([ADR 007](docs/adr/007-orchestration-airflow.md)) |
| Model, HPO & registry | XGBoost + Optuna (TPE, recall-constrained) + MLflow 3 | Aliases `candidate`/`production`/`archived`; Rule-based and Isolation Forest comparison baselines ([ADR 008](docs/adr/008-model-xgboost-optuna-mlflow.md)) |
| Drift & retrain gate | Evidently AI (`0.7.23`, PSI + KS) + 4h cooldown + F1/recall gate | Retrains on train + recent gated stream data; auto-reloads BentoML on promotion ([ADR 009](docs/adr/009-drift-evidently.md)) |
| Serving, alerts & monitoring | BentoML + `live_scorer` + Python `http.server` receiver + Prometheus + Alertmanager + Pushgateway + Grafana 12.3 | `/predict`, `/info`, `/health`, `/reload-model`, `/metrics`, 3-layer SLI/SLO & burn-rate alerts ([ADR 010](docs/adr/010-serving-alerting-observability.md)) |
| Data streamer | Python 60x+ replay + hot-reloaded JSON scenario + truth log | Supports `offset`, `spike`, `drift`, `stuck`, `shift_all`, `silent`, `corrupt`, `replay` ([ADR 011](docs/adr/011-data-streamer.md)) |
| Deployment & CI/CD | Docker Compose + GitLab CI (`ruff`, `pytest`, Kaniko build, Trivy scan) | Single-command clean-state startup and 4-stage CI pipeline |

## Team

| NIM | Name | Role & Responsibilities |
|:---|:---|:---|
| `13523097` | Shanice Feodora Tjahjono | **Data Quality, Chaos Testing & Documentation**: 8-rule quality gate & data quality SLIs, model quality proxy evaluation, chaos & robustness testing (C01, C03, C05, C07, C08, C11), Architecture Decision Records (ADRs), and Final Report |
| `13523126` | Brian Ricardo Tamin | **Streaming DataOps, Features, Serving & Platform Integration**: Data streamer & fault injection, Kafka ingestion, data contract & DLQ, raw storage & data versioning, feature engineering & Feast, BentoML serving, Docker Compose & GitLab CI/CD, end-to-end integration |
| `13523142` | Nathanael Rachmat | **ML Pipeline, Orchestration & Observability**: Data split design, XGBoost + Optuna training & MLflow registry/promotion gate, Evidently drift & retrain loop, Apache Airflow DAG, webhook & Alertmanager routing, Prometheus/Grafana SLI/SLO monitoring & baseline calibration |
