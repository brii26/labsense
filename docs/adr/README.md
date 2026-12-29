# Architecture Decision Records

Satu ADR per komponen utama LabSense. Isi ADR mengikuti kode dan `docker-compose.yml` saat ini, bukan rencana awal. Jika rencana awal berbeda, rencana itu dicatat di *Alternatif yang Dipertimbangkan*, dan keterbatasan yang diketahui dicatat di *Konsekuensi*.

## Daftar ADR

| ADR | Keputusan |
|:---|:---|
| [001](001-broker-kafka-kraft.md) | Message broker: Apache Kafka mode KRaft dengan confluent-kafka |
| [002](002-contract-pydantic-and-dlq.md) | Kontrak data: Pydantic (JSON), DLQ di topik Kafka dan tabel PostgreSQL |
| [003](003-storage-parquet-and-postgres.md) | Penyimpanan: Parquet di Docker volume dan PostgreSQL |
| [004](004-quality-gate-pandas.md) | Quality gate: 8 aturan pandas |
| [005](005-feature-store-feast-and-pandas.md) | Fitur: pandas, dengan Feast sebagai feature store |
| [006](006-data-versioning-sha256.md) | Versi data: hash SHA-256 |
| [007](007-orchestration-airflow.md) | Orkestrasi: Apache Airflow |
| [008](008-model-xgboost-optuna-mlflow.md) | Model dan training: XGBoost, Optuna, MLflow |
| [009](009-drift-evidently.md) | Drift, retrain, dan gate: Evidently (PSI dan KS) |
| [010](010-serving-alerting-observability.md) | Serving, alert, dan monitoring: BentoML, webhook receiver, Prometheus, Alertmanager, Grafana |
| [011](011-data-streamer.md) | Data streamer: program Python dengan skenario JSON |

## Cakupan komponen wajib (spesifikasi Bagian 5)

| Komponen wajib | ADR |
|:---|:---|
| Data streamer | 011 |
| Ingestion streaming | 001, 002, 003 |
| Quality gate | 004 |
| Fitur | 005 |
| Orkestrasi | 007 |
| Training terlacak | 006, 008 |
| Serving dan alert | 010 |
| Loop drift, retrain, dan gate | 009 |

## Template

Setiap ADR memakai lima bagian yang sama:

- **Latar Belakang**: kebutuhan yang harus dijawab.
- **Keputusan**: apa yang dipilih dan bagaimana dipakai.
- **Alternatif yang Dipertimbangkan**: pilihan lain dan alasan tidak dipakai.
- **Alasan**: alasan utama keputusan.
- **Konsekuensi**: dampak positif, dampak negatif, dan keterbatasan yang diketahui.

Jika implementasi berubah, perbarui ADR terkait di merge request yang sama.
