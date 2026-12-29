# ADR 007: Orkestrasi dengan Apache Airflow

- Status: Accepted
- Tanggal: 2026-12-29

## Context

Pipeline terjadwal harus menjalankan quality gate, fitur, cek drift, lalu retrain dan gate jika perlu. Setiap langkah harus aman diulang, dan kegagalan harus memicu notifikasi (C11).

## Decision

Memakai **Apache Airflow 3** dengan satu DAG harian, `labsense_pipeline`: `gate → features → drift → retrain`.

- Setiap task bekerja pada tanggal run (`ds`), bukan waktu saat ini.
- Task `gate`, `features`, dan `drift` menulis satu file per hari yang selalu ditimpa.
- Task `retrain` memeriksa run retrain sebelumnya di MLflow dan melewati retrain dalam masa cooldown.
- `on_failure_callback` mengirim alert `PipelineTaskFailed` ke Alertmanager.

## Alternatives Considered

| Alternatif | Alasan tidak dipilih |
|:---|:---|
| Prefect | Ringan dan nyaman untuk Python, tetapi Airflow dipakai di kuliah. |
| Dagster | Model berbasis aset cocok untuk data, tetapi menambah konsep baru bagi tim. |
| Kubeflow Pipelines | Memerlukan Kubernetes, sedangkan sistem dijalankan dengan Docker Compose. |
| Cron | Tidak menyediakan dependensi antartask, riwayat run, dan callback kegagalan. |

## Rationale

Airflow menyediakan penjadwalan, backfill, riwayat run, dan callback kegagalan. Logika setiap langkah ada di `src/pipeline/steps.py`, terpisah dari DAG, sehingga dapat diuji tanpa scheduler.

## Consequences

- Positif: run ulang untuk hari yang sama menimpa file yang sama, sehingga data tidak berganda.
- Keterbatasan: **Airflow belum menjadi layanan di `docker-compose.yml`** dan harus dijalankan terpisah. Repositori juga belum menetapkan executor maupun koneksi metadata. Rencananya adalah LocalExecutor dengan database `airflow` di PostgreSQL, yang sudah dibuat tetapi belum dipakai.
- Keterbatasan: jumlah retry belum diatur di DAG.
- Keterbatasan: DAG membaca `data/splits/stream.txt`, bukan Parquet hasil ingestion.
- Keterbatasan: pada uji C11 langkah pipeline dipanggil langsung, tanpa scheduler Airflow (lihat [defects.md](../defects.md)).

## Referensi

`airflow/dags/labsense_pipeline.py`, `src/pipeline/steps.py`, `src/pipeline/notify.py`
