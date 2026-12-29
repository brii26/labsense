# ADR 008: Model dan training dengan XGBoost, Optuna, dan MLflow

- Status: Accepted
- Tanggal: 2026-12-29

## Context

Model harus memberi `fault_score` dan `is_fault` per sensor setiap 5 menit. Setiap run training harus mencatat parameter, fitur, versi data, F1 pada canary set, dan artefak model. Model didaftarkan di registry dengan status yang jelas.

## Decision

- **Model: XGBoost** (klasifikasi biner). Label berasal dari gangguan sintetis offset dan drift perlahan yang disuntikkan ke data normal.
- **Hyperparameter: Optuna** dengan sampler TPE ber-seed tetap. Pencarian memaksimalkan F1 pada validation set, dengan ambang keputusan yang dipilih agar recall minimal 0,80.
- **Pencatatan dan registry: MLflow 3** yang mendukung server HTTP + PostgreSQL (`MLFLOW_TRACKING_URI=http://mlflow:5000`, dengan `--artifacts-destination /mlflow --serve-artifacts`) di Docker Compose, serta fallback **SQLite lokal** di `data/mlflow` untuk unit test dan CLI offline. Status model memakai alias `candidate`, `production`, dan `archived`.

## Alternatives Considered

| Alternatif | Alasan tidak dipilih |
|:---|:---|
| Isolation Forest | Tidak memakai label, padahal label dari gangguan sintetis tersedia. Diimplementasikan sebagai pembanding di `src/training/baselines.py`. |
| Rule-based pada `temp_diff_nb` | Mudah dijelaskan tetapi hanya memakai satu fitur. Juga diimplementasikan sebagai pembanding. |
| Grid search atau random search | Memerlukan lebih banyak percobaan untuk ruang pencarian yang sama. |
| MLflow registry stages | Sudah deprecated di MLflow 3, sehingga diganti alias. |
| MLflow server dengan PostgreSQL | Rencana awal. Store lokal menyimpan run dan registry dalam satu folder dan tidak memerlukan layanan yang berjalan. |

## Rationale

XGBoost kuat untuk data tabular, menerima nilai kosong secara langsung, dan cepat dilatih ulang. Label sintetis memungkinkan F1 dihitung secara konsisten. Batas recall mencegah pencarian memilih ambang tinggi yang melewatkan banyak sensor rusak.

## Consequences

- Positif: setiap versi model tetap tersimpan, sehingga rollback cukup dengan memindahkan alias.
- Positif: training, Airflow retrain, dan BentoML serving dalam Docker Compose berbagi MLflow server PostgreSQL yang sama (`http://mlflow:5000`) lengkap dengan proxy artefak HTTP, sehingga seluruh run, parameter, metrik, dan alias tampil di UI MLflow.
- Negatif: model belajar dari gangguan sintetis, sehingga jenis kerusakan lain dapat terlewat.
- Keterbatasan: trial Optuna disimpan sebagai CSV, bukan nested run MLflow. Hanya hasil training yang dicatat di MLflow.

## Referensi

`src/training/train.py`, `src/training/tune.py`, `src/training/track.py`, `src/training/registry.py`, `src/training/labels.py`
