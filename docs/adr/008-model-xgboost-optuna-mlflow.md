# ADR 008: Model dan training dengan XGBoost, Optuna, dan MLflow

- Status: Accepted
- Tanggal: 2026-12-29

## Context

Model harus memberi `fault_score` dan `is_fault` per sensor setiap 5 menit. Setiap run training harus mencatat parameter, fitur, versi data, F1 pada canary set, dan artefak model. Model didaftarkan di registry dengan status yang jelas.

## Decision

- **Model: XGBoost** (klasifikasi biner). Label berasal dari gangguan sintetis offset dan drift perlahan yang disuntikkan ke data normal.
- **Hyperparameter: Optuna** dengan sampler TPE ber-seed tetap. Pencarian memaksimalkan F1 pada validation set, dengan ambang keputusan yang dipilih agar recall minimal 0,80.
- **Pencatatan dan registry: MLflow 3** dengan store **SQLite lokal** di `data/mlflow`. Status model memakai alias `candidate`, `production`, dan `archived`.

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
- Negatif: model belajar dari gangguan sintetis, sehingga jenis kerusakan lain dapat terlewat.
- Negatif: recall production model pada canary tercatat 0,55–0,79, di bawah target 0,80 (lihat [defects.md](../defects.md)).
- Keterbatasan: container `mlflow` di `docker-compose.yml` memakai PostgreSQL, tetapi training dan serving memakai store SQLite. Run training karena itu **tidak muncul** di UI container tersebut.
- Keterbatasan: trial Optuna disimpan sebagai CSV, bukan nested run MLflow. Hanya hasil training yang dicatat di MLflow.
- Negatif: SQLite tidak cocok untuk beberapa training yang menulis bersamaan.

## Referensi

`src/training/train.py`, `src/training/tune.py`, `src/training/track.py`, `src/training/registry.py`, `src/training/labels.py`
