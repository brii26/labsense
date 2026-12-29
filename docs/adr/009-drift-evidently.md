# ADR 009: Drift, retrain, dan gate dengan Evidently

- Status: Accepted
- Tanggal: 2026-12-29

## Context

Distribusi fitur periode berjalan harus dibandingkan dengan data training memakai uji statistik yang dijustifikasi. Jika drift melewati ambang, model dilatih ulang dan hanya dipromosikan jika lolos gate. Model lama harus tetap tersimpan.

## Decision

Memakai **Evidently 0.7.23** untuk menghitung **PSI** dan **uji Kolmogorov-Smirnov (KS)** per fitur.

| Tahap | Aturan |
|:---|:---|
| Fitur dianggap drift | PSI > 0,2 |
| Data dianggap drift | Lebih dari 30% fitur drift |
| Retrain dijalankan | Data drift dan retrain terakhir minimal 4 jam data sebelumnya |
| Challenger dipromosikan | F1 canary ≥ 0,50, recall canary ≥ 0,80, dan F1 minimal 0,02 di atas production |

**PSI menentukan keputusan.** P-value KS (α = 0,05) hanya dilaporkan sebagai pendamping. Retrain memakai data training ditambah data hari berjalan yang lolos quality gate.

## Alternatives Considered

| Alternatif | Alasan tidak dipilih |
|:---|:---|
| Uji statistik buatan sendiri | PSI dan KS harus ditulis dan diuji sendiri, padahal Evidently sudah menyediakannya. |
| Alibi Detect | Unggul untuk drift multivariat dan data gambar atau teks, yang tidak diperlukan untuk 10 fitur numerik. |
| KS sebagai penentu | Dengan ribuan jendela, p-value mendekati 0 untuk hampir semua fitur sehingga selalu terbaca drift. |
| Retrain terjadwal tanpa cek drift | Melatih ulang walaupun data tidak berubah. |

## Rationale

PSI mengukur besar perubahan dan tidak terlalu bergantung pada jumlah data, sehingga lebih cocok sebagai pemicu. Syarat proporsi fitur mencegah satu fitur memicu retrain. Cooldown dan selisih F1 minimum mencegah retrain beruntun dan pergantian model tanpa peningkatan yang jelas.

## Consequences

- Positif: model lama tetap ada di registry dan dapat dikembalikan.
- Negatif: versi Evidently harus dikunci karena API-nya berubah antarrilis.
- Negatif: gate memakai canary set yang tetap. Challenger yang lebih cocok untuk kondisi baru dapat ditolak. Pada uji C05, challenger tidak pernah mencapai selisih +0,02 (lihat [defects.md](../defects.md)).
- Keterbatasan: retrain dari DAG tidak memanggil `/reload-model`. Setelah promosi, layanan prediksi harus dimuat ulang secara manual. Pemanggilan otomatis hanya tersedia lewat opsi `--service` pada `src/drift/run_retrain.py`.

## Referensi

`src/drift/detector.py`, `src/drift/gate.py`, `src/drift/run_retrain.py`, `src/pipeline/steps.py`
