# ADR 005: Fitur dengan pandas dan Feast

- Status: Accepted
- Tanggal: 2026-12-29

## Context

Pembacaan harus di-resample per sensor ke jendela 5 menit, digabung dengan koordinat sensor, dan menghasilkan minimal 4 fitur termasuk `temp_diff_nb`. Definisi fitur harus sama saat training dan serving, dan data historis harus point-in-time correct.

## Decision

- **Perhitungan fitur memakai pandas**, dengan satu implementasi di `src/features/windows.py`. Training, pipeline harian, dan live scorer memanggil fungsi yang sama.
- `temp_diff_nb` adalah selisih suhu rata-rata sensor terhadap **median 5 sensor terdekat** pada jendela yang sama.
- Ada 10 fitur jendela. Model memakai 6 fitur yang relatif terhadap sensor itu sendiri atau tetangganya.
- **Feast** menyimpan definisi feature view `window_5min`, dengan offline store file Parquet dan **online store SQLite**. `src/features/materialize.py` menyediakan penulisan offline, materialisasi, dan pembacaan online.

## Alternatives Considered

| Alternatif | Alasan tidak dipilih |
|:---|:---|
| Spark | Sekitar 2 juta baris masih muat di memori, jadi biaya operasionalnya tidak sepadan. |
| SQL kustom | Perhitungan tetangga terdekat dan rolling window lebih sulit diuji dan dipakai ulang di training dan serving. |
| Feast dengan online store PostgreSQL | Rencana awal. SQLite berupa file lokal dan tidak memerlukan koneksi atau konfigurasi tambahan. |

## Rationale

Satu implementasi pandas mencegah perbedaan fitur antara training dan serving. Fitur relatif dipilih agar perubahan suhu seluruh ruangan (C05) tidak terbaca sebagai sensor rusak. Median tetangga lebih tahan jika salah satu tetangga rusak. Feast memberi definisi fitur yang eksplisit dan pembacaan historis berdasarkan waktu kejadian.

## Consequences

- Positif: jendela memakai waktu kejadian, sehingga pesan terlambat masuk ke jendela yang benar (C09). `src/features/pit.py` memeriksa bahwa sebagian fitur tidak bergantung pada data masa depan.
- Positif: task `features` pada DAG Airflow harian otomatis menulis offline Parquet (`data/features/windows.parquet`) dan mematerialisasi fitur ke online store Feast (`data/feast/online.db`).
- Keterbatasan: jalur prediksi live (`live_scorer.py` -> BentoML `/predict`) masih mengirim fitur hasil hitung pandas langsung di body request untuk latensi rendah; konsistensi training dan serving tetap dijamin karena semua jalur memakai implementasi bersama `src/features/windows.py`.
- Negatif: online store SQLite tidak cocok untuk banyak penulis atau banyak mesin. Database `feast_online` di PostgreSQL sudah dibuat tetapi belum dipakai.

## Referensi

`src/features/windows.py`, `src/features/materialize.py`, `src/features/pit.py`, `feast_repo/`, `src/training/train.py`
