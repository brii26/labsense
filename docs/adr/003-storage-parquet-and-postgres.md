# ADR 003: Penyimpanan dengan Parquet dan PostgreSQL

- Status: Accepted
- Tanggal: 2026-12-29

## Context

Data mentah harus disimpan apa adanya dan dipartisi menurut waktu. Sistem juga memerlukan tempat untuk data operasional yang perlu di-query, yaitu isi DLQ, data karantina, dan alert. Pesan duplikat tidak boleh tercatat ganda (C08).

## Decision

- **Data mentah: file Parquet di Docker volume `raw_data`**, dipartisi menurut waktu kejadian (`date=/hour=`). Isi pesan disimpan sebagai byte asli bersama key, partisi, offset, dan timestamp Kafka.
- Penulisan dilakukan per micro-batch: 500 pesan atau 1,5 detik, mana yang lebih dulu.
- Pesan dengan pasangan `moteid` dan `timestamp` yang sudah pernah diterima **tidak ditulis lagi**.
- **Data operasional: PostgreSQL 16**, dengan tabel `dlq`, `quarantine`, dan `alerts`.

## Alternatives Considered

| Alternatif | Alasan tidak dipilih |
|:---|:---|
| MinIO (object storage) | Menambah layanan dan kredensial, padahal dataset hanya sekitar 130 MB dan dipakai di satu mesin. |
| TimescaleDB | Unggul untuk query deret waktu, tetapi data mentah di sini dibaca per file untuk pemrosesan batch. |
| Semua data di PostgreSQL | Data mentah lebih murah disimpan dan dibaca langsung oleh pandas dalam format kolom. |
| Menyimpan duplikat di data mentah | Rencana awal. Tidak dipakai karena C08 mensyaratkan data tidak tercatat ganda di penyimpanan. |

## Rationale

Parquet ringkas, membawa skema, dan langsung dibaca pandas serta Feast. Partisi memakai waktu kejadian agar pesan terlambat tetap masuk ke jam yang benar. Satu PostgreSQL cukup untuk seluruh kebutuhan tabel.

## Consequences

- Positif: tidak ada layanan penyimpanan tambahan, dan byte asli tetap tersedia untuk pemeriksaan.
- Negatif: volume lokal terikat pada satu mesin dan tidak direplikasi.
- Negatif: micro-batch menghasilkan banyak file kecil.
- Keterbatasan: daftar pesan yang sudah diterima hanya ada di memori. Setelah consumer restart, duplikat dari sesi sebelumnya dapat tertulis lagi di data mentah. Quality gate dan pembuatan fitur tetap membuangnya.
- Keterbatasan: pesan yang masih di buffer dapat hilang dari data mentah jika consumer mati mendadak setelah offset-nya di-commit.

## Referensi

`src/ingestion/raw_store.py`, `src/ingestion/consumer.py`, `infra/postgres/init.sql`, `docker-compose.yml`
