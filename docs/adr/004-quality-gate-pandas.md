# ADR 004: Quality gate dengan aturan pandas

- Status: Accepted
- Tanggal: 2026-12-29

## Context

Data harus melewati minimal 8 aturan kualitas sebelum dipakai untuk fitur dan training. Setiap aturan harus memiliki keputusan tertulis: lolos, karantina, atau buang.

## Decision

Quality gate ditulis sebagai **8 aturan pandas** di `src/quality/gate.py`. Setiap aturan memiliki nomor, nama, keputusan, dan fungsi pemeriksa.

- Aturan 1–6 (moteid, timestamp, suhu, kelembapan, tegangan, cahaya): **karantina**.
- Aturan 7 (`moteid` dan `timestamp` berulang): **buang**.
- Aturan 8 (tegangan di bawah 2,1 V): **lolos**, hanya dihitung.

Daftar lengkap dan alasan setiap aturan ada di [quality-rules.md](../quality-rules.md).

## Alternatives Considered

| Alternatif | Alasan tidak dipilih |
|:---|:---|
| Great Expectations 1.x | Rencana awal. Paketnya tidak dapat dipakai di lingkungan Nix proyek karena dependensi `posthog` ditandai rusak. |
| Pandera | Cocok untuk validasi skema DataFrame, tetapi pemetaan ke tiga keputusan tetap harus ditulis sendiri. |

## Rationale

Kebutuhan utamanya adalah mengarahkan setiap baris ke salah satu dari tiga keputusan, bukan hanya melaporkan lulus atau gagal. Dengan pandas, logika itu singkat, mudah diuji, dan tidak menambah dependensi. Fungsi `route` yang sama dipakai oleh pipeline harian, training, dan live scorer.

## Consequences

- Positif: aturan sama di semua jalur, dan metrik validitas serta kelengkapan dihitung pada setiap run pipeline.
- Positif: `steps.gate` di DAG harian menyimpan baris karantina secara idempoten (delete-then-insert per `partition_key`) ke tabel PostgreSQL `quarantine`, sehingga retry tidak menggandakan baris.
- Negatif: tidak ada laporan HTML dan katalog expectation bawaan seperti di Great Expectations.
- Pindah ke Great Expectations nanti cukup mengganti isi setiap aturan. Nama dan keputusannya tetap.

## Referensi

`src/quality/gate.py`, `src/pipeline/steps.py`, `docs/quality-rules.md`
