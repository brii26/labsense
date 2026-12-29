# ADR 011: Data streamer dengan Python dan skenario JSON

- Status: Accepted
- Tanggal: 2026-12-29

## Context

Data Intel Lab harus diputar ulang sebagai stream sensor dari titik waktu acak, minimal 60× lebih cepat, dan dapat diulang dengan seed yang sama. Streamer juga harus bisa menyuntikkan gangguan tanpa restart berdasarkan file skenario, dan mencatat setiap perubahan di truth log.

## Decision

Memakai **program Python sendiri** di `src/streamer/`.

- Titik awal dipilih dari seed. Keduanya dicetak di baris pertama output.
- Jeda antarpesan mengikuti waktu asli dibagi faktor kecepatan (default 60).
- `timestamp` (waktu kejadian) dan `send_time` (waktu kirim) adalah field terpisah.
- Skenario berupa **file JSON** yang dibaca ulang saat file berubah. Ada 8 jenis gangguan: `offset`, `drift`, `stuck`, `silent`, `spike`, `shift_all`, `corrupt`, dan `replay`.
- Truth log berformat JSON Lines, dengan satu baris ringkasan per gangguan.

Format skenario dijelaskan di [scenario-format.md](../scenario-format.md).

## Alternatives Considered

| Alternatif | Alasan tidak dipilih |
|:---|:---|
| Kafka Connect (file source) | Tidak menyediakan jeda berdasarkan waktu kejadian, titik awal acak, dan injeksi gangguan. |
| Alat load test seperti Locust atau k6 | Dirancang untuk membangkitkan beban, bukan memutar ulang data historis sesuai urutan waktu. |
| Skenario YAML | JSON cukup dan dapat dibaca dengan pustaka standar Python. |
| Skenario lewat argumen CLI | Tidak dapat diubah saat streamer berjalan. |

## Rationale

Kebutuhannya spesifik: replay berwaktu, seed, injeksi langsung, dan truth log. Program kecil memenuhi semuanya dan mudah diuji. Fungsi injeksi yang sama juga dipakai untuk memeriksa label training terhadap gangguan yang benar-benar diterapkan.

## Consequences

- Positif: sesi yang sama dapat diulang dengan file, seed, dan jumlah baris yang sama.
- Negatif: seluruh baris file dimuat ke memori sebelum replay dimulai.
- Keterbatasan: layanan `streamer` di Compose memakai seed default 42, sehingga titik awalnya selalu sama. Ubah `STREAMER_SEED` untuk titik awal lain.
- Keterbatasan: layanan Compose belum mengaktifkan `--scenario` dan `--truth-log`. Uji injeksi memerlukan perintah streamer tersendiri.
- Keterbatasan: Compose memutar `stream.txt`, yang hanya berisi baris lengkap 8 kolom. Baris pendek dari data asli tidak ikut terkirim.
- Keterbatasan: truth log mencatat jumlah serta baris pertama dan terakhir per gangguan, bukan setiap pesan satu per satu, dan baru ditulis saat streamer selesai.

## Referensi

`src/streamer/replay.py`, `src/streamer/inject.py`, `src/streamer/scenario.py`, `src/streamer/publish.py`, `src/data/split_dataset.py`
