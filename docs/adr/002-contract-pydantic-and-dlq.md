# ADR 002: Kontrak data dengan Pydantic dan dead-letter queue

- Status: Accepted
- Tanggal: 2026-12-29

## Context

Setiap pesan harus divalidasi terhadap kontrak data (field wajib, tipe, rentang). Pesan yang gagal harus masuk DLQ beserta alasannya, sementara pipeline tetap berjalan (C07).

## Decision

Pesan dikirim sebagai **JSON** dan divalidasi di consumer dengan model **Pydantic** `Reading`.

- Kontrak mewajibkan `moteid` (1–54), `timestamp`, `epoch`, `temperature` (-40 sampai 60), `humidity` (0–100), `light` (≥ 0), dan `voltage` (0–3,5). `send_time` opsional. Field lain ditolak.
- Pesan gagal dikirim ke topik Kafka **`dlq`** dengan key dan isi asli. Alasannya ada di header `error_reason`, dan asalnya (topik, partisi, offset) di header `source`.
- Pesan yang sama disalin ke tabel PostgreSQL **`dlq`**.

## Alternatives Considered

| Alternatif | Alasan tidak dipilih |
|:---|:---|
| Avro dengan Schema Registry | Serializer menolak pesan rusak di sisi producer, padahal pesan rusak harus sampai ke broker agar bisa diarahkan ke DLQ. Juga menambah satu layanan. |
| JSON Schema | Memerlukan skema terpisah dari kode Python, sedangkan Pydantic menggabungkan skema, parsing, dan pesan error. |
| DLQ hanya di Kafka | Sulit di-query dan dicocokkan dengan truth log. |
| DLQ hanya di PostgreSQL | Pesan gagal tidak lagi tersedia sebagai stream untuk diproses ulang. |

## Rationale

Validasi di consumer membuat semua pesan, termasuk yang rusak, melewati jalur yang sama. Error Pydantic diubah menjadi alasan singkat per field, misalnya `humidity: less_than_equal`. Topik menjaga alur streaming, dan tabel memudahkan pemeriksaan.

## Consequences

- Positif: satu pesan rusak tidak menghentikan consumer, dan jumlah pesan valid serta tidak valid tersedia sebagai metrik `labsense_messages_total`.
- Negatif: JSON lebih besar daripada Avro, dan evolusi skema tidak dikelola oleh registry.
- Negatif: penulisan ke topik dan ke tabel tidak atomik, sehingga isinya dapat berbeda jika proses berhenti di antara keduanya.
- Rentang nilai muncul di kontrak dan di quality gate ([ADR 004](004-quality-gate-pandas.md)), jadi keduanya harus diubah bersamaan.

## Referensi

`src/ingestion/contract.py`, `src/ingestion/dlq.py`, `src/ingestion/consumer.py`, `infra/postgres/init.sql`
