# ADR 010: Serving, alert, dan monitoring

- Status: Accepted
- Tanggal: 2026-12-29

## Context

Layanan prediksi harus memuat model production dari registry, mengembalikan `fault_score` dan `is_fault`, serta mengekspos metrik operasional. Alert dikirim ke webhook berisi moteid, lokasi, waktu, fitur yang menyimpang, dan `fault_score`. Aturan alert harus memperhitungkan kompresi waktu streamer.

## Decision

- **Serving: BentoML**, dengan endpoint `/predict`, `/info`, `/health`, `/reload-model`, dan `/metrics`.
- **Live scorer**: proses Python yang membaca Parquet hasil ingestion, membuat fitur, memanggil `/predict`, dan mengirim alert fault.
- **Penerima alert: `http.server` dari pustaka standar Python**, dengan validasi Pydantic. `/alerts` menyimpan alert fault ke tabel `alerts`, dan `/alertmanager` menerima webhook Alertmanager.
- **Monitoring: Prometheus dan Grafana**, dengan Pushgateway untuk job batch.
- **Routing alert: Alertmanager.**

Ada dua jalur alert:

1. Live scorer → `/alerts` → PostgreSQL. Jalur ini membawa payload lengkap.
2. Metrik layanan → aturan Prometheus → Alertmanager → `/alertmanager`. Jalur ini untuk alert operasional.

Pada replay 60×, `for: 10s` di aturan `SensorFaultDetected` setara dengan 10 menit data, atau dua jendela.

## Alternatives Considered

| Alternatif | Alasan tidak dipilih |
|:---|:---|
| FastAPI untuk layanan prediksi | Metrik, latensi, dan pengelolaan worker harus dirakit sendiri. BentoML menyediakannya dan dipakai di kuliah. |
| FastAPI untuk penerima alert | Rencana awal. Dua endpoint POST cukup dilayani pustaka standar tanpa framework tambahan. |
| Notifikasi Discord | Pernah direncanakan. Memerlukan layanan eksternal dan URL webhook rahasia. |
| Prometheus tanpa Alertmanager | Tidak ada pengelompokan, deduplikasi, dan routing alert. |

## Rationale

BentoML memisahkan layanan dari kode model dan menyediakan metrik Prometheus. Alert fault dikirim langsung oleh live scorer karena payload wajib seperti lokasi dan fitur yang menyimpang tidak tersedia di label metrik. Pushgateway diperlukan karena job batch selesai sebelum sempat di-scrape.

## Consequences

- Positif: alert yang sama tidak tersimpan ganda karena `alert_id` unik per sensor dan jendela.
- Positif: model baru dapat dimuat lewat `/reload-model` tanpa restart, dan dipanggil otomatis setelah promosi pada pipeline retrain.
- Positif: receiver `labsense-webhook` dan `pipeline-failure` di Alertmanager keduanya mengirim webhook ke `http://alert-receiver:8001/alertmanager` (terverifikasi live menerima `SensorFaultDetected`, `SLOFastBurn`, dan `PipelineTaskFailed`).
- Keterbatasan: webhook dari Alertmanager dicatat di log dan memori receiver (hanya `/alerts` fault payload lengkap yang ditulis ke tabel PostgreSQL `alerts`).
- Keterbatasan: aturan `SensorFaultDetected` memakai ambang tetap 0,5, sedangkan `is_fault` memakai ambang dari model. Kedua jalur dapat memberi hasil berbeda.
- Keterbatasan: layanan menilai fitur yang dikirim `live_scorer` dan belum mengambil fitur dari Feast (lihat [ADR 005](005-feature-store-feast-and-pandas.md)).
- Durasi aturan alert disetel untuk 60× dan harus disesuaikan jika kecepatan replay berubah.
- `serving` dan `live-scorer` hanya aktif dengan profile Compose `demo` (`serving` juga dengan profile `serving`).

## Referensi

`src/serving/`, `src/alert_receiver/`, `infra/monitoring/`, `docker-compose.yml`, `docs/alert-payload.md`
