# ADR 001: Message broker dengan Apache Kafka (KRaft)

- Status: Accepted
- Tanggal: 2026-12-29

## Context

Pembacaan 54 sensor dialirkan dari streamer ke ingestion melalui message broker. Urutan pesan harus terjaga per sensor, dan lonjakan laju pesan 10× (C10) tidak boleh menghilangkan pesan.

## Decision

Memakai **Apache Kafka 3.9.0 dalam mode KRaft** dengan satu node yang merangkap broker dan controller. Klien Python-nya adalah **confluent-kafka**.

- Topik `readings` memiliki 6 partisi dan topik `dlq` 1 partisi, keduanya dengan replication factor 1.
- Key pesan adalah `moteid`, sehingga semua pesan satu sensor masuk ke partisi yang sama.
- Topik dibuat oleh `infra/kafka/create-topics.sh`. Pembuatan topik otomatis dimatikan.

## Alternatives Considered

| Alternatif | Alasan tidak dipilih |
|:---|:---|
| Redpanda | Kompatibel dengan API Kafka dan ringan, tetapi Kafka adalah broker utama yang diajarkan di kuliah. |
| RabbitMQ | Berorientasi antrean. Urutan per sensor dan pembacaan ulang dari offset lebih alami di log berpartisi Kafka. |
| Kafka dengan ZooKeeper | Menambah satu layanan yang tidak diperlukan karena KRaft sudah tersedia. |

## Rationale

Partisi berdasarkan `moteid` langsung memenuhi syarat urutan per sensor. Pesan tersimpan di broker, sehingga consumer yang tertinggal bisa mengejar. KRaft mengurangi jumlah container, dan confluent-kafka adalah klien Python yang matang.

## Consequences

- Positif: consumer dapat membaca ulang pesan dari offset, dan jumlah consumer dapat ditambah sampai 6 dalam satu group.
- Negatif: satu broker tanpa replikasi berarti Kafka menjadi single point of failure. Ini diterima untuk lingkungan demo.
- Urutan hanya dijamin per partisi, bukan antarsensor. Jendela fitur karena itu memakai waktu kejadian (lihat [ADR 005](005-feature-store-feast-and-pandas.md)).

## Referensi

`docker-compose.yml`, `infra/kafka/create-topics.sh`, `src/streamer/publish.py`, `src/ingestion/consumer.py`
