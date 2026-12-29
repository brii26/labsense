# Laporan Tugas Besar 2 X-Ops: LabSense

**IF4054, kelompok 13523097, 13523126, 13523142**

| NIM | Nama |
|:---|:---|
| 13523097 | TODO(tim) |
| 13523126 | TODO(tim) |
| 13523142 | TODO(tim) |

Video demo: TODO(tim)

## 1. Executive Summary

LabSense memantau 54 sensor lingkungan di sebuah lab riset dan mendeteksi sensor yang kemungkinan rusak setiap 5 menit data. Tantangan utamanya adalah membedakan **sensor yang rusak**, yang menyimpang dari tetangganya, dari **ruangan yang berubah**, ketika semua sensor bergeser bersama.

Sistem memutar ulang data Intel Berkeley Research Lab sebagai stream 60× lebih cepat. Pesan divalidasi, disaring quality gate, diubah menjadi fitur jendela 5 menit, lalu dinilai model XGBoost. Sensor yang dicurigai rusak menghasilkan alert ke webhook. Pipeline harian memeriksa drift, melatih ulang model jika perlu, dan mempromosikannya hanya jika lolos gate.

**Yang sudah terbukti dalam pengujian:**

- Layanan prediksi stabil: ketersediaan 100% dan latensi p95 9,7 ms pada baseline.
- Semua 45 pesan rusak masuk DLQ dengan alasan yang benar (C07).
- Pengiriman ulang 900 pesan tidak menambah baris tersimpan dan tidak mengubah fitur (C08).
- Kenaikan suhu seluruh ruangan sebesar 4 °C tidak menambah alert fault (C05).
- Langkah pipeline yang gagal dapat diulang dengan hasil identik (C11).

**Yang belum memenuhi target:**

- Model melewatkan banyak gangguan. Recall pada canary probe rata-rata 0,65, di bawah target 0,80. Offset +5 °C hanya terdeteksi di 3 dari 18 jendela (C01).
- Pada hari uji 21 Maret, 21,6% jendela ditandai rusak tanpa ada gangguan yang disuntikkan, karena distribusi datanya sudah bergeser dari data training.
- Retrain dan gate setelah drift belum diuji secara langsung.

Kesimpulannya, bagian DataOps bekerja andal pada kasus yang diuji, sedangkan kualitas deteksi model masih menjadi kelemahan utama. Hasil ini berasal dari versi model sebelum perbaikan terakhir, sehingga pengujian ulang adalah langkah berikutnya yang paling penting.

## 2. Arsitektur Sistem

### 2.1 Komponen dan alur data

```mermaid
flowchart LR
    subgraph Stream["Jalur streaming"]
        S[Data streamer] --> K[(Kafka: readings)]
        K --> C[Consumer dan kontrak data]
        C -->|semua pesan, tanpa duplikat| R[(Parquet mentah)]
        C -->|tidak valid| D[(DLQ: Kafka dan PostgreSQL)]
        R --> L[Live scorer: quality gate dan fitur]
        L <-->|fitur, fault_score| B[Layanan prediksi BentoML]
        L -->|alert fault| W[Webhook receiver]
        W --> P[(PostgreSQL: alerts)]
    end

    subgraph Batch["Pipeline harian Airflow"]
        SP[(Split stream)] --> G[Quality gate] --> F[Fitur 5 menit] --> DR[Cek drift]
        DR -->|drift| T[Retrain] --> Q{Lolos gate?}
    end

    Q -->|ya: production| M[(MLflow registry)]
    Q -->|tidak: tetap candidate| M
    M --> B

    B -->|metrik| PR[Prometheus]
    C -->|metrik| PR
    G -->|Pushgateway| PR
    DR -->|Pushgateway| PR
    PR --> GR[Grafana]
    PR --> AM[Alertmanager]
    AM --> W
    Batch -->|task gagal| AM
```

Alur data dari streamer sampai alert:

1. **Data streamer** mengirim pembacaan ke Kafka dengan key `moteid`, sehingga urutan per sensor terjaga. Waktu kejadian dan waktu kirim adalah field terpisah.
2. **Consumer** memeriksa kontrak data. Pesan yang tidak valid masuk DLQ beserta alasannya. Semua pesan, kecuali duplikat, disimpan sebagai byte asli di Parquet yang dipartisi menurut waktu kejadian.
3. **Live scorer** membaca Parquet, menerapkan quality gate, dan menghitung fitur per jendela 5 menit.
4. **Layanan prediksi** memuat model berstatus `production` dan mengembalikan `fault_score` serta `is_fault`.
5. Untuk setiap jendela yang ditandai rusak, live scorer mengirim **alert** berisi moteid, lokasi, waktu, fitur yang menyimpang, dan `fault_score`. Format lengkapnya ada di [alert-payload.md](alert-payload.md).

Pipeline harian berjalan terpisah: `gate → features → drift → retrain`.

![DAG labsense_pipeline di Airflow](airflow-dag-graph.png)

*Gambar 1. DAG `labsense_pipeline` di Airflow.*

### 2.2 Ringkasan pilihan teknologi

| Komponen | Teknologi | ADR |
|:---|:---|:---|
| Data streamer | Python, skenario JSON | [011](adr/011-data-streamer.md) |
| Message broker | Apache Kafka (KRaft) | [001](adr/001-broker-kafka-kraft.md) |
| Kontrak data dan DLQ | Pydantic, topik Kafka, tabel PostgreSQL | [002](adr/002-contract-pydantic-and-dlq.md) |
| Penyimpanan | Parquet, PostgreSQL | [003](adr/003-storage-parquet-and-postgres.md) |
| Quality gate | 8 aturan pandas | [004](adr/004-quality-gate-pandas.md) |
| Fitur | pandas, Feast | [005](adr/005-feature-store-feast-and-pandas.md) |
| Versi data | Hash SHA-256 | [006](adr/006-data-versioning-sha256.md) |
| Orkestrasi | Apache Airflow | [007](adr/007-orchestration-airflow.md) |
| Model dan training | XGBoost, Optuna, MLflow | [008](adr/008-model-xgboost-optuna-mlflow.md) |
| Drift dan gate | Evidently (PSI, KS) | [009](adr/009-drift-evidently.md) |
| Serving, alert, monitoring | BentoML, Prometheus, Alertmanager, Grafana | [010](adr/010-serving-alerting-observability.md) |

### 2.3 Batasan arsitektur saat ini

- Airflow belum termasuk dalam `docker-compose.yml` dan dijalankan terpisah.
- Pipeline harian membaca split `stream`, bukan Parquet hasil ingestion.
- Feast sudah memiliki definisi fitur dan materialisasi, tetapi belum dipakai di jalur prediksi.
- Alert kegagalan pipeline tampil di Alertmanager, tetapi belum diteruskan ke tim.
- Model yang dipromosikan pipeline harian belum dimuat otomatis oleh layanan prediksi.

## 3. Pembagian Data

Data dibagi **secara kronologis**, bukan acak, menjadi lima bagian yang tidak beririsan. Rentangnya ditetapkan di `configs/data_split.yaml`.

| Bagian | Tanggal (2004) | Baris | Porsi | Kegunaan |
|:---|:---|---:|---:|:---|
| `train` | 28 Feb–11 Mar | 1.083.812 | 56,9% | Melatih model |
| `validation` | 12–14 Mar | 254.521 | 13,4% | Pencarian hyperparameter dan ambang |
| `holdout` | 15–17 Mar | 173.001 | 9,1% | Evaluasi akhir dan kasus uji C01 dan C03 |
| `canary` | 18–19 Mar | 136.209 | 7,1% | Membandingkan challenger dengan model production |
| `stream` | 20–23 Mar | 257.809 | 13,5% | Replay langsung, pipeline harian, dan kasus uji C05 |
| **Total** | | **1.905.352** | **100%** | |

Jumlah di atas hanya mencakup baris lengkap 8 kolom. Spesifikasi menulis tahun 2024, tetapi timestamp di file data adalah 2004.

**Alasan pembagian:**

- **Kronologis.** Pembacaan yang berdekatan sangat mirip. Pembagian acak akan menempatkan pembacaan yang hampir sama di training dan pengujian, sehingga hasilnya terlalu optimistis dan drift tersembunyi. Pembagian menurut waktu juga sesuai dengan pemakaian nyata: model dilatih pada masa lalu dan dipakai pada masa depan.
- **Validation terpisah dari canary dan holdout.** Pencarian hyperparameter tidak boleh menyesuaikan diri dengan data yang dipakai untuk menilai model.
- **Canary hanya dua hari.** Tugasnya hanya membandingkan challenger dan production. Labelnya berasal dari gangguan yang disuntikkan, bukan dari jumlah hari.
- **Stream di akhir.** Replay langsung tidak pernah memutar data yang dipakai untuk training awal.

**Pelacakan versi.** Setiap run training mencatat hash SHA-256 dari data yang dipakai.

**Batasan.** Secara default, training membaca 100.000 baris pertama dari setiap bagian, atau sekitar 9% dari `train`. Model karena itu hanya melihat awal periode training, yang dapat memperbesar pergeseran terhadap data `stream`. Gate promosi memakai `canary`, bukan `holdout`.

## 4. Model yang Digunakan

### 4.1 Metode dan label

Model yang dipakai adalah **XGBoost** sebagai pengklasifikasi biner, dengan hyperparameter yang dicari oleh **Optuna** (sampler TPE, 30 percobaan secara default dan 10 saat retrain).

Dataset tidak memiliki label kerusakan. Label dibuat dengan menyuntikkan gangguan sintetis ke data yang sudah lolos quality gate:

- **Offset**: suhu bergeser 2–9 °C ke atas atau ke bawah selama 20–180 menit.
- **Drift perlahan**: suhu naik 0,5–1,5 °C per jam sampai batas 4–8 °C, selama 3–6 jam.

Sebuah jendela berlabel rusak jika salah satu barisnya terkena gangguan.

### 4.2 Perbandingan metode

| Metode | Cara kerja | Kelebihan | Kekurangan |
|:---|:---|:---|:---|
| Rule-based | Menandai jendela jika `temp_diff_nb` lebih dari 3 simpangan dari median | Sederhana dan mudah dijelaskan | Hanya memakai satu fitur |
| Isolation Forest | Mencari jendela yang tidak lazim tanpa label | Tidak memerlukan label | Tidak lazim belum tentu rusak |
| **XGBoost + Optuna** | Belajar dari jendela berlabel | Menggabungkan beberapa fitur dan menerima nilai kosong | Bergantung pada kemiripan gangguan sintetis dengan kerusakan nyata |

Hasil pada **canary set** dengan data dan gangguan yang sama:

| Metode | F1 | Precision | Recall |
|:---|---:|---:|---:|
| Rule-based | TODO(tim) | TODO(tim) | TODO(tim) |
| Isolation Forest | TODO(tim) | TODO(tim) | TODO(tim) |
| XGBoost + Optuna | TODO(tim) | TODO(tim) | TODO(tim) |

XGBoost dipilih karena label dari gangguan sintetis tersedia dan karena metode ini dapat menggabungkan perbedaan terhadap tetangga dengan perilaku sensor itu sendiri. TODO(tim): sesuaikan paragraf ini dengan hasil di tabel.

### 4.3 Fitur

Fitur dihitung per sensor per jendela 5 menit. Model memakai enam fitur:

| Fitur | Arti | Alasan |
|:---|:---|:---|
| `temp_diff_nb` | Suhu rata-rata dikurangi median 5 sensor terdekat, dikoreksi dengan selisih normal sensor itu | Sensor rusak menyimpang dari tetangganya, sedangkan perubahan ruangan menggeser semuanya |
| `temp_diff_nb_trend` | `temp_diff_nb` dikurangi rata-rata 6 jendela sebelumnya | Menangkap penyimpangan yang baru muncul atau bertambah |
| `temperature_std` | Simpangan baku suhu di dalam jendela | Sensor macet bernilai 0, sedangkan sensor tidak stabil bernilai besar |
| `temp_delta_prev` | Perubahan suhu dari jendela sebelumnya | Menangkap lonjakan |
| `humidity_range` | Rentang kelembapan di dalam jendela | Rentang yang terlalu datar atau liar menandakan masalah |
| `n_readings` | Jumlah pembacaan | Menunjukkan pengiriman yang tidak lengkap |

Rata-rata suhu, kelembapan, cahaya, dan tegangan tetap dihitung untuk pemantauan drift, tetapi **tidak dipakai model**. Nilai absolut ini ikut berubah ketika seluruh ruangan berubah, sehingga dapat memicu alert palsu.

### 4.4 Metrik

Metrik utamanya adalah **F1**, karena jendela rusak jauh lebih sedikit daripada jendela normal sehingga akurasi akan menyesatkan. **Recall** dipantau terpisah karena sensor rusak yang terlewat tidak menghasilkan alert sama sekali.

Hasil yang tercatat pada **holdout**, sebagai rata-rata 5 seed gangguan:

| Versi model | F1 | Flag rate | Recall canary probe |
|---:|---:|---:|---:|
| 1 | 0,740 | 10,8% | 0,824 |
| 2 (production saat pengujian) | 0,742 | 7,3% | 0,674 |
| 4 | 0,190 | 15,3% | 0,282 |

Versi 1 dan 2 memiliki F1 yang hampir sama, tetapi versi 2 memakai ambang 0,92 sehingga lebih presisi dan lebih banyak melewatkan gangguan. Detailnya ada di [proxy-vs-f1.md](test_results/proxy-vs-f1.md).

Di production tidak ada label, sehingga F1 tidak dapat dihitung. Sebagai gantinya, **canary probe** mengirim jendela dengan gangguan yang diketahui ke layanan dan mengukur recall-nya. Ukuran ini dapat mengenali model yang jelas memburuk, tetapi tidak cukup teliti untuk memperkirakan F1.

### 4.5 Ambang `fault_score`

Ambang dipilih pada **validation set**, dalam setiap percobaan Optuna:

1. Hitung precision dan recall untuk semua kemungkinan ambang.
2. Ambil ambang dengan recall minimal 0,80.
3. Dari ambang tersebut, pilih yang memberi F1 tertinggi.
4. Batasi hasilnya ke rentang 0,05–0,90.

Jika tidak ada ambang yang mencapai recall 0,80, dipilih ambang dengan F1 tertinggi. Ambang disimpan bersama model di MLflow, sehingga layanan selalu memakai ambang yang sesuai dengan modelnya.

Batas recall dan batas atas 0,90 mencegah ambang yang terlalu ketat. Model production saat pengujian masih memakai ambang 0,92, yaitu di luar batas yang berlaku sekarang.

## 5. Pengujian

### 5.1 Teknik dan kriteria

**Baseline** menjalankan sistem tanpa gangguan selama 363 detik pada kecepatan 60×, lalu membandingkan metrik di Prometheus dengan target.

**Chaos dan robustness test** memberi satu gangguan per kasus. Setiap kasus dinilai dengan tiga kriteria:

- **Steady state**: apakah sistem sehat sebelum gangguan.
- **Hasil**: apakah sistem bereaksi seperti yang diharapkan.
- **Kondisi berhenti**: apakah terjadi dampak yang mengharuskan uji dihentikan, misalnya alert massal.

> **Catatan versi.** Hasil di bagian ini dicatat dengan model production versi 2 (ambang 0,92) dan 9 fitur drift. Setelah itu kode berubah: fitur `temp_diff_nb_trend` ditambahkan, pemilihan ambang diberi batas recall, dan injector mendukung semua jenis gangguan. Hasil di bawah belum mencerminkan perubahan tersebut.

### 5.2 Hasil baseline

| Metrik | Hasil | Target awal | Target setelah kalibrasi | Memenuhi target kalibrasi |
|:---|---:|:---|:---|:---|
| Ketersediaan layanan | 100% | 99% | 99% | Ya |
| Latensi di bawah 200 ms | 100% (p95 9,7 ms) | 99% | 99% | Ya |
| Pesan sesuai kontrak | 99,9% | 99% | 99% | Ya |
| Kesegaran data | 96,1% | 99% | 95% | Ya |
| Kelengkapan setelah gate | 88,2% | 99% | 85% | Ya |
| Validitas setelah gate | 85,9% | 99% | 85% | Ya |
| Flag rate | 0,4% | maks. 2% | 0,1–2% | Ya |
| Proporsi fitur drift | 0,556 | di bawah 0,3 | di bawah 0,3 | **Tidak** |
| Recall canary probe | 0,65 (0,55–0,79) | min. 0,80 | min. 0,80 | **Tidak** |

Tiga target diturunkan setelah melihat hasil ini: kesegaran, kelengkapan, dan validitas. Kelengkapan dan validitas dibatasi oleh dataset yang memang memiliki celah dan nilai di luar rentang. Target drift dan recall tidak diturunkan karena menunjukkan masalah yang harus diperbaiki. Alasan lengkapnya ada di [slo-targets.md](slo-targets.md).

![Dashboard SLI di Grafana](grafana-sli-three-layers.png)

*Gambar 2. Dashboard SLI tiga lapis di Grafana. Tangkapan layar ini berasal dari sesi lain, sehingga nilainya berbeda dari tabel.*

**Batasan baseline:** hanya 6 dari 54 sensor yang diputar, dan data yang dinilai model berasal dari holdout, bukan dari stream. Langkah pipeline dipanggil langsung tanpa scheduler Airflow.

### 5.3 Skenario yang dipilih

Enam kasus dipilih agar mencakup model, data, dan operasional:

| Kasus | Gangguan | Alasan dipilih |
|:---|:---|:---|
| C01 | Offset suhu satu sensor | Kerusakan paling dasar yang harus terdeteksi |
| C03 | Drift perlahan satu sensor | Kerusakan yang sulit dikenali karena perubahannya kecil |
| C05 | Suhu semua sensor naik | Menguji pembedaan ruangan berubah dan sensor rusak |
| C07 | Pesan rusak | Menguji kontrak data dan DLQ |
| C08 | Pesan duplikat | Menguji deduplikasi di penyimpanan dan fitur |
| C11 | Langkah pipeline gagal | Menguji notifikasi dan pengulangan yang aman |

### 5.4 Ringkasan hasil

| Kasus | Harapan | Hasil | Status |
|:---|:---|:---|:---|
| [C01](test_results/chaos-c01.md) | Offset +5 °C terdeteksi, tanpa alert di sensor lain | Terdeteksi di jendela pertama, tetapi hanya 3 dari 18 jendela. Tidak ada alert di sensor lain. Offset +1,5 °C tidak terdeteksi | Sebagian |
| [C03](test_results/chaos-c03.md) | Drift +0,5 °C/jam terdeteksi setelah sekitar 5 jam | Terdeteksi setelah 9,2 jam, di 2 dari 120 jendela | Sebagian |
| [C05](test_results/chaos-c05.md) | Drift terdeteksi, tanpa lonjakan alert, lalu retrain dan gate | PSI suhu naik dari 0,86 ke 3,87. Flag rate turun dari 21,6% ke 15,2%. Retrain dan gate tidak dijalankan | Sebagian |
| [C07](test_results/chaos-c07.md) | Semua pesan rusak masuk DLQ dengan alasan yang benar | 45 dari 45 masuk DLQ, dan consumer tetap berjalan | Terpenuhi untuk DLQ |
| [C08](test_results/chaos-c08.md) | Tidak ada data ganda | 900 baris tetap 900 setelah dikirim ulang, dan fitur identik | Terpenuhi |
| [C11](test_results/chaos-c11.md) | Notifikasi terkirim dan pengulangan tidak menggandakan data | Alert muncul di Alertmanager. Hasil ulang identik: 10.411 baris fitur | Sebagian |

### 5.5 Analisis

**Deteksi sensor rusak (C01, C03).** Model jarang memberi alert palsu pada sensor lain, tetapi melewatkan sebagian besar jendela gangguan. Ambang 0,92 kemungkinan ikut berperan karena mengutamakan presisi. Ini sejalan dengan recall canary probe yang rendah. Dari sisi teknisi, gangguan +5 °C tetap menghasilkan alert sejak jendela pertama, sedangkan kerusakan perlahan baru diketahui setelah lebih dari 9 jam.

**Perubahan ruangan (C05).** Kenaikan suhu bersama tidak menambah alert fault: hanya 2 dari 10.222 jendela yang ditandai karena kenaikan itu. Fitur relatif terhadap tetangga bekerja sesuai tujuan. Namun, proporsi fitur drift tetap 0,56 dengan atau tanpa gangguan, karena hari itu sudah berbeda dari data training. Drift memang terdeteksi, tetapi bukan semata-mata akibat gangguan. Flag rate 21,6% tanpa gangguan juga menunjukkan bahwa model tidak bertahan baik pada data yang lebih baru.

**Kualitas data (C07, C08).** Kontrak data memberi alasan per field, misalnya `moteid: less_than_equal`, dan satu pesan rusak tidak menghentikan consumer. Duplikat ditahan di dua tempat, yaitu saat menulis data mentah dan di quality gate. Satu hal belum tuntas pada C07: hanya 890 dari 1.000 pesan yang ditemukan di Parquet, dan selisihnya belum dijelaskan sepenuhnya.

**Kegagalan pipeline (C11).** Setiap langkah menimpa file untuk hari yang sama, sehingga pengulangan aman. Notifikasi sampai ke Alertmanager, tetapi belum diteruskan ke anggota tim.

![Alert kegagalan pipeline di Alertmanager](alertmanager-pipeline-failure.png)

*Gambar 3. Contoh alert `PipelineTaskFailed` di Alertmanager, dari uji pada task `drift`.*

### 5.6 Batasan pengujian

- **Injeksi langsung dan truth log.** Pada C05, C07, dan C08, gangguan dibuat oleh skrip uji, bukan oleh streamer yang sedang berjalan. C01 dan C03 menerapkan skenario pada data holdout tanpa melalui Kafka. Pencocokan alert dengan truth log pada stream langsung belum tercatat.
- **Pengiriman alert.** Webhook tidak dipanggil pada C01 dan C03.
- **Airflow.** C11 memanggil langkah pipeline secara langsung, sehingga callback dan retry dari Airflow belum terbukti.
- **Pengulangan.** Setiap kasus dijalankan pada satu hari dan sedikit sensor, sehingga variasi hasil belum diketahui.

### 5.7 Tindak lanjut

1. Mengulang baseline dan keenam kasus dengan model dan kode terbaru.
2. Menjalankan C01 dan C07 melalui streamer langsung, lalu mencocokkan alert dan DLQ dengan truth log.
3. Menjalankan C05 sampai retrain dan gate selesai.
4. Melatih model dengan data yang lebih banyak dan lebih baru untuk mengurangi alert palsu.
5. Meneruskan alert kegagalan pipeline ke tim.

Daftar lengkap masalah yang ditemukan ada di [defects.md](defects.md).
