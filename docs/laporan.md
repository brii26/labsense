# Laporan Tugas Besar 2 X-Ops: LabSense

**IF4054, kelompok 13523097, 13523126, 13523142**

| NIM | Nama |
|:---|:---|
| 13523097 | Shanice Feodora Tjahjono |
| 13523126 | Brian Ricardo Tamin |
| 13523142 | Nathanael Rachmat |

Video demo: https://youtu.be/LJf1px8EESc

## 1. Executive Summary

LabSense memantau 54 sensor lingkungan di sebuah lab riset dan mendeteksi sensor yang kemungkinan rusak setiap 5 menit data. Tantangan utamanya adalah membedakan **sensor yang rusak**, yang menyimpang dari tetangganya, dari **ruangan yang berubah**, ketika semua sensor bergeser bersama.

Sistem memutar ulang data Intel Berkeley Research Lab sebagai stream 60x lebih cepat. Pesan divalidasi kontrak Pydantic, disaring quality gate 8 aturan, diubah menjadi fitur jendela 5 menit (termasuk `temp_diff_nb` dan `temp_diff_nb_trend`), lalu dinilai model XGBoost melalui layanan BentoML. Sensor yang dicurigai rusak menghasilkan alert ke webhook receiver dan PostgreSQL. Pipeline harian Apache Airflow (`LocalExecutor`) memeriksa drift dengan Evidently (PSI dan KS), mematerialisasi fitur ke Feast, melatih ulang model bila drift melebihi ambang, dan mempromosikannya hanya jika lolos gate keselamatan F1 dan recall.

**Hasil utama setelah integrasi penuh Docker Compose dan pengujian ulang (30 Desember 2026):**

- **Platform:** 10 service dasar berjalan dengan satu perintah `docker compose up -d --build --wait`, dan seluruh 121 test `pytest` lulus.
- **Deteksi:** offset +5,0 C terdeteksi di **17 dari 18 jendela** (sebelumnya 3), dan drift +0,5 C/jam di **72 dari 120 jendela** (sebelumnya 2). XGBoost + Optuna mengungguli Rule-based dan Isolation Forest di canary dan holdout.
- **Ketahanan data:** semua 45 pesan rusak masuk DLQ dengan alasan yang benar, 855 dari 855 pesan valid tersimpan (C07), dan pengiriman ulang 900 baris tidak menggandakan data (C08).
- **Injeksi langsung:** hasil dua kasus dicocokkan dengan truth log, yaitu 34 dari 34 pesan rusak di DLQ (C07) dan 17 dari 18 jendela alert (C01).
- **Operasional:** kenaikan suhu seluruh ruangan +4,0 C tidak menaikkan flag rate (C05). DAG Airflow berjalan 4/4 `success`, dan alert kegagalan pipeline sampai ke `alert-receiver` (C11).

**Catatan keterbatasan yang tersisa:**

- **Alert palsu masih tinggi.** Uji C01 juga menghasilkan 52 alert pada 11 sensor lain. Pada hari stream `2004-03-21`, 17,4% jendela ditandai rusak tanpa gangguan yang disuntikkan.
- **Recall belum mencapai target.** Rata-rata recall canary probe adalah 0,751 dari target 0,80. Training default hanya membaca 100.000 baris pertama per split. Eksperimen dengan seluruh baris mencapai recall canary 0,881.
- **Feast belum dipakai di jalur prediksi.** Live scorer menghitung fitur langsung dengan kode pandas bersama.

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

    subgraph Batch["Pipeline harian Airflow (Docker Compose)"]
        R -.->|raw Parquet atau split stream| G[Quality gate + Postgres quarantine]
        G --> F[Fitur 5 menit + Feast materialize]
        F --> DR[Cek drift Evidently]
        DR -->|drift > 30%| T[Retrain Optuna] --> Q{Lolos F1 & recall gate?}
    end

    Q -->|ya: production + /reload-model| M[(MLflow HTTP + PostgreSQL)]
    Q -->|tidak: tetap candidate| M
    M --> B

    B -->|metrik| PR[Prometheus]
    C -->|metrik| PR
    G -->|Pushgateway| PR
    DR -->|Pushgateway| PR
    PR --> GR[Grafana]
    PR --> AM[Alertmanager]
    AM -->|sensor_fault & pipeline_failure| W
    Batch -->|task gagal| AM
```

Alur data dari streamer sampai alert:

1. **Data streamer** mengirim pembacaan ke Kafka dengan key `moteid`, sehingga urutan per sensor terjaga. Waktu kejadian (`timestamp`) dan waktu kirim (`send_time`) dipisahkan. Skenario gangguan dimuat ulang panas tanpa restart dan dicatat di truth log.
2. **Consumer** memeriksa kontrak data Pydantic. Pesan tidak valid masuk Kafka `dlq` dan tabel PostgreSQL `dlq` beserta alasan per field. Semua pesan (kecuali duplikat `(moteid, timestamp)`) disimpan sebagai byte asli di Parquet berpartisi `date=/hour=`.
3. **Live scorer** membaca raw Parquet, menerapkan quality gate, menghitung fitur 5 menit, memanggil BentoML `/predict`, dan mengirim **alert** lengkap (`moteid`, lokasi, waktu, fitur menyimpang, `fault_score`) ke `alert-receiver` (`/alerts` -> PostgreSQL `alerts`). Format payload ada di [alert-payload.md](alert-payload.md).
4. **Pipeline harian Airflow** (`labsense_pipeline`: `gate -> features -> drift -> retrain`) berjalan di Docker Compose (`LocalExecutor`, DB `airflow` di PostgreSQL, `retries: 2`). Task `gate` menyimpan baris karantina secara idempoten ke PostgreSQL `quarantine`, task `features` mematerialisasi fitur ke Feast (`data/feast/online.db`), task `drift` mendorong metrik ke Pushgateway, dan task `retrain` melatih challenger ke MLflow server (`http://mlflow:5000`) lalu memanggil `/reload-model` jika promosi lolos.

![DAG labsense_pipeline di Airflow](airflow-dag-graph.png)

*Gambar 1. DAG `labsense_pipeline` di Airflow.*

### 2.2 Ringkasan pilihan teknologi

| Komponen | Teknologi | ADR |
|:---|:---|:---|
| Data streamer | Python, skenario JSON hot-reload, truth log | [011](adr/011-data-streamer.md) |
| Message broker | Apache Kafka (KRaft) + `confluent-kafka` | [001](adr/001-broker-kafka-kraft.md) |
| Kontrak data dan DLQ | Pydantic, topik Kafka `dlq`, tabel PostgreSQL `dlq` | [002](adr/002-contract-pydantic-and-dlq.md) |
| Penyimpanan | Parquet (`date=/hour=`), PostgreSQL 16 | [003](adr/003-storage-parquet-and-postgres.md) |
| Quality gate | 8 aturan pandas + tabel PostgreSQL `quarantine` | [004](adr/004-quality-gate-pandas.md) |
| Fitur | pandas (`src/features/windows.py`), Feast (offline Parquet + online SQLite) | [005](adr/005-feature-store-feast-and-pandas.md) |
| Versi data | Split kronologis YAML + hash SHA-256 | [006](adr/006-data-versioning-sha256.md) |
| Orkestrasi | Apache Airflow 3 (`LocalExecutor` di Docker Compose) | [007](adr/007-orchestration-airflow.md) |
| Model dan training | XGBoost, Optuna, MLflow 3 (HTTP + PostgreSQL + artifact proxy) | [008](adr/008-model-xgboost-optuna-mlflow.md) |
| Drift dan gate | Evidently 0.7.23 (PSI, KS), cooldown 4 jam, F1 + recall gate | [009](adr/009-drift-evidently.md) |
| Serving, alert, monitoring | BentoML, `live_scorer`, `http.server` receiver, Prometheus, Alertmanager, Pushgateway, Grafana 12.3 | [010](adr/010-serving-alerting-observability.md) |

### 2.3 Batasan arsitektur saat ini

- Feast dimaterialisasi otomatis oleh DAG Airflow harian (`data/feast/online.db`), tetapi jalur live scoring (`live_scorer.py`) masih mengirim fitur hasil hitung pandas langsung ke `/predict` agar latensi tetap rendah; konsistensi training dan serving dijamin oleh kode bersama `src/features/windows.py`.
- Alertmanager mengirim webhook `sensor_fault` dan `pipeline_failure` ke `alert-receiver` (`/alertmanager`), yang mencatatnya di log dan memori receiver (belum diteruskan ke kanal eksternal seperti Discord/Slack karena tidak memerlukan kredensial eksternal).
- Pada backfill tanggal historis tanpa partisi raw Parquet di volume `raw_data`, DAG otomatis memakai fallback `data/splits/stream.txt`.

## 3. Pembagian Data

Data dibagi **secara kronologis**, bukan acak, menjadi lima bagian yang tidak beririsan. Rentangnya ditetapkan di `configs/data_split.yaml`.

| Bagian | Tanggal (2004) | Baris | Porsi | Kegunaan |
|:---|:---|---:|---:|:---|
| `train` | 28 Feb - 11 Mar | 1.083.812 | 56,9% | Melatih model |
| `validation` | 12 - 14 Mar | 254.521 | 13,4% | Pencarian hyperparameter dan ambang |
| `holdout` | 15 - 17 Mar | 173.001 | 9,1% | Evaluasi akhir dan kasus uji C01 dan C03 |
| `canary` | 18 - 19 Mar | 136.209 | 7,1% | Membandingkan challenger dengan model production |
| `stream` | 20 - 23 Mar | 257.809 | 13,5% | Replay langsung, pipeline harian, dan kasus uji C05 |
| **Total** | | **1.905.352** | **100%** | |

Jumlah di atas mencakup seluruh baris lengkap 8 kolom. Spesifikasi menulis tahun 2024, tetapi timestamp asli pada dataset Intel Lab adalah tahun 2004.

**Alasan pembagian:**

- **Kronologis.** Pembacaan sensor yang berdekatan berkorelasi tinggi; pembagian acak menyebabkan data leakage dan menyembunyikan drift. Pembagian kronologis mencerminkan produksi nyata (latih pada masa lalu, prediksi pada masa depan).
- **Validation terpisah dari canary dan holdout.** Tuning Optuna tidak menyentuh `canary` maupun `holdout` sehingga evaluasi gate dan pengujian tetap bersih.
- **Canary dua hari khusus untuk promotion gate.** Cukup untuk membandingkan challenger terhadap model production dengan gangguan sintetis ber-seed tetap.
- **Stream di segmen paling akhir.** Replay live tidak pernah mengulang data training awal.

**Pelacakan versi.** `src/data/split_dataset.py` menulis hash SHA-256 setiap file ke `manifest.json`, dan setiap run training mencatat `data_version_train`, `data_version_validation`, dan `data_version_canary` di MLflow.

## 4. Model yang Digunakan

### 4.1 Metode dan label

Model utama adalah **XGBoost** (klasifikasi biner) dengan hyperparameter dan ambang keputusan yang dioptimasi oleh **Optuna** (TPE sampler ber-seed tetap, 30 percobaan saat training awal dan 10 percobaan saat retrain).

Karena dataset asli tidak memiliki label kerusakan, label dibuat deterministik dengan menyuntikkan gangguan sintetis ke baris yang lolos quality gate (`src/training/labels.py`):

- **Offset:** suhu bergeser 2 sampai 9 C (positif/negatif) selama 20 sampai 180 menit.
- **Drift perlahan:** suhu naik 0,5 sampai 1,5 C/jam hingga batas 4 sampai 8 C selama 3 sampai 6 jam.

Sebuah jendela 5 menit berlabel rusak (`label = 1`) jika minimal satu barisnya terkena gangguan. Anchor waktu gangguan selalu dipilih dari timestamp riil dalam data agar tetap akurat saat retrain menggabungkan dua periode terpisah (`train + recent`).

### 4.2 Perbandingan metode

| Metode | Cara kerja | Kelebihan | Kekurangan |
|:---|:---|:---|:---|
| Rule-based | Menandai jendela jika `temp_diff_nb` melampaui 3 simpangan robust dari median | Sederhana dan mudah dijelaskan | Hanya memakai satu fitur, sensitif terhadap variasi normal |
| Isolation Forest | Deteksi anomali unsupervised pada 6 fitur model | Tidak memerlukan label | Pola tak lazim belum tentu sensor rusak |
| **XGBoost + Optuna** | Klasifikasi supervised pada 6 fitur relatif dengan kalibrasi ambang | Menggabungkan sinyal spasial dan temporal serta menerima nilai kosong | Bergantung pada representasi gangguan sintetis |

Hasil perbandingan langsung (`src/training/baselines.py: compare_models`) pada split dan gangguan sintetis identik (100k baris/split, 40 gangguan sintetis):

| Metode | Canary F1 | Canary Precision | Canary Recall | Holdout F1 | Holdout Precision | Holdout Recall |
|:---|---:|---:|---:|---:|---:|---:|
| Rule-based | 0,4227 | 0,3006 | 0,7117 | 0,4339 | 0,3132 | 0,7057 |
| Isolation Forest | 0,2395 | 0,1633 | 0,4491 | 0,1655 | 0,1059 | 0,3787 |
| **XGBoost + Optuna** | **0,4799** | **0,3500** | **0,7631** | **0,5436** | **0,4149** | **0,7883** |

Pada eksperimen tambahan memakai **seluruh baris split** (170.400 jendela train, 39.199 validation, 80 gangguan), **XGBoost + Optuna** mencapai canary **F1 `0,5568`**, precision `0,4071`, dan **recall `0,8806`** (melampaui target SLO recall `>= 0,80`).

XGBoost + Optuna dipilih sebagai model production karena mengungguli Rule-based (+0,057 F1 di canary dan +0,110 F1 di holdout) serta jauh melampaui Isolation Forest (+0,240 F1 di canary dan +0,378 F1 di holdout) baik dari sisi presisi maupun recall.

### 4.3 Fitur

Fitur dihitung per sensor per jendela 5 menit (`src/features/windows.py`). Model memakai 6 fitur relatif:

| Fitur | Arti | Alasan |
|:---|:---|:---|
| `temp_diff_nb` | Suhu rata-rata dikurangi median 5 sensor terdekat, dikoreksi baseline normal sensor dari data train | Sensor rusak menyimpang dari tetangganya; median tahan terhadap 1 tetangga rusak dan baseline menekan false positive mikroklimat (misal sensor 25) |
| `temp_diff_nb_trend` | `temp_diff_nb` dikurangi rata-rata 6 jendela sebelumnya | Menangkap pergeseran perlahan (slow drift C03) |
| `temperature_std` | Simpangan baku suhu dalam jendela | Sensor macet mendekati 0, sensor bising bernilai tinggi |
| `temp_delta_prev` | Selisih suhu rata-rata dari jendela sebelumnya | Menangkap lonjakan mendadak |
| `humidity_range` | Rentang kelembapan dalam jendela | Rentang terlalu datar atau liar menandakan anomali |
| `n_readings` | Jumlah pembacaan dalam jendela | Menangkap pengiriman tidak lengkap |

Empat fitur absolut (`temperature_mean`, `humidity_mean`, `light_mean`, `voltage_mean`) tetap disimpan untuk pemantauan drift Evidently dan Feast, tetapi tidak dimasukkan ke model agar perubahan suhu seluruh ruangan (C05) tidak memicu lonjakan alert fault.

### 4.4 Metrik dan proxy di production

**Gate promosi dan model awal.** Challenger hasil retrain harus mencapai canary F1 minimal 0,50 dan recall minimal 0,80, serta mengungguli F1 production minimal 0,02. Model dengan konfigurasi default di tabel 4.2 (F1 0,480 dan recall 0,763) **belum memenuhi kedua batas tersebut**. Model production pertama tidak melewati gate ini, karena langkah setup di README (`registry --demo`) menetapkannya secara langsung agar layanan memiliki model awal. Gate baru berlaku untuk model hasil retrain. Melatih model awal dengan seluruh baris split, yang mencapai F1 0,557 dan recall 0,881, akan memenuhi kedua batas.

Metrik utama adalah **F1** karena kelas rusak sangat tidak seimbang, didampingi **Recall** sebagai guard terpisah (target `>= 0,80`) agar sensor rusak tidak terlewat. Karena di production tidak ada ground truth, **canary probe** (`src/serving/canary.py`) secara berkala mengirim jendela bergangguan sintetis ke BentoML (`probe=True`, menggunakan `sensor_baselines` dari `/info`) dan mengekspor `labsense_canary_probe_recall` ke Pushgateway.

### 4.5 Ambang `fault_score`

Ambang keputusan dipilih pada **validation set** dalam setiap percobaan Optuna (`src/training/tune.py: choose_threshold`):

1. Hitung kurva precision dan recall untuk seluruh kandidat ambang.
2. Saring kandidat ambang yang memenuhi `recall >= 0,80`.
3. Pilih ambang dengan F1 tertinggi pada kandidat tersebut (fallback ke F1 tertinggi global bila tidak ada yang mencapai 0,80).
4. Batasi hasil ke rentang `0,05` sampai `0,90` agar ambang tidak kolaps ke nilai ekstrem (seperti 0,92 pada versi awal).

Ambang disimpan sebagai parameter MLflow bersama `sensor_baselines.json`, sehingga layanan serving selalu memakai ambang dan baseline yang cocok dengan versi modelnya.

## 5. Pengujian

### 5.1 Teknik dan kriteria

- **Unit & Integration Suite (`pytest`):** 121 test mencakup kontrak Pydantic, DLQ Kafka+PostgreSQL, deduplikasi raw Parquet, late/out-of-order windows (C09), traffic spike 10x dan 50x (C10), quality gate 8 aturan, point-in-time safety, Feast materialization, DAG Airflow, Compose stack, dan Alertmanager webhook. Hasil: **121 passed, 0 skipped, 0 failed**.
- **Baseline:** Menjalankan stack penuh Docker Compose (`prometheus`, `pushgateway`, `grafana`, `consumer`, `serving`, `airflow`, `mlflow`, `alertmanager`, `alert-receiver`) dan membaca seluruh SLI 3 lapis dari Prometheus (`src/serving/baseline_report.py`).
- **Chaos & Robustness Test:** Enam skenario (C01, C03, C05, C07, C08, C11), termasuk **2 kasus live injection melalui `LiveInjector` + Kafka dengan pencocokan truth log** (C01 dan C07).

### 5.2 Hasil baseline

| Metrik | Baseline awal (28 Des) | Verifikasi live terbaru (30 Des) | Target kalibrasi | Status |
|:---|---:|---:|:---|:---|
| Ketersediaan layanan `/predict` | 100% | **100%** | 99% | Terpenuhi |
| Latensi di bawah 200 ms | 100% (p95 9,7 ms) | **100% (p95 24,3 ms)** | 99% | Terpenuhi |
| Pesan sesuai kontrak | 99,9% | 98,9% (termasuk pesan rusak dari uji C07) | 99% | Terpenuhi pada data bersih (28 Des); 30 Des di bawah target karena injeksi |
| Kesegaran data (file raw berusia < 300 s) | 96,1% | 73,3% (termasuk masa sebelum stream dimulai) | 95% | **Belum pada 30 Des** |
| Usia file raw maksimum saat run | 2.313 s (file lama) | 133,1 s | < 300 s | Terpenuhi pada 30 Des |
| Kelengkapan setelah gate | 88,2% | **88,2%** | 85% | Terpenuhi |
| Validitas setelah gate | 85,9% | **85,9%** | 85% | Terpenuhi |
| Flag rate | 0,4% | 7,55% (termasuk uji gangguan C01 dan C03) | 0,1 - 2% | Terpenuhi pada data tanpa gangguan (28 Des); 30 Des di atas target |
| Recall canary probe | 0,653 (0,55 - 0,79) | 0,751 rata-rata 5 probe (0,636 - 0,828); 0,7997 pada jendela Prometheus | min. 0,80 | **Belum**, tetapi meningkat |
| Proporsi fitur drift (`2004-03-21`) | 0,556 | 0,500 (5 dari 10 fitur) | < 0,30 | **Belum**: data hari itu bergeser secara alami |

Pengukuran 30 Desember dilakukan bersamaan dengan uji chaos, sehingga bukan baseline yang bersih. Nilai pesan sesuai kontrak dan flag rate pada hari itu ikut dipengaruhi gangguan yang disuntikkan.

![Dashboard SLI di Grafana](grafana-sli-three-layers.png)

*Gambar 2. Dashboard SLI tiga lapis di Grafana. Tangkapan layar berasal dari sesi terpisah, sehingga nilainya berbeda dari tabel.*

### 5.3 Skenario chaos yang dipilih

| Kasus | Gangguan | Alasan dipilih |
|:---|:---|:---|
| C01 | Offset suhu satu sensor (+5,0 C & +1,5 C) | Kerusakan dasar + live injection & truth-log matching |
| C03 | Drift perlahan satu sensor (+0,5 C/jam) | Menguji deteksi kerusakan bertahap sebelum batas gate |
| C05 | Suhu semua sensor naik (+4,0 C) | Membedakan ruangan berubah dari sensor rusak + loop drift -> retrain -> gate |
| C07 | Pesan rusak (5% / 4 tipe) | Menguji kontrak data, DLQ, rekonsiliasi raw Parquet + live injection & truth log |
| C08 | Pesan duplikat (900 baris) | Menguji deduplikasi di penyimpanan raw dan fitur |
| C11 | Langkah pipeline gagal | Menguji notifikasi Alertmanager -> webhook, retry idempoten, dan Airflow scheduler |

### 5.4 Ringkasan hasil pengujian ulang (30 Desember 2026)

| Kasus | Harapan | Hasil terbaru (setelah fix) | Status |
|:---|:---|:---|:---|
| [C01](test_results/chaos-c01.md) | Offset +5 C terdeteksi, alert terkirim, cocok truth log | **17/18 jendela** sensor 48 terdeteksi (sebelumnya 3/18), 69/69 alert masuk PostgreSQL `alerts`; **live streamer -> Kafka -> `LiveScorer` -> BentoML** juga cocok **17/18** terhadap truth log (161 baris); +1,5 C terdeteksi 1/18. Dari 69 alert, **52 berasal dari 11 sensor lain** | **Terpenuhi untuk deteksi**, alert palsu masih tinggi |
| [C03](test_results/chaos-c03.md) | Drift +0,5 C/jam terdeteksi sekitar jam ke-5 | **72/120 jendela** terdeteksi (sebelumnya 2/120), pertama di **2,7 jam (+1,33 C)** dan konsisten tiap 5 menit mulai **+2,08 C** sampai **+4,96 C**. Ada **114 alert pada 27 sensor lain** (2,2% dari jendela sensor lain) | **Terpenuhi untuk deteksi**, dengan alert palsu |
| [C05](test_results/chaos-c05.md) | Drift terdeteksi tanpa lonjakan alert, memicu retrain & gate | `temperature_mean` PSI naik **0,86 -> 3,87**; flag rate turun **17,4% -> 15,5%** (hanya 6/10.222 jendela flip). Retrain dijalankan terpisah lewat `run_retrain` pada data asli hari yang sama; challenger v5 (recall `0,7955`, F1 `0,2126`) **ditolak promotion gate** sehingga v2 tetap production & v1 tetap archived | **Terpenuhi**, retrain diuji terpisah dari kenaikan +4,0 C |
| [C07](test_results/chaos-c07.md) | Pesan rusak masuk DLQ + >=95% valid di raw Parquet + live truth log | **45/45** masuk DLQ dengan alasan field-level tepat; **855/855 (100%)** baris valid terekonsiliasi di raw Parquet (`unexplained=0`); **live streamer `corrupt` -> Kafka -> Postgres DLQ cocok 34/34** dengan truth log | **Terpenuhi** |
| [C08](test_results/chaos-c08.md) | Tidak ada data ganda di raw maupun fitur | 0 -> 900 -> **tetap 900** baris di raw Parquet live consumer; fitur dengan dan tanpa duplikat **identik** | **Terpenuhi** |
| [C11](test_results/chaos-c11.md) | Notifikasi terkirim ke receiver, retry idempoten, DAG jalan di Airflow | Retry menghasilkan file identik (`58.425` gate / `10.411` fitur); Alertmanager mengirim webhook **`PipelineTaskFailed` ke `alert-receiver`**; eksekusi langsung via **Airflow 3.4.1 `LocalExecutor`** lulus **4/4 task** (`gate` menyimpan **9.585 baris karantina** di PostgreSQL, `features` mematerialisasi Feast `online.db`). Kegagalan dan retry dijalankan oleh skrip uji, bukan oleh scheduler | **Terpenuhi**, kegagalan di dalam Airflow belum diuji |

### 5.5 Analisis

**Deteksi sensor rusak (C01, C03).** Penambahan fitur `temp_diff_nb_trend`, median tetangga, pelatihan dengan gangguan drift sintetis, dan kalibrasi ambang berbobot recall (ambang turun dari `0,92` ke `0,8256`) meningkatkan deteksi C01 dari 3/18 menjadi **17/18 jendela** dan C03 dari 2/120 menjadi **72/120 jendela**. Pada C03, deteksi menjadi konsisten mulai +2,08 C, sekitar batas variasi alami p99 (2,19 C).

Konsekuensinya, ambang yang lebih rendah menambah alert palsu. Pada C01, 52 dari 69 alert berasal dari 11 sensor yang tidak diberi gangguan, termasuk sensor 25 di 12 dari 18 jendela. Pada C03 ada 114 alert di 27 sensor lain, naik dari 1 alert sebelum perbaikan. Bagi teknisi, ini berarti sebagian besar alert pada C01 bukan sensor yang benar-benar rusak. Langkah berikutnya untuk menekannya adalah melatih model dengan seluruh split `train.txt`.

**Perubahan ruangan dan loop retrain (C05).** Kenaikan suhu ruangan +4,0 C tidak menaikkan flag rate (`0,1744 -> 0,1546`), sesuai tujuan fitur relatif terhadap tetangga. Evidently mendeteksi lonjakan PSI suhu (`0,86 -> 3,87`), tetapi proporsi fitur drift tetap 0,50 dengan atau tanpa kenaikan tersebut, karena data hari itu sudah bergeser dari data training. Retrain diuji terpisah lewat `run_retrain` pada data asli hari itu dan dipicu oleh pergeseran alami tersebut, bukan oleh kenaikan +4,0 C. Gate bekerja sesuai desain: challenger v5 yang belum memenuhi ambang keselamatan F1 `0,50` / recall `0,80` ditahan di status `candidate` sehingga tidak merusak model `production` (v2), dan v1 tetap tersimpan di `archived` untuk rollback.

**Kualitas data dan injeksi langsung (C07, C08).** Validasi kontrak Pydantic menyaring 100% pesan rusak (45/45 deterministik dan 34/34 live streamer truth log) beserta alasan per field, dengan rekonsiliasi 100% (855/855) baris valid di raw Parquet. Deduplikasi berlapis (`RawWriter` dan Rule 7 quality gate) memastikan replay 900 pesan tidak menggandakan baris maupun mengubah fitur.

**Orkestrasi dan kegagalan operasional (C11).** Seluruh pipeline harian kini berjalan terintegrasi di Docker Compose (`labsense-airflow`, `LocalExecutor` + PostgreSQL, `retries: 2`), terverifikasi 4/4 `success`. Notifikasi kegagalan `PipelineTaskFailed` terbukti sampai ke `alert-receiver` melalui Alertmanager. Pada uji ini, kegagalan dan pengulangan dijalankan oleh skrip `run_c11`, yang memanggil fungsi callback yang sama dengan DAG. Pemanggilan callback dan retry oleh scheduler Airflow saat task gagal belum diuji.

![Alert kegagalan pipeline di Alertmanager](alertmanager-pipeline-failure.png)

*Gambar 3. Contoh alert `PipelineTaskFailed` di Alertmanager.*

### 5.6 Keterbatasan tersisa dan tindak lanjut

- **Skala data training default:** Mengubah default training dari 100.000 baris menjadi full split `train.txt` untuk menurunkan false positive pada sensor ber-mikroklimat unik (seperti sensor 25) dan mempertahankan recall canary di atas 0,88.
- **Baseline bersih:** Mengulang pengukuran SLI tanpa uji chaos yang berjalan bersamaan.
- **Kegagalan di dalam Airflow:** Menggagalkan satu task pada run Airflow (`LABSENSE_FAIL_TASK`) untuk membuktikan callback dan retry oleh scheduler.
- **Konsumsi Feast online store di live serving:** Menghubungkan `live_scorer` atau endpoint `/predict` langsung ke Feast online store (atau PostgreSQL online store `feast_online`) jika nanti skala fitur bertambah.
- **Notifikasi eksternal:** Menambahkan webhook Discord/Slack di samping `alert-receiver` pada konfigurasi Alertmanager bila dibutuhkan di luar lingkungan demo lokal.

Daftar lengkap riwayat temuan dan status perbaikan tercatat di [defects.md](defects.md).
