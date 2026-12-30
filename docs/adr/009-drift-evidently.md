# ADR 009: Drift, retrain, dan gate dengan Evidently


## Latar Belakang

Distribusi fitur periode berjalan harus dibandingkan dengan data training memakai uji statistik yang dijustifikasi. Jika drift melewati ambang, model dilatih ulang dan hanya dipromosikan jika lolos gate. Model lama harus tetap tersimpan.

## Keputusan

Memakai **Evidently 0.7.23** untuk menghitung **PSI** dan **uji Kolmogorov-Smirnov (KS)** per fitur.

| Tahap | Aturan |
|:---|:---|
| Fitur dianggap drift | PSI > 0,2 |
| Data dianggap drift | Lebih dari 30% fitur drift |
| Retrain dijalankan | Data drift dan retrain terakhir minimal 4 jam data sebelumnya |
| Challenger dipromosikan | F1 canary ≥ 0,50, recall canary ≥ 0,80, dan F1 minimal 0,02 di atas production |

**PSI menentukan keputusan.** P-value KS (α = 0,05) hanya dilaporkan sebagai pendamping. Retrain memakai data training ditambah data hari berjalan yang lolos quality gate.

## Alternatif yang Dipertimbangkan

| Alternatif | Alasan tidak dipilih |
|:---|:---|
| Uji statistik buatan sendiri | PSI dan KS harus ditulis dan diuji sendiri, padahal Evidently sudah menyediakannya. |
| Alibi Detect | Unggul untuk drift multivariat dan data gambar atau teks, yang tidak diperlukan untuk 10 fitur numerik. |
| KS sebagai penentu | Dengan ribuan jendela, p-value mendekati 0 untuk hampir semua fitur sehingga selalu terbaca drift. |
| Retrain terjadwal tanpa cek drift | Melatih ulang walaupun data tidak berubah. |

## Alasan

PSI mengukur besar perubahan dan tidak terlalu bergantung pada jumlah data, sehingga lebih cocok sebagai pemicu. Syarat proporsi fitur mencegah satu fitur memicu retrain. Cooldown dan selisih F1 minimum mencegah retrain beruntun dan pergantian model tanpa peningkatan yang jelas.

## Konsekuensi

- Positif: model lama tetap ada di registry dan dapat dikembalikan.
- Negatif: versi Evidently harus dikunci karena API-nya berubah antarrilis.
- Negatif: gate memakai canary set yang tetap. Challenger yang lebih cocok untuk kondisi baru dapat ditolak. Pada uji C05, challenger tidak pernah mencapai selisih +0,02 (lihat [defects.md](../defects.md)).
- Positif: setelah promosi, DAG memanggil `/reload-model` pada layanan prediksi melalui `LABSENSE_SERVING_URL`. Jika layanan tidak aktif, pemanggilan dilewati dengan peringatan di log dan model harus dimuat ulang secara manual.
- Keterbatasan: gate hanya berlaku untuk model hasil retrain. Model production pertama ditetapkan langsung oleh langkah setup `registry --demo`.

## Referensi

`src/drift/detector.py`, `src/drift/gate.py`, `src/drift/run_retrain.py`, `src/pipeline/steps.py`
