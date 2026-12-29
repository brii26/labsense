# ADR 006: Versi data dengan hash SHA-256

- Status: Accepted
- Tanggal: 2026-12-29

## Context

Setiap run training harus mencatat versi data yang dipakai agar hasilnya bisa ditelusuri. File dataset terlalu besar untuk riwayat Git biasa.

## Decision

Versi data dicatat sebagai **12 karakter pertama hash SHA-256 dari isi data**.

- Setiap run training mencatat `data_version_train`, `data_version_validation`, dan `data_version_canary` di MLflow. Hash dihitung dari baris yang benar-benar dipakai.
- `src/data/split_dataset.py` membagi dataset menurut `configs/data_split.yaml` dan menulis `manifest.json` berisi jumlah baris serta hash setiap file.
- File dataset dan hasil pembagiannya dibagikan sebagai `dataset.zip` dan `splits.zip` di Google Drive (tautan di [data-split.md](../data-split.md)).

## Alternatives Considered

| Alternatif | Alasan tidak dipilih |
|:---|:---|
| DVC dengan remote di volume lokal | Rencana awal. Remote lokal tidak dapat diakses anggota lain, dan dataset sumbernya tidak berubah selama proyek. |
| Git LFS | Memerlukan kuota penyimpanan di server Git dan pemasangan LFS di setiap mesin. |
| Nama file bertanggal atau bernomor | Tidak membuktikan bahwa isi datanya sama. |

## Rationale

Dataset sumbernya tetap dan pembagiannya deterministik dari file konfigurasi, jadi yang dibutuhkan adalah bukti bahwa isi datanya sama. Hash memberikannya tanpa alat atau layanan tambahan.

## Consequences

- Positif: dua run dengan hash yang sama dipastikan memakai data yang sama.
- Negatif: hash hanya **mengidentifikasi** data dan tidak dapat **memulihkannya**. Tidak ada perintah setara `dvc checkout`, dan versi lama harus dibangun ulang dari dataset sumber.
- Negatif: unduhan dari Drive dilakukan manual dan belum diverifikasi otomatis terhadap hash.
- Hash MLflow dihitung dari baris yang dibaca, sedangkan hash di manifest dari seluruh file. Keduanya tidak dapat dibandingkan langsung.
- Volume `dvc_remote` masih dideklarasikan di `docker-compose.yml` tetapi tidak dipakai layanan mana pun.

## Referensi

`src/data/split_dataset.py`, `src/training/train.py`, `src/training/track.py`, `configs/data_split.yaml`
