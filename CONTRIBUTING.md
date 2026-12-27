# Contributing to LabSense

Panduan singkat alur kerja tim (13523097, 13523126, 13523142) supaya pengerjaan paralel tetap rapi dan minim merge conflict.

## Branching Strategy

Kita memakai **GitHub Flow / Trunk-Based ringan**: **1 Issue = 1 Branch = 1 Merge Request**.

- Branch `main` harus selalu hijau dan bisa dijalankan. Jangan push langsung ke `main`.
- Buat branch baru dari `main` terbaru dengan format `<type>/<issue-id>-<short-slug>`:
  - `setup/1-project-skeleton`
  - `feat/3-data-streamer`
  - `feat/6-feast-features`
  - `fix/4-dedup-key`
  - `ci/16-gitlab-ci-trivy`
  - `docs/13-adr`

```bash
git checkout main
git pull origin main
git checkout -b feat/3-data-streamer
```

## Commit Style

Gunakan **Conventional Commits** yang singkat dan jelas:

- `feat:` fitur atau komponen baru
- `fix:` perbaikan bug
- `setup:` konfigurasi repo, Docker Compose, tooling
- `ci:` perubahan GitLab CI / Trivy
- `test:` penambahan atau perbaikan test (unit, baseline, chaos)
- `docs:` README, ADR, laporan
- `refactor:` perbaikan struktur kode tanpa mengubah perilaku

## Merge Request (MR) Workflow

1. Pastikan lokal bersih sebelum push:
   ```bash
   uv run ruff check .
   uv run pytest
   ```
2. Sinkronkan dengan `main` terbaru sebelum buka MR (`git fetch origin && git rebase origin/main`).
3. Di deskripsi MR, wajib cantumkan **`Closes #<issue-id>`** supaya issue otomatis tertutup saat di-merge dan issue yang ter-block langsung terbuka.
4. Semua MR otomatis menandai anggota tim (`@13523097`, `@13523126`, `@13523142`) lewat `.gitlab/CODEOWNERS`.
5. Gunakan **Squash and Merge** saat menggabungkan ke `main` agar riwayat commit tetap bersih.

## Kerja Paralel Tanpa Conflict

- Selesaikan dan merge `#1` (project skeleton & base infra) ke `main` terlebih dahulu sebelum membuat branch fitur lain.
- Kerjakan tiap komponen di dalam foldernya masing-masing (`src/streamer`, `src/ingestion`, `src/quality`, `src/features`, `src/training`, `src/drift`, `src/serving`, `src/alert_receiver`).
- Perubahan pada file bersama (`docker-compose.yml`, `pyproject.toml`, `configs/`) usahakan sekecil dan sejelas mungkin, lalu segera merge agar anggota lain bisa langsung `rebase`.
