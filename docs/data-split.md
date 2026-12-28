# Data split

The files are not in Git. Download `splits.zip` and `dataset.zip` (the raw data) from Drive, then
unzip `splits.zip` into `data/splits/` and `dataset.zip` into `data/raw/`:

- `splits.zip`: https://drive.google.com/open?id=1YrdRP28PNoNDRGl2MeqycpH691bm4xif
- `dataset.zip`: https://drive.google.com/open?id=1h2yNn8us4zJjmZlKScrFm9EmN9M3Q480

The dataset file holds 1 905 352 full rows from 2004-02-28 to 2004-03-23 (25 days, 54 sensors).
The split is by time, never random: a random split would put neighbouring readings of the same
sensor in both train and test and hide drift.

| Set | Dates (inclusive) | Rows | Used for |
|-----|-------------------|------|----------|
| train | 2004-02-28 to 2004-03-11 | 1 083 812 | Fit the model on normal data plus injected faults. |
| validation | 2004-03-12 to 2004-03-14 | 254 521 | Hyperparameter search (Optuna). |
| holdout | 2004-03-15 to 2004-03-17 | 173 001 | The promotion gate; never seen during the search. |
| canary | 2004-03-18 to 2004-03-19 | 136 209 | The set a challenger model is tested on, with injected labelled faults. |
| stream | 2004-03-20 to 2004-03-23 | 257 809 | Replayed live by the streamer for the demo and the chaos tests. |

The ranges do not overlap and together cover every date in the file.

## Reason

- Time order matches how the system is used: a model trained on the past is judged on the future.
- Validation and holdout are separate so the search cannot tune itself to the gate that promotes
  the model.
- The canary is small (2 days) because it only has to show whether a challenger is better than the
  champion; the labelled faults are injected, so more days add no labels.
- The stream set is the last four days so the live run never replays data the model trained on.
  It includes 2004-03-22, a day with few readings (35 580 rows), which gives the quality gate
  completeness something to show.
- Train is the largest block because the model needs both busy and quiet days; it contains the two
  low-traffic days 2004-03-10 and 2004-03-11 as well.

Rows per set were counted on `data/raw/data_shared.txt` with one pass of `awk` (rows with all
8 columns).
