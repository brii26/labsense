# Chaos C08: replayed rows

Case (proposal III.3): the same chunk of about 900 messages is sent a second time; stored rows and
features must not double, and the feature values must equal those of a run without the duplicate.
Result row: [chaos-c08.csv](chaos-c08.csv).

## Run

`python -m src.streamer.run_c08`: 900 rows of the dataset (skipping the first 3000, so the keys are new)
sent to the Kafka `readings` topic through the running consumer, then sent again. The raw Parquet files
are counted for these (mote, time) keys after each send. The features are built offline from the rows
alone and from the rows twice.

| Step | Raw rows with the 900 keys |
|:---|---:|
| Before any send | 0 |
| After the first send | 900 |
| After the replay | 900 |

Window features from the rows and from the rows twice: identical. The script exits 0.

## Against the case

- Steady state (completeness and uniqueness at 99 percent or more): **not measured** during the run.
- Outcome: **met**. One stored row per key after the replay, and no change in the features. Two
  places do the work: the raw writer ignores a key it already stored, and the quality gate drops
  repeated rows before features are built.
- Stop condition (raw data lost, or a duplicate reaches the features): **not hit**.

## Not covered

- The replay is a script sending the chunk twice; the live injector does not apply `replay`.
- The duplicate is sent after the first copy was consumed (12 s apart), not interleaved.
- The features are built from the rows, not from the stored Parquet files.
- One chunk, 900 rows, one run.
