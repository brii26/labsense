# Chaos C07: corrupt messages

Case (proposal III.3): 5 percent of the messages are damaged in 4 ways; every one must reach the DLQ
with a reason that matches the truth log, and at least 95 percent of the valid messages must still be
written to Parquet without stopping the consumer. Result row: [chaos-c07.csv](chaos-c07.csv).

## Run

`python -m src.streamer.run_c07`: 900 rows of the dataset sent to the Kafka `readings` topic, every 20th
damaged, the defect cycling through four types. The run is also its own truth log: the script keeps
each damaged payload and the defect it applied. The consumer was running (the same one as in the
baseline run). The live streamer cannot apply `corrupt`, so the messages are built by the script.

| Defect | Damaged | In the DLQ table | Reason recorded (example) |
|:---|---:|---:|:---|
| Missing field | 12 | 12 | `temperature: missing` |
| Mote id out of range | 11 | 11 | `moteid: less_than_equal` |
| Bad timestamp | 11 | 11 | `timestamp: datetime_from_date_parsing` |
| Temperature out of range | 11 | 11 | `temperature: less_than_equal` |
| Total | 45 | 45 | |

The consumer counters moved by 45 invalid and 855 valid, as planned. The script exits 0.

## Against the case

- Steady state (validity and freshness within the SLO): **not measured** during this run. In the baseline
  run, on clean data, contract validity was 0.999 and freshness 0.961.
- Outcome: **met for the DLQ**: 45 of 45 damaged messages are in the table with a field-level reason
  that matches the defect. **Not shown**: that 95 percent of the valid messages are written to Parquet.
  After this run and a 100-message test run (the same first rows), 890 of the 1000 payloads were found
  in the raw files; the writer drops a repeated (mote, time) key, which explains the repeated test rows
  but the count was not reconciled to the message.
- Stop condition (consumer stops or freshness passes the abort limit): **not hit**.

## Not covered

- Damage is applied by the script, not by the streamer's scenario file (`corrupt` is not applied live).
- The reasons are compared with the defect type by hand in the table above, not by an automatic
  match of the exact text.
- One run, one seed (the damage is every 20th message, not random).
