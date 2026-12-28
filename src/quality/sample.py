"""A small batch with one known bad row per rule, for tests and demos of the gate."""

import argparse

import pandas as pd

from src.quality.gate import COLUMNS, run_rules


def sample_batch() -> pd.DataFrame:
    good = [
        (1 + i % 5, f"2004-03-16 14:{i:02d}:00", 50000 + i, 21.0 + i / 10, 35.0, 900.0, 2.6)
        for i in range(12)
    ]
    bad = [
        (99, "2004-03-16 15:00:00", 1, 21.0, 35.0, 900.0, 2.6),  # rule 1: sensor id
        (2, "2004-06-01 15:00:00", 2, 21.0, 35.0, 900.0, 2.6),  # rule 2: date
        (3, "2004-03-16 15:01:00", 3, 122.0, 35.0, 900.0, 2.6),  # rule 3: temperature
        (4, "2004-03-16 15:02:00", 4, 21.0, -4.0, 900.0, 2.6),  # rule 4: humidity
        (5, "2004-03-16 15:03:00", 5, 21.0, 35.0, 900.0, 4.9),  # rule 5: voltage too high
        (1, "2004-03-16 15:04:00", 6, 21.0, 35.0, -3.0, 2.6),  # rule 6: light
        good[0],  # rule 7: the same sensor and time again
        (2, "2004-03-16 15:05:00", 8, 21.0, 35.0, 900.0, 2.0),  # rule 8: low battery
    ]
    return pd.DataFrame(good + bad, columns=COLUMNS)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--rules", default="1-8", help="for example 1-4 or 5-8")
    low, high = map(int, p.parse_args().rules.split("-"))
    df = sample_batch()
    print(f"batch: {len(df)} rows (12 good, 8 with one known bad row per rule)")
    print(run_rules(df, range(low, high + 1)).to_string(index=False))


if __name__ == "__main__":
    main()
