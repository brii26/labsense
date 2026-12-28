"""Replay one sensor's rows from a random start; the start and seed go on the first line."""

import argparse
import random
import secrets
from pathlib import Path

DEFAULT_PATH = Path("data/raw/data_shared.txt")


def load_sensor_rows(path: Path, sensor: int) -> list[str]:
    """Raw lines of one sensor, in file order. Field 4 is the mote id."""
    rows = []
    with open(path) as f:
        for line in f:
            fields = line.split()
            if len(fields) >= 4 and fields[3] == str(sensor):
                rows.append(line.rstrip("\n"))
    return rows


def pick_start(n_rows: int, count: int, seed: int) -> int:
    """Random start index so that `count` rows still fit."""
    if n_rows == 0:
        raise ValueError("sensor has no rows")
    return random.Random(seed).randrange(max(n_rows - count, 0) + 1)


def replay(path: Path, sensor: int, count: int, seed: int) -> list[str]:
    rows = load_sensor_rows(path, sensor)
    start = pick_start(len(rows), count, seed)
    first = rows[start].split()
    header = f"# sensor={sensor} seed={seed} start_index={start} start_time={first[0]} {first[1]}"
    return [header, *rows[start : start + count]]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--sensor", type=int, required=True)
    p.add_argument("--rows", type=int, default=10)
    p.add_argument("--seed", type=int, default=None, help="default: a fresh random seed, logged")
    p.add_argument("--path", type=Path, default=DEFAULT_PATH)
    a = p.parse_args()
    seed = a.seed if a.seed is not None else secrets.randbits(32)
    print("\n".join(replay(a.path, a.sensor, a.rows, seed)))


if __name__ == "__main__":
    main()
