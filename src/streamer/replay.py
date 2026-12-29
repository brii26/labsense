"""Replay one sensor's rows from a random start; the start and seed go on the first line."""

import argparse
import random
import secrets
import time
from datetime import datetime
from pathlib import Path

DEFAULT_PATH = Path("data/raw/data_shared.txt")


def load_all_rows(path: Path) -> list[str]:
    """All raw rows with a sensor column, in file order (short rows stay intact)."""
    rows = []
    with open(path) as f:
        for line in f:
            fields = line.split()
            if len(fields) >= 4:
                rows.append(line.rstrip("\n"))
    return rows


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
    """Random start index leaving room for `count`, or random within first half if count >= rows."""
    if n_rows == 0:
        raise ValueError("sensor has no rows")
    rng = random.Random(seed)
    if count < n_rows:
        return rng.randrange(n_rows - count + 1)
    return rng.randrange(max(n_rows // 2, 1))


def replay(path: Path, sensor: int | str, count: int, seed: int) -> list[str]:
    rows = load_all_rows(path) if sensor == "all" else load_sensor_rows(path, int(sensor))
    start = pick_start(len(rows), count, seed)
    first = rows[start].split()
    header = f"# sensor={sensor} seed={seed} start_index={start} start_time={first[0]} {first[1]}"
    return [header, *rows[start : start + count]]


def row_time(line: str) -> datetime:
    date, clock = line.split()[:2]
    return datetime.fromisoformat(f"{date}T{clock}")


def pace(rows, speed, wall_limit, now=time.monotonic, sleep=time.sleep):
    """Yield rows no earlier than their data time / speed; stop once wall_limit seconds passed."""
    t0, d0 = now(), row_time(rows[0])
    for line in rows:
        due = (row_time(line) - d0).total_seconds() / speed
        if due > wall_limit:
            return
        wait = t0 + due - now()
        if wait > 0:
            sleep(wait)
        yield line


def paced_run(rows, speed, wall_limit, emit=print, now=time.monotonic, sleep=time.sleep):
    """Emit rows at `speed`; return (data_seconds, wall_seconds, speedup) of what was emitted."""
    t0, sent = now(), []
    for line in pace(rows, speed, wall_limit, now, sleep):
        emit(line)
        sent.append(line)
    wall = now() - t0
    data = (row_time(sent[-1]) - row_time(sent[0])).total_seconds()
    return data, wall, data / wall


def _parse_sensor(value: str) -> int | str:
    if value == "all":
        return "all"
    sensor = int(value)
    if sensor <= 0:
        raise argparse.ArgumentTypeError("sensor must be a positive integer or 'all'")
    return sensor


def emit_line(line: str, faults, injector, truth, sink=None, printer=print) -> list[str]:
    """Apply live faults (including silent drops and replays), log truth, and emit."""
    emitted, fired = injector.apply(line, faults)
    if fired:
        truth.observe_fired(line, fired)
    for out in emitted:
        if sink:
            sink.send(out)
        if printer:
            printer(out, flush=True)
    return emitted


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--sensor", type=_parse_sensor, default="all", help="sensor id or 'all'")
    p.add_argument("--rows", type=int, default=10)
    p.add_argument("--seed", type=int, default=None, help="default: a fresh random seed, logged")
    p.add_argument("--path", type=Path, default=DEFAULT_PATH)
    p.add_argument("--speed", type=float, default=60.0, help="data seconds per wall second")
    p.add_argument("--wall-seconds", type=float, default=None, help="pace rows and stop after this")
    p.add_argument("--scenario", type=Path, default=None, help="faults file, re-read while running")
    p.add_argument("--truth-log", type=Path, default=None, help="write one JSON line per fault")
    p.add_argument("--kafka", action="store_true", help="publish to the readings topic")
    a = p.parse_args()
    seed = a.seed if a.seed is not None else secrets.randbits(32)
    if a.wall_seconds is None:
        print("\n".join(replay(a.path, a.sensor, a.rows, seed)))
        return
    # Single sensor averages ~31 s between rows; all 54 sensors average ~0.6 s.
    per_sec = 2.0 if a.sensor == "all" else 1 / 20
    need = int(a.wall_seconds * a.speed * per_sec) + (500 if a.sensor == "all" else 10)
    rows = replay(a.path, a.sensor, need, seed)
    # imported here because inject imports this module
    from src.streamer.inject import LiveInjector, ScenarioWatcher, TruthLog, pid_line

    watcher = ScenarioWatcher(a.scenario) if a.scenario else None
    injector = LiveInjector(seed=seed)
    truth = TruthLog(seed)
    sink = None
    if a.kafka:
        from src.config import get_settings
        from src.streamer.publish import KafkaSink

        s = get_settings()
        sink = KafkaSink(s.kafka_bootstrap_servers, s.kafka_readings_topic)

    def emit(line: str) -> None:
        faults = watcher.faults() if watcher else []
        emit_line(line, faults, injector, truth, sink=sink)

    print(rows[0])
    print(pid_line(), flush=True)
    data, wall, speedup = paced_run(rows[1:], a.speed, a.wall_seconds, emit=emit)
    print(f"# data_span={data:.1f}s wall_span={wall:.1f}s speedup={speedup:.1f}x")
    print(pid_line())
    if sink:
        sink.close()
    if a.truth_log:
        truth.write(a.truth_log)


if __name__ == "__main__":
    main()
