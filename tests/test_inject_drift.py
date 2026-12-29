from datetime import datetime

from pydantic import ValidationError

from src.ingestion.contract import parse
from src.streamer.inject import LiveInjector, inject
from src.streamer.publish import to_message
from src.streamer.scenario import Fault


def row(clock: str, sensor: int = 45, temp: float = 20.0) -> str:
    return f"2004-03-16 {clock} 100 {sensor} {temp} 40.0 100.0 2.7"


def temp_of(line: str) -> float:
    return float(line.split()[4])


DRIFT = Fault(
    id="C03",
    type="drift",
    sensor=45,
    start=datetime(2004, 3, 16, 14, 0),
    duration_minutes=600,
    params={"celsius_per_hour": 0.5, "max_celsius": 2.0},
)
SHIFT = Fault(
    id="C05",
    type="shift_all",
    sensor="all",
    start=datetime(2004, 3, 16, 14, 0),
    duration_minutes=60,
    params={"celsius": 4.0},
)


def test_drift_grows_with_the_hours_since_the_start():
    assert temp_of(inject(row("14:00:00.0"), [DRIFT])) == 20.0
    assert temp_of(inject(row("16:00:00.0"), [DRIFT])) == 21.0


def test_drift_stops_at_its_cap():
    assert temp_of(inject(row("20:00:00.0"), [DRIFT])) == 22.0


def test_drift_leaves_other_sensors_and_other_times_alone():
    assert temp_of(inject(row("16:00:00.0", sensor=46), [DRIFT])) == 20.0
    assert temp_of(inject(row("13:59:00.0"), [DRIFT])) == 20.0
    assert temp_of(inject(row("23:59:00.0"), [DRIFT])) == 22.0
    assert temp_of(inject(row("00:00:00.0"), [DRIFT])) == 20.0


def test_shift_all_moves_every_sensor_while_active_only():
    assert temp_of(inject(row("14:30:00.0", sensor=3), [SHIFT])) == 24.0
    assert temp_of(inject(row("14:30:00.0", sensor=48), [SHIFT])) == 24.0
    assert temp_of(inject(row("15:30:00.0", sensor=3), [SHIFT])) == 20.0


def test_spike_stuck_corrupt_and_replay_live_faults():
    spike = Fault("C02", "spike", 45, datetime(2004, 3, 16, 14, 0), 10, {"celsius": 8.0})
    stuck = Fault("C04", "stuck", 45, datetime(2004, 3, 16, 14, 0), 30, {})
    corrupt = Fault("C07", "corrupt", "all", datetime(2004, 3, 16, 14, 0), 30, {"fraction": 1.0})
    dup = Fault("C08", "replay", 45, datetime(2004, 3, 16, 14, 0), 30, {})

    inj = LiveInjector(seed=7)
    out, fired = inj.apply(row("14:05:00.0", temp=20.0), [spike])
    assert len(out) == 1 and temp_of(out[0]) == 28.0 and [f.id for f in fired] == ["C02"]

    inj_stuck = LiveInjector(seed=7)
    r1, _ = inj_stuck.apply(row("14:05:00.0", temp=21.5), [stuck])
    r2, _ = inj_stuck.apply(row("14:10:00.0", temp=24.9), [stuck])
    assert temp_of(r1[0]) == 21.5 and temp_of(r2[0]) == 21.5

    inj_corrupt = LiveInjector(seed=7)
    for m in range(4):
        bad_lines, fired_c = inj_corrupt.apply(row(f"14:0{m}:00.0"), [corrupt])
        assert len(bad_lines) == 1 and [f.id for f in fired_c] == ["C07"]
        _, body = to_message(bad_lines[0])
        try:
            parse(body)
            raise AssertionError(f"corrupt sample {m} unexpectedly passed contract: {body}")
        except ValidationError:
            pass

    inj_dup = LiveInjector(seed=7)
    replayed, fired_r = inj_dup.apply(row("14:05:00.0"), [dup])
    assert len(replayed) == 2 and replayed[0] == replayed[1] and [f.id for f in fired_r] == ["C08"]
