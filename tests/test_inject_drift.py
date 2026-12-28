from datetime import datetime

from src.streamer.inject import inject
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
