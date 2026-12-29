"""The 5-minute window features per sensor, defined once for training and serving."""

from datetime import timedelta

from feast import Entity, FeatureView, Field, FileSource, ValueType
from feast.types import Float64, Int64

sensor = Entity(
    name="moteid",
    join_keys=["moteid"],
    value_type=ValueType.INT64,
    description="Sensor number, 1 to 54",
)

windows = FileSource(
    path="../data/features/windows.parquet",
    timestamp_field="window_start",  # event time of the window, so reads are point-in-time
)

window_features = FeatureView(
    name="window_5min",
    entities=[sensor],
    ttl=timedelta(days=30),
    schema=[
        Field(name="n_readings", dtype=Int64),
        Field(name="temperature_mean", dtype=Float64),
        Field(name="humidity_mean", dtype=Float64),
        Field(name="light_mean", dtype=Float64),
        Field(name="voltage_mean", dtype=Float64),
        Field(name="temperature_std", dtype=Float64),
        Field(name="humidity_range", dtype=Float64),
        Field(name="temp_delta_prev", dtype=Float64),
        Field(name="temp_diff_nb", dtype=Float64),
        Field(name="temp_diff_nb_trend", dtype=Float64),
    ],
    source=windows,
)
