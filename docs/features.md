# Features per sensor and 5-minute window

One row per sensor and 5-minute window of event time, built only from readings that passed the
quality gate. Code: `src/features/windows.py`. Values below come from the first 200 000 rows of
`data/splits/stream.txt`, sensor 1, window 2004-03-20 00:05.

| Feature | Formula | Reason | Value in that row |
|---------|---------|--------|-------------------|
| `temperature_mean` | mean of the window's temperatures | The basic level a fault shifts. | 20.501267 |
| `temp_diff_nb` | `temperature_mean` minus the mean of the 5 nearest sensors' `temperature_mean` in the same window | A broken sensor differs from its neighbours; a room change moves all of them together. | -0.374251 |
| `temperature_std` | standard deviation of the readings inside the window | A stuck sensor has std 0; a noisy or spiking one has a large std. | 0.008002 |
| `temp_delta_prev` | `temperature_mean` minus the same sensor's mean in the previous window (empty when that window is missing) | A drift or a jump shows as a steady or sudden change between windows. | -0.029400 |
| `humidity_range` | highest minus lowest humidity in the window | Humidity moves with temperature on a healthy sensor; a flat or wild range points to a fault. | 0.1332 |

Also kept from the aggregation: `n_readings`, `humidity_mean`, `light_mean`, `voltage_mean`.

The three features added after `temp_diff_nb` are `temperature_std`, `temp_delta_prev` and
`humidity_range`. Hand checks are in `tests/test_features.py`.
