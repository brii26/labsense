# Fault alert payload

A fault alert is one JSON object sent by POST to the webhook receiver. One alert means one sensor
in one 5-minute window; a repeat of the same sensor and window carries the same `alert_id`, so a
receiver can drop duplicates.

| Field | Type | Meaning |
|-------|------|---------|
| `alert_id` | string | Sensor and window start, for example `7-20040320T0035` |
| `moteid` | integer 1 to 54 | The sensor |
| `location` | object `x`, `y` | Position on the lab floor plan |
| `window_start` | ISO 8601 time | Start of the 5-minute window, in event time |
| `fault_score` | number 0 to 1 | The model's score for that window |
| `threshold` | number 0 to 1 | A score at or above it counts as a fault |
| `deviating_features` | list of `{feature, value}` | The window features that make it look faulty |
| `model_version` | integer | The registry version that scored it |

No other fields are allowed; a receiver may reject a payload that has any.

## Sample

```json
{
  "alert_id": "7-20040320T0035",
  "moteid": 7,
  "location": {"x": 21.5, "y": 23.0},
  "window_start": "2004-03-20T00:35:00",
  "fault_score": 0.9922,
  "threshold": 0.7142,
  "deviating_features": [
    {"feature": "temperature_mean", "value": 27.5},
    {"feature": "temp_delta_prev", "value": 6.2},
    {"feature": "temp_diff_nb", "value": 6.1}
  ],
  "model_version": 2
}
```

The same sample is in `tests/alert-sample.json` and is checked by a test against the model in
`src/alert_receiver/payload.py`.
