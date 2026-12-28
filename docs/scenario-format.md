# Scenario file format

A scenario file is a JSON list. Each item is one fault the streamer injects into the replay.
JSON keeps the loader on the Python standard library. Loader: `src/streamer/scenario.py`.
Test: `python -m unittest tests.test_scenario`.

## Fields of one fault

| Field | Type | Meaning |
|---|---|---|
| `id` | string, unique | Name used in the truth log, for example `C01`. |
| `type` | string | One of the fault types below. |
| `sensor` | positive integer or `"all"` | Mote id the fault hits, or every sensor. |
| `start` | ISO date time | Data time when the fault begins (the dataset's own clock, 2004). |
| `duration_minutes` | positive number | Data minutes the fault lasts. |
| `params` | object | Numbers the type needs, see below. |

## Fault types and their params

| Type | Effect | Required params |
|---|---|---|
| `offset` | adds a constant to the temperature | `celsius` |
| `drift` | temperature grows linearly until a cap | `celsius_per_hour`, `max_celsius` |
| `stuck` | repeats the first value of the window | none |
| `silent` | the sensor sends nothing for the duration; the streamer drops its rows | none |
| `spike` | one-off jump on single readings | `celsius` |
| `shift_all` | every sensor shifts together (a room change, not a fault) | `celsius` |
| `corrupt` | a fraction of messages are damaged | `fraction` |
| `replay` | the window is sent a second time | none |

## Example

```json
[
  {"id": "C01", "type": "offset", "sensor": 48, "start": "2004-03-10T06:00:00",
   "duration_minutes": 120, "params": {"celsius": 3.0}}
]
```

## Errors

The loader raises `ScenarioError` with the fault id and the reason: unknown type (lists the valid
ones), missing field, missing param, bad date, non-positive duration, duplicate id, invalid JSON.
