"""A small client for the prediction service, for checks and demos."""

import argparse
import json
import urllib.request

SAMPLE = [  # three sensors in one 5-minute window; sensor 7 runs 6 degrees hot
    {"moteid": 3, "n_readings": 10, "temperature_mean": 21.0, "humidity_mean": 35.0,
     "light_mean": 300.0, "voltage_mean": 2.6, "temperature_std": 0.1, "humidity_range": 0.3,
     "temp_delta_prev": 0.0, "temp_diff_nb": 0.1, "temp_diff_nb_trend": 0.0},
    {"moteid": 5, "n_readings": 10, "temperature_mean": 21.4, "humidity_mean": 34.0,
     "light_mean": 320.0, "voltage_mean": 2.6, "temperature_std": 0.1, "humidity_range": 0.2,
     "temp_delta_prev": 0.1, "temp_diff_nb": 0.3, "temp_diff_nb_trend": 0.1},
    {"moteid": 7, "n_readings": 10, "temperature_mean": 27.5, "humidity_mean": 30.0,
     "light_mean": 310.0, "voltage_mean": 2.6, "temperature_std": 0.1, "humidity_range": 0.2,
     "temp_delta_prev": 6.2, "temp_diff_nb": 6.1, "temp_diff_nb_trend": 6.0},
]


def call(base: str, path: str, body: dict | None = None) -> str:
    request = urllib.request.Request(
        base + path,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return response.read().decode()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("what", choices=["info", "predict", "metrics"])
    p.add_argument("--base", default="http://127.0.0.1:3000")
    p.add_argument("--times", type=int, default=1, help="repeat a predict call")
    a = p.parse_args()
    if a.what == "info":
        print(call(a.base, "/info", {}))
    elif a.what == "predict":
        for _ in range(a.times):
            out = call(a.base, "/predict", {"windows": SAMPLE})
        print(json.dumps(json.loads(out), indent=1))
    else:
        text = call(a.base, "/metrics")
        wanted = ("request_duration_seconds_count", "request_total", "request_in_progress")
        for line in text.splitlines():
            if line.startswith("bentoml_") and any(w in line for w in wanted):
                print(line)


if __name__ == "__main__":
    main()
