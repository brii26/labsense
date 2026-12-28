"""Read every SLI of the three layers from Prometheus over a run window and write a table.

Run it right after the run: the window ends now and starts `--seconds` earlier.
"""
# ruff: noqa: E501  (PromQL expressions read better on one line)

import argparse
import json
import urllib.parse
import urllib.request
from pathlib import Path

DURATION = "bentoml_service_request_duration_seconds"


def sli_queries(w: str) -> list[tuple[str, str, str, str]]:
    """(layer, SLI, proposed SLO, PromQL over the window `w`)."""
    predict = 'endpoint="/predict"'
    return [
        (
            "DataOps",
            "Freshness: share of the run the newest raw file was under 300 s old",
            "99 %",
            f'avg_over_time((labsense_raw_newest_file_age_seconds{{job="ingestion-consumer"}} < bool 300)[{w}:5s])',
        ),
        (
            "DataOps",
            "Oldest the newest raw file got (s)",
            "-",
            f'max_over_time(labsense_raw_newest_file_age_seconds{{job="ingestion-consumer"}}[{w}])',
        ),
        (
            "DataOps",
            "Contract validity: valid messages / all messages",
            "99 %",
            f'sum(increase(labsense_messages_total{{result="valid"}}[{w}])) / sum(increase(labsense_messages_total[{w}]))',
        ),
        (
            "DataOps",
            "Gate completeness (last gate run)",
            "99 %",
            'labsense_gate_completeness_ratio{job="quality-gate"}',
        ),
        (
            "DataOps",
            "Gate validity (last gate run)",
            "99 %",
            'labsense_gate_validity_ratio{job="quality-gate"}',
        ),
        (
            "MLOps",
            "Drift share (last drift check)",
            "below 30 %",
            'labsense_drift_share{job="drift-check"}',
        ),
        (
            "MLOps",
            "Flag rate: windows flagged / windows scored",
            "at most 2 % (assumed)",
            f"sum(increase(labsense_sensor_faults_total[{w}])) / sum(increase(labsense_windows_scored_total[{w}]))",
        ),
        (
            "MLOps",
            "Canary probe recall, mean of the probes",
            "at least 80 %",
            f'avg_over_time(labsense_canary_probe_recall{{job="canary-probe"}}[{w}])',
        ),
        (
            "MLOps",
            "Canary probe recall, lowest probe",
            "at least 80 %",
            f'min_over_time(labsense_canary_probe_recall{{job="canary-probe"}}[{w}])',
        ),
        (
            "Service",
            "Availability: non-5xx share of /predict",
            "99 %",
            f'sum(increase({DURATION}_count{{{predict},http_response_code!~"5.."}}[{w}])) / sum(increase({DURATION}_count{{{predict}}}[{w}]))',
        ),
        (
            "Service",
            "Latency: share of /predict under 200 ms",
            "99 %",
            f'sum(increase({DURATION}_bucket{{{predict},le="0.2"}}[{w}])) / sum(increase({DURATION}_count{{{predict}}}[{w}]))',
        ),
        (
            "Service",
            "Latency p95 of /predict (s)",
            "-",
            f"histogram_quantile(0.95, sum by (le) (increase({DURATION}_bucket{{{predict}}}[{w}])))",
        ),
        (
            "Service",
            "/predict requests in the run",
            "-",
            f"sum(increase({DURATION}_count{{{predict}}}[{w}]))",
        ),
    ]


def query(prometheus: str, expr: str) -> str:
    url = f"{prometheus}/api/v1/query?query={urllib.parse.quote(expr)}"
    result = json.load(urllib.request.urlopen(url))["data"]["result"]
    return f"{float(result[0]['value'][1]):.4g}" if result else "no data"


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--prometheus", default="http://127.0.0.1:9090")
    p.add_argument("--seconds", type=int, required=True, help="length of the run window")
    p.add_argument("--out", type=Path, default=Path("docs/test_results/baseline-60x-slis.md"))
    a = p.parse_args()
    window = f"{a.seconds}s"
    lines = [
        f"SLIs over the last {a.seconds} s of wall clock.\n",
        "| Layer | SLI | Proposed SLO | Measured |",
        "|:---|:---|:---|---:|",
    ]
    for layer, name, slo, expr in sli_queries(window):
        lines.append(f"| {layer} | {name} | {slo} | {query(a.prometheus, expr)} |")
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
