"""End-to-end verification that Alertmanager routes a fault alert to the webhook receiver."""

from __future__ import annotations

import json
import logging
import sys
import threading
import time
import urllib.request
from datetime import UTC, datetime, timedelta

from src.alert_receiver.receiver import serve
from src.config import get_settings

ALERTMANAGER_URL = "http://127.0.0.1:9093"


def _get_json(url: str) -> object:
    with urllib.request.urlopen(url, timeout=10) as resp:
        return json.loads(resp.read().decode())


def _post_json(url: str, payload: object) -> int:
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return resp.status


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    status = _get_json(f"{ALERTMANAGER_URL}/api/v2/status")
    assert isinstance(status, dict)
    version = status.get("versionInfo", {}).get("version", "unknown")
    cluster_status = status.get("cluster", {}).get("status", "unknown")
    print(f"Alertmanager status: version={version}, cluster={cluster_status}")

    server = serve(get_settings().postgres_dsn, port=8001, host="0.0.0.0")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    print("Receiver started on http://0.0.0.0:8001/alertmanager")

    now = datetime.now(UTC)
    expected_labels = {
        "alertname": "SensorFaultDetected",
        "moteid": "48",
        "severity": "critical",
        "alert_type": "sensor_fault",
        "service": "labsense",
    }
    alert_payload = [
        {
            "labels": expected_labels,
            "annotations": {
                "summary": "Possible faulty sensor detected on mote 48",
                "fault_score": "0.915",
                "location": "x=21.5,y=23.0",
            },
            "startsAt": now.isoformat(),
            "endsAt": (now + timedelta(minutes=2)).isoformat(),
        }
    ]

    try:
        code = _post_json(f"{ALERTMANAGER_URL}/api/v2/alerts", alert_payload)
        print(f"Posted test alert to Alertmanager /api/v2/alerts -> HTTP {code}")

        received = None
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            with server.alertmanager_lock:  # type: ignore[attr-defined]
                events = list(server.alertmanager_events)  # type: ignore[attr-defined]
            matching = [
                ev
                for ev in events
                if ev["labels"].get("alertname") == "SensorFaultDetected"
                and ev["labels"].get("moteid") == "48"
            ]
            if matching:
                received = matching[0]
                break
            time.sleep(0.5)

        active_alerts = _get_json(f"{ALERTMANAGER_URL}/api/v2/alerts")
        print(f"Alertmanager active alerts count: {len(active_alerts)}")

        if received is None:
            print(
                "FAIL: Alertmanager did not deliver alert to receiver within 15s",
                file=sys.stderr,
            )
            sys.exit(1)

        for k, v in expected_labels.items():
            actual = received["labels"].get(k)
            assert actual == v, f"Label mismatch for {k}: got {actual!r}, expected {v!r}"

        print("Receiver verified routed alert:")
        print(json.dumps(received, indent=2, sort_keys=True))
        print("PASS: Alertmanager routed alert end-to-end with expected labels.")
    finally:
        server.shutdown()
        server.server_close()


if __name__ == "__main__":
    main()
