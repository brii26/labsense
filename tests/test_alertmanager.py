import json
import threading
import unittest
import urllib.error
import urllib.request
import uuid
from pathlib import Path

import yaml

from src.alert_receiver.receiver import parse_alertmanager_payload, serve

ROOT = Path(__file__).resolve().parent.parent


def _post_alertmanager(port: int, payload: object) -> tuple[int, dict]:
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/alertmanager",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


class AlertmanagerConfigTest(unittest.TestCase):
    def test_alertmanager_config_routes_sensor_fault_to_webhook(self) -> None:
        cfg = yaml.safe_load((ROOT / "infra" / "monitoring" / "alertmanager.yml").read_text())
        self.assertEqual(cfg["route"]["receiver"], "labsense-webhook")
        self.assertIn("moteid", cfg["route"]["group_by"])
        child_routes = cfg["route"]["routes"]
        self.assertTrue(
            any('alert_type="sensor_fault"' in r.get("matchers", []) for r in child_routes)
        )
        receivers = {r["name"]: r for r in cfg["receivers"]}
        self.assertIn("labsense-webhook", receivers)
        url = receivers["labsense-webhook"]["webhook_configs"][0]["url"]
        self.assertTrue(url.endswith("/alertmanager"))
        self.assertIn("pipeline-failure", receivers)
        pf_url = receivers["pipeline-failure"]["webhook_configs"][0]["url"]
        self.assertTrue(pf_url.endswith("/alertmanager"))

    def test_alert_rules_define_sensor_fault_detected(self) -> None:
        rules = yaml.safe_load((ROOT / "infra" / "monitoring" / "alert_rules.yml").read_text())
        all_rules = [r for g in rules["groups"] for r in g["rules"]]
        by_name = {r["alert"]: r for r in all_rules}
        self.assertIn("SensorFaultDetected", by_name)
        self.assertEqual(by_name["SensorFaultDetected"]["labels"]["alert_type"], "sensor_fault")
        self.assertEqual(by_name["SensorFaultDetected"]["for"], "10s")

    def test_receiver_accepts_alertmanager_webhook_and_preserves_labels(self) -> None:
        port = 19000 + uuid.uuid4().int % 900
        server = serve("postgresql://unused", port=port)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        self.addCleanup(server.server_close)

        webhook_body = {
            "version": "4",
            "status": "firing",
            "alerts": [
                {
                    "status": "firing",
                    "labels": {
                        "alertname": "SensorFaultDetected",
                        "moteid": "48",
                        "severity": "critical",
                        "alert_type": "sensor_fault",
                        "service": "labsense",
                    },
                    "annotations": {"summary": "Possible faulty sensor detected on mote 48"},
                    "startsAt": "2026-12-28T04:10:00Z",
                }
            ],
        }
        code, body = _post_alertmanager(port, webhook_body)
        self.assertEqual(code, 200)
        self.assertEqual(body["received"], 1)
        self.assertEqual(body["alerts"][0]["labels"]["moteid"], "48")
        self.assertEqual(body["alerts"][0]["labels"]["alert_type"], "sensor_fault")

        bad_code, _ = _post_alertmanager(port, {"alerts": []})
        self.assertEqual(bad_code, 400)

    def test_parse_alertmanager_payload_rejects_missing_labels(self) -> None:
        with self.assertRaises(ValueError):
            parse_alertmanager_payload({"alerts": [{"status": "firing"}]})


if __name__ == "__main__":
    unittest.main()
