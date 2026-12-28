"""The webhook receiver: validates a fault alert, stores it, and handles Alertmanager webhooks."""

import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import psycopg
from pydantic import ValidationError

from src.alert_receiver.payload import Alert

log = logging.getLogger("receiver")

INSERT = """
INSERT INTO alerts (alert_id, moteid, location_x, location_y, window_time,
                    anomalous_features, fault_score, raw_payload)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (alert_id) DO NOTHING
"""


def store(dsn: str, alert: Alert, raw: dict) -> bool:
    """Insert the alert; False when the same sensor and window was stored before."""
    with psycopg.connect(dsn) as conn:
        cur = conn.execute(
            INSERT,
            (
                alert.alert_id,
                alert.moteid,
                alert.location.x,
                alert.location.y,
                alert.window_start,
                json.dumps([d.model_dump() for d in alert.deviating_features]),
                alert.fault_score,
                json.dumps(raw),
            ),
        )
        return cur.rowcount == 1


def parse_alertmanager_payload(raw: dict) -> list[dict]:
    """Extract normalized alert records from an Alertmanager webhook v4 payload."""
    alerts = raw.get("alerts")
    if not isinstance(alerts, list) or not alerts:
        raise ValueError("Alertmanager payload must include a non-empty 'alerts' list")
    parsed = []
    for item in alerts:
        if not isinstance(item, dict) or not isinstance(item.get("labels"), dict):
            raise ValueError("Each Alertmanager alert must be an object with 'labels'")
        labels = item["labels"]
        parsed.append(
            {
                "alertname": labels.get("alertname", "unknown"),
                "status": item.get("status", raw.get("status", "unknown")),
                "labels": labels,
                "annotations": item.get("annotations", {}),
                "startsAt": item.get("startsAt"),
            }
        )
    return parsed


def handler(dsn: str, am_events: list[dict], am_lock: threading.Lock):
    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            try:
                raw = json.loads(body)
            except ValueError as e:
                self.reply(400, {"error": str(e)[:200]})
                return

            if self.path.rstrip("/") == "/alertmanager":
                self._handle_alertmanager(raw)
                return

            try:
                alert = Alert.model_validate(raw)
            except ValidationError as e:
                self.reply(400, {"error": str(e)[:200]})
                return
            new = store(dsn, alert, raw)
            log.info(
                "alert %s sensor %s score %.4f %s",
                alert.alert_id,
                alert.moteid,
                alert.fault_score,
                "stored" if new else "repeat, ignored",
            )
            self.reply(201 if new else 200, {"alert_id": alert.alert_id, "stored": new})

        def _handle_alertmanager(self, raw: object) -> None:
            if not isinstance(raw, dict):
                self.reply(400, {"error": "Alertmanager payload must be a JSON object"})
                return
            try:
                events = parse_alertmanager_payload(raw)
            except ValueError as e:
                self.reply(400, {"error": str(e)})
                return
            with am_lock:
                am_events.extend(events)
            for ev in events:
                log.info(
                    "alertmanager alert=%s status=%s labels=%s",
                    ev["alertname"],
                    ev["status"],
                    json.dumps(ev["labels"], sort_keys=True),
                )
            self.reply(200, {"received": len(events), "alerts": events})

        def reply(self, code: int, body: dict):
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):  # the receiver logs alerts itself
            pass

    return Receiver


def serve(dsn: str, port: int = 8001, host: str = "127.0.0.1") -> ThreadingHTTPServer:
    events: list[dict] = []
    lock = threading.Lock()
    server = ThreadingHTTPServer((host, port), handler(dsn, events, lock))
    server.alertmanager_events = events  # type: ignore[attr-defined]
    server.alertmanager_lock = lock  # type: ignore[attr-defined]
    return server


def main() -> None:
    from src.config import get_settings

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    server = serve(get_settings().postgres_dsn, host="0.0.0.0")
    log.info("receiver listening on http://0.0.0.0:8001 (/alerts and /alertmanager)")
    server.serve_forever()


if __name__ == "__main__":
    main()
