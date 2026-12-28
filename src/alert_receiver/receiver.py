"""The webhook receiver: validates a fault alert, stores it, and ignores a repeat."""

import json
import logging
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


def handler(dsn: str):
    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            try:
                raw = json.loads(body)
                alert = Alert.model_validate(raw)
            except (ValueError, ValidationError) as e:
                self.reply(400, {"error": str(e)[:200]})
                return
            new = store(dsn, alert, raw)
            log.info("alert %s sensor %s score %.4f %s", alert.alert_id, alert.moteid,
                     alert.fault_score, "stored" if new else "repeat, ignored")
            self.reply(201 if new else 200, {"alert_id": alert.alert_id, "stored": new})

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


def serve(dsn: str, port: int = 8001) -> ThreadingHTTPServer:
    return ThreadingHTTPServer(("127.0.0.1", port), handler(dsn))


def main() -> None:
    from src.config import get_settings

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    server = serve(get_settings().postgres_dsn)
    log.info("receiver listening on http://127.0.0.1:8001/alerts")
    server.serve_forever()


if __name__ == "__main__":
    main()
