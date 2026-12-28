import json
import threading
import unittest
import urllib.error
import urllib.request
import uuid
from pathlib import Path

import psycopg

from src.alert_receiver.receiver import serve
from src.config import get_settings

SAMPLE = json.loads((Path(__file__).parent / "alert-sample.json").read_text())
DSN = get_settings().postgres_dsn


def db_up() -> bool:
    try:
        psycopg.connect(DSN, connect_timeout=2).close()
        return True
    except psycopg.Error:
        return False


def post(port: int, body: dict) -> int:
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/alerts",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status
    except urllib.error.HTTPError as e:
        return e.code


@unittest.skipUnless(db_up(), "needs PostgreSQL")
class ReceiverTest(unittest.TestCase):
    def test_new_alert_is_stored_a_repeat_is_ignored_and_a_bad_payload_is_refused(self):
        port = 18000 + uuid.uuid4().int % 1000
        server = serve(DSN, port)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)
        alert = SAMPLE | {"alert_id": f"test-{uuid.uuid4().hex[:8]}"}
        self.addCleanup(lambda: psycopg.connect(DSN, autocommit=True).execute(
            "delete from alerts where alert_id = %s", (alert["alert_id"],)))
        self.assertEqual(post(port, alert), 201)
        self.assertEqual(post(port, alert), 200)
        self.assertEqual(post(port, alert | {"moteid": 99}), 400)
        with psycopg.connect(DSN) as conn:
            rows = conn.execute(
                "select count(*) from alerts where alert_id = %s", (alert["alert_id"],)
            ).fetchone()
        self.assertEqual(rows[0], 1)


if __name__ == "__main__":
    unittest.main()
