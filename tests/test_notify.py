"""A failed task posts one alert to Alertmanager that names the task."""

import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import SimpleNamespace

from src.pipeline.notify import notify_failure

received: list[dict] = []


class Hook(BaseHTTPRequestHandler):
    def do_POST(self):
        received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
        self.send_response(204)
        self.end_headers()

    def log_message(self, *args):
        pass


class NotifyTest(unittest.TestCase):
    def test_the_message_names_the_failed_task(self):
        server = HTTPServer(("127.0.0.1", 0), Hook)
        threading.Thread(target=server.handle_request, daemon=True).start()
        context = {
            "task_instance": SimpleNamespace(task_id="drift", dag_id="labsense_pipeline"),
            "ds": "2004-03-21",
            "exception": ValueError("forced"),
        }
        notify_failure(context, url=f"http://127.0.0.1:{server.server_port}")
        server.server_close()
        self.assertEqual(len(received), 1)
        labels = received[0][0]["labels"]
        self.assertEqual(labels["alertname"], "PipelineTaskFailed")
        self.assertEqual(labels["task"], "drift")
        self.assertIn("forced", received[0][0]["annotations"]["error"])


if __name__ == "__main__":
    unittest.main()
