"""The Gate and Logs tabs and the home they read: the gate's state folder is the one under the Heavy home, and the
sample fleet (server.py --sample) reads no state of this machine, so there those tabs show no verdict and no log."""
import json
import os
import time
import unittest
import urllib.error
import urllib.request
from unittest import mock

from test_dashboard_fleet import Dashboard, Home


class GateOfThisHome(Home):
    MARKER = "marker-of-the-local-gate"
    LOG = "20261211T120000-lint-abcdef123456-a1.log"

    def setUp(self):
        super().setUp()
        state = self.home / ".local/share/cr-pr-gate"
        (state / "logs").mkdir(parents=True)
        verdict = {"at": time.time() - 60, "pr": 1, "label": self.MARKER, "sha": "abc", "state": "success",
                   "code": None, "wall_s": 12.0,
                   "checks": {"lint": {"verdict": "pass", "seconds": 10.0, "code": None, "host": self.MARKER}}}
        (state / "history.jsonl").write_text(json.dumps(verdict) + "\n")
        (state / "logs" / self.LOG).write_text(self.MARKER + "\n")

    def dashboard(self, *args):
        env = {k: v for k, v in os.environ.items() if k != "PR_GATE_STATE_DIR"}
        with mock.patch.dict(os.environ, env, clear=True):
            return Dashboard(self, self.home, *args)

    def stream_status(self, dash):
        # a log's stream stays open while the log may grow: its status says whether the log was found
        try:
            with urllib.request.urlopen("http://127.0.0.1:%d/factory/logs/stream?name=%s" % (dash.port, self.LOG),
                                        timeout=30) as stream:
                return stream.status
        except urllib.error.HTTPError as error:
            with error:
                return error.code

    def test_the_tabs_read_the_gate_folder_of_the_heavy_home(self):
        dash = self.dashboard()
        self.assertEqual([row["name"] for row in json.loads(dash.get("/factory/logs")[1])["logs"]], [self.LOG])
        self.assertEqual([row["label"] for row in json.loads(dash.get("/factory/gate")[1])["recent"]], [self.MARKER])
        self.assertEqual(self.stream_status(dash), 200)

    def test_the_sample_reads_no_verdict_or_log_of_this_home(self):
        dash = self.dashboard("--sample")
        routes = ("/gate", "/logs", "/factory/gate", "/factory/gate?days=30", "/factory/logs")
        bodies = {route: dash.get(route) for route in routes}
        for route, (status, body) in bodies.items():
            self.assertFalse(self.MARKER.encode() in body, "the marker is in " + route)
        self.assertEqual(json.loads(bodies["/factory/logs"][1]), {"logs": []})
        self.assertEqual(json.loads(bodies["/factory/gate"][1])["recent"], [])
        self.assertEqual(self.stream_status(dash), 404)
        dash.stop()
        self.assertEqual([line for line in dash.trail.read_text().splitlines() if "cr-pr-gate" in line], [])


if __name__ == "__main__":
    unittest.main()
