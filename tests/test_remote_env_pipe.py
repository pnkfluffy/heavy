"""Detached jobs receive -e values through pipes and never write them to disk on the job host."""
import base64
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "router"))
import heavy


class LoopbackBackend(heavy.SSHBackend):
    def __init__(self, home):
        machine = {"base_dir": str(home / "data"), "runtime_dir": str(home / "runtime")}
        super().__init__("fixture", machine, {"sync": {"copy_hygiene": {}}})
        self.home = home
        with mock.patch.object(heavy, "INSTALLED_CONFIG", str(home / "missing.json")), \
                mock.patch.object(heavy, "storage_pressure_policy", return_value={}):
            self.runner_bundle

    def _ssh(self, cmd, timeout=20, mux=True, **kwargs):
        kwargs.pop("lane", None)
        return subprocess.run(["/bin/sh", "-c", cmd], cwd=self.home, text=True, capture_output=True,
                              timeout=timeout, **kwargs)


class DetachedEnvPipe(unittest.TestCase):
    def test_detached_job_env_values_never_reach_the_host_disk(self):
        with tempfile.TemporaryDirectory() as folder:
            live = LoopbackBackend(Path(folder))
            self.assertTrue(live.push_runner())
            base = Path(live.base)
            node_bin = base / "node" / "v22.23.4" / "bin"
            node_bin.mkdir(parents=True)
            (node_bin / "node").touch()
            secret = "fixture-cleartext-" + os.urandom(8).hex()
            scan = ('import os, signal, sys\n'
                    'needle = os.environ["HEAVY_FIXTURE_SECRET"].encode()\n'
                    'hits = []\n'
                    'for folder, _, names in os.walk(sys.argv[1]):\n'
                    '    for name in names:\n'
                    '        try:\n'
                    '            with open(os.path.join(folder, name), "rb") as stream:\n'
                    '                hits += [name] if needle in stream.read() else []\n'
                    '        except OSError:\n'
                    '            pass\n'
                    'print("fixture-secret-files", hits, flush=True)\n'
                    'if sys.argv[2] == "term":\n'
                    '    os.kill(os.getpid(), signal.SIGTERM)\n'
                    'sys.exit(int(sys.argv[2]))\n')
            command = live.remote_command("detached")
            for index, outcome in enumerate(("0", "2", "term")):
                with self.subTest(outcome=outcome):
                    job = "20260101000333-%04x" % index
                    header = {
                        "job_id": job, "wt_name": "env-secret-%d" % index, "manifest_len": 0, "rel_cwd": ".",
                        "default_node": "22.23.4", "no_install": True, "cpus": 1,
                        "env": {"HEAVY_FIXTURE_SECRET": secret},
                        "argv": [sys.executable, "-c", scan, str(base), outcome],
                    }
                    start = live._ssh(command, input=json.dumps({
                        "action": "start", "job": job, "header": header, "manifest": "",
                    }))
                    self.assertEqual(start.returncode, 0, start.stderr)
                    status = json.loads(start.stdout)
                    deadline = time.monotonic() + 15
                    while status["state"] != "finished" and time.monotonic() < deadline:
                        time.sleep(0.05)
                        call = live._ssh(command, input=json.dumps({"action": "status", "job": job}))
                        self.assertEqual(call.returncode, 0, call.stderr)
                        status = json.loads(call.stdout)
                    output = base64.b64decode(status.get("output", "")).decode()
                    self.assertEqual(status["state"], "finished", output)
                    self.assertIn("fixture-secret-files []", output)
                    self.assertEqual(status["exit"] == 0, outcome == "0", output)
                    left = [str(path) for path in base.rglob("*")
                            if path.is_file() and not path.is_symlink() and secret.encode() in path.read_bytes()]
                    self.assertEqual(left, [])
                    detached = base / "jobs" / (job + ".remote")
                    self.assertEqual((detached / "input").stat().st_mode & 0o777, 0o600)


if __name__ == "__main__":
    unittest.main()
