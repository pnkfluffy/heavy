"""The Factory dashboard as a stranger's browser sees it: server.py runs in a child process whose passwd home is a
temporary folder, and the tests read only what it serves and prints."""
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "router"))
import log_rotation

SERVER = ROOT / "dashboard" / "factory" / "server.py"
LAUNCH = """
import os, pwd, runpy, sys
home, trail = sys.argv[1], os.open(sys.argv[2], os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
real = pwd.getpwuid
pwd.getpwuid = lambda uid: pwd.struct_passwd(tuple(real(uid))[:5] + (home,) + tuple(real(uid))[6:])
def note(event, args):
    if event == "open" and isinstance(args[0], (str, bytes)):
        os.write(trail, b"open " + os.fsencode(args[0]) + b"\\n")
    elif event == "socket.connect":
        os.write(trail, ("connect %r\\n" % (args[1],)).encode())
sys.addaudithook(note)
sys.argv = sys.argv[3:]
runpy.run_path(sys.argv[0], run_name="__main__")
"""


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def job_row(job, finished_at, **more):
    return json.dumps(dict({"job": job, "host": "linux1", "finished_at": finished_at, "duration_s": 60, "exit": 0,
                            "cmd": "make test", "project": "app", "task": "unit-" + job}, **more)) + "\n"


class Dashboard:
    """server.py with the given arguments, on a free port, with home as its passwd home."""

    def __init__(self, test, home, *args):
        self.port, self.trail = free_port(), home.parent / "trail.txt"
        env = {k: v for k, v in os.environ.items() if not k.startswith("CIF_") and k != "PORT"}
        self.proc = subprocess.Popen(
            [sys.executable, "-c", LAUNCH, str(home), str(self.trail), str(SERVER), "--port", str(self.port), *args],
            cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        test.addCleanup(self.stop)
        deadline = time.time() + 90
        while True:
            try:
                if self.get("/healthz")[0] == 200:
                    break
            except OSError:
                pass
            if self.proc.poll() is not None or time.time() > deadline:
                raise AssertionError("server.py did not answer: " + self.stop())
            time.sleep(0.3)

    def get(self, path):
        try:
            with urllib.request.urlopen("http://127.0.0.1:%d%s" % (self.port, path), timeout=30) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            with e:
                return e.code, e.read()

    def api(self):
        return json.loads(self.get("/factory/api")[1])

    def stop(self):
        """Stop the server; its start text."""
        if self.proc.poll() is None:
            self.proc.terminate()
        return self.proc.communicate(timeout=30)[0]


class Home(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.home = Path(folder.name) / "home"
        self.jobs = self.home / ".local/share/compute-router/jobs.log"
        self.home.mkdir()

    def write_jobs(self, *rows):
        self.jobs.parent.mkdir(parents=True, exist_ok=True)
        with open(self.jobs, "a", encoding="utf-8") as stream:
            stream.writelines(rows)


class Rotation(Home):
    def test_a_rotated_job_log_keeps_the_page_live(self):
        self.write_jobs(job_row("a", time.time() - 100))
        dash = Dashboard(self, self.home)
        self.assertFalse(b'id="empty"' in dash.get("/")[1], "the page shows the empty state")
        log_rotation.rotate(str(self.jobs), 0)
        self.assertFalse(self.jobs.exists())
        self.assertFalse(b'id="empty"' in dash.get("/")[1], "the page shows the empty state after the rotation")
        self.assertFalse(dash.api().get("empty"))


if __name__ == "__main__":
    unittest.main()
