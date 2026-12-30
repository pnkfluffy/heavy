"""The Factory dashboard as a stranger's browser sees it: server.py runs in a child process whose Heavy home is a
temporary folder, and the tests read only what it serves and prints."""
import json
import os
import re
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
import os, runpy, sys
home, trail = sys.argv[1], os.open(sys.argv[2], os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
os.environ["HEAVY_HOME"] = home
def note(event, args):
    if event == "open" and isinstance(args[0], (str, bytes)):
        os.write(trail, b"open " + os.fsencode(args[0]) + b"\\n")
    elif event == "socket.gethostbyaddr" and args[0] == "127.0.0.1":
        raise AssertionError("Loopback startup must not wait for reverse DNS")
    elif event == "socket.connect":
        os.write(trail, ("connect %r\\n" % (args[1],)).encode())
    elif event in ("subprocess.Popen", "os.exec", "os.posix_spawn", "os.spawn", "os.system"):
        os.write(trail, ("run %s\\n" % event).encode())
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
    """server.py with the given arguments, on a free port, with HEAVY_HOME set to the test folder."""

    def __init__(self, test, home, *args):
        self.port, self.trail = free_port(), home.parent / "trail.txt"
        env = {"PYTHONPYCACHEPREFIX": str(home.parent / "bytecode"), "PATH": os.defpath, "HOME": str(home), "CIF_MACHINES": "http://127.0.0.1:1",
               "CIF_GH": str(home / "no-gh"), "CIF_AGENT_HOME": str(home), "PYTHONDONTWRITEBYTECODE": "1",
               "COMPUTE_SITE_CONFIG": str(ROOT / "config/site.example.json")}
        if "--sample" in args:
            env["COMPUTE_SITE_CONFIG"] = str(home / ".config/compute/site.json")
            env["CIF_ROUTING"] = str(home / ".config/compute/routing.json")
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
        """The first /factory/api answer that has a built snapshot (the build loop's first pass can be pending)."""
        deadline = time.time() + 30
        while True:
            answer = json.loads(self.get("/factory/api")[1])
            if "stations" in answer or time.time() > deadline:
                return answer
            time.sleep(0.3)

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


SAMPLE = "python3 dashboard/factory/server.py --sample"


class EmptyFleet(Home):
    def test_a_new_machine_gets_one_calm_empty_state(self):
        dash = Dashboard(self, self.home)
        status, page = dash.get("/")
        self.assertEqual(status, 200)
        found = re.search(r'<section id="empty" aria-labelledby="emptyTitle">(.*?)</section>', page.decode())
        self.assertIsNotNone(found, "no empty state")
        self.assertEqual(re.findall(r"<(h2|p|code|button)\b[^>]*>([^<]*)<", found.group(1)), [
            ("h2", "No machines yet"),
            ("p", "This is normal on a new machine: hosts and jobs show here once Heavy runs a job on a host over SSH. "
                  "The demos and local-only runs are not logged."),
            ("p", "See a recorded sample fleet"), ("code", SAMPLE), ("button", "Copy"),
            ("p", "Add a machine"), ("code", "heavy host add")])
        self.assertEqual(dash.api()["fleet"], "empty")
        out = dash.stop()
        self.assertIn("Sample fleet: %s\n" % SAMPLE, out)
        self.assertEqual(re.findall(r"^\d\d:\d\d:\d\d (.*)$", out, re.M),
                         ["listening on http://127.0.0.1:%d/" % dash.port])

    def test_a_machine_with_a_job_log_shows_a_missing_queue_as_an_error(self):
        self.write_jobs(job_row("a", time.time() - 100))
        dash = Dashboard(self, self.home)
        self.assertFalse(b'id="empty"' in dash.get("/")[1], "the page shows the empty state")
        api = dash.api()
        self.assertEqual((api["fleet"], api["queue"]["ok"]), ("live", False))

    def test_an_installed_fleet_file_with_no_job_yet_shows_the_floor_under_one_note(self):
        live = self.home / ".config/compute"
        live.mkdir(parents=True)
        for name, text in (("system.json", '{"version": 1, "hosts": {"box": {"ssh": "box.invalid"}}}'),
                           ("routing.json", (ROOT / "config/routing.example.json").read_text())):
            with self.subTest(name=name):
                (live / name).write_text(text)
                dash = Dashboard(self, self.home)
                page = dash.get("/")[1].decode()
                self.assertNotIn('id="empty"', page)
                self.assertIn('<p class="fleet">Empty fleet: Heavy has logged no job on this machine yet (the demos '
                              'and local-only runs are not logged). Sample fleet: <code>%s</code></p>' % SAMPLE, page)
                self.assertEqual(dash.api()["fleet"], "new")
                self.assertEqual(dash.stop().splitlines()[1:], [
                    "Empty fleet: Heavy has logged no job on this machine yet (the demos and local-only runs are not "
                    "logged).", "Sample fleet: " + SAMPLE])
                (live / name).unlink()


class SampleIsolation(Home):
    MARKER = "marker-of-the-local-state"
    ROUTES = ("/", "/index.html", "/factory/api", "/factory/river", "/factory/river?before=%d&span=14400",
              "/machines", "/machines/", "/machines/api", "/api", "/replay/next", "/healthz", "/favicon.png",
              "/favicon.svg")

    def setUp(self):
        super().setUp()
        live = self.home / ".config/compute"
        live.mkdir(parents=True)
        site = json.loads((ROOT / "config/site.example.json").read_text())
        site["names"] = {"app": self.MARKER, "linux1": self.MARKER + "-host"}
        (live / "site.json").write_text(json.dumps(site))
        (live / "routing.json").write_text((ROOT / "config/routing.example.json").read_text())
        now = time.time()
        self.write_jobs(*(job_row("%s-%d" % (self.MARKER, n), now - 60 * n, cmd="make " + self.MARKER,
                                  task=self.MARKER) for n in range(1, 30)))
        (self.home / ".local/share/ciq").mkdir(parents=True)

    def test_the_sample_serves_no_byte_of_the_local_state(self):
        dash = Dashboard(self, self.home, "--sample")
        bodies = {route: dash.get(route % time.time() if "%d" in route else route) for route in self.ROUTES}
        for route, (status, body) in bodies.items():
            self.assertFalse(self.MARKER.encode() in body, "the marker is in " + route)
        self.assertEqual({route: bodies[route][0] for route in ("/", "/factory/api", "/factory/river", "/machines/")},
                         dict.fromkeys(("/", "/factory/api", "/factory/river", "/machines/"), 200))
        self.assertEqual(json.loads(bodies["/factory/river"][1])["runs"], [])
        self.assertIn(b"Not part of the sample", bodies["/machines/"][1])
        self.assertEqual(json.loads(bodies["/factory/api"][1])["fleet"], "sample")
        dash.stop()
        trail = dash.trail.read_text().splitlines()
        self.assertIn("open " + str(ROOT / "examples/demo/dashboard-replay.json"), trail)
        own = re.compile(r"/config/(site|routing|system)\.json$")
        self.assertEqual([line for line in trail if line.startswith(("connect ", "run ")) or str(self.home) in line
                          or own.search(line)], [])


class Rotation(Home):
    def test_a_rotated_job_log_keeps_the_page_live(self):
        self.write_jobs(job_row("a", time.time() - 100))
        dash = Dashboard(self, self.home)
        self.assertFalse(b'id="empty"' in dash.get("/")[1], "the page shows the empty state")
        log_rotation.rotate(str(self.jobs), 0)
        self.assertFalse(self.jobs.exists())
        self.assertFalse(b'id="empty"' in dash.get("/")[1], "the page shows the empty state after the rotation")
        self.assertEqual(dash.api()["fleet"], "live")


if __name__ == "__main__":
    unittest.main()
