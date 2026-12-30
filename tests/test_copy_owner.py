"""each mini copy records the caller host that owns it (.heavy/owner_host).
cleanup.py judges "source worktree gone" only for copies that its own host owns; a copy with no tag belongs to the
laptop. A copy with a running job is never deleted.

This file is in tests/ and not in router/: deploy.py refuses a new file in a managed section after enrollment.
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy  # noqa: E402
import cleanup  # noqa: E402
import os as _os, sys as _sys  # noqa: E401
_sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__)))
import installed_runner  # noqa: E402
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

RUNNER = os.path.join(ROOT, "router", "remote", "cr_remote.py")
CALLERS = {"callers": {"hosts": {T("{laptop}"): {"hostnames": [T("{laptop}")]},
                                 T("{linux1}"): {"hostnames": [T("{altbox}"), T("{linux1}")]}}}}


class CallerName(unittest.TestCase):
    def setUp(self):
        p = mock.patch.dict(os.environ, {}, clear=False)
        p.start()
        self.addCleanup(p.stop)
        os.environ.pop("COMPUTE_CALLER", None)

    def test_env_wins(self):
        os.environ["COMPUTE_CALLER"] = T("{linux1}")
        with mock.patch.object(heavy.socket, "gethostname", return_value=T("{laptop}.local")):
            self.assertEqual(heavy.caller_name(CALLERS), T("{linux1}"))

    def test_hostname_match(self):
        with mock.patch.object(heavy.socket, "gethostname", return_value=T("{altbox}")), \
                mock.patch.object(heavy.sys, "platform", "linux"):
            self.assertEqual(heavy.caller_name(CALLERS), T("{linux1}"))
        with mock.patch.object(heavy.socket, "gethostname", return_value=T("{laptop}.local")):
            self.assertEqual(heavy.caller_name(CALLERS), T("{laptop}"))

    def test_default_without_config(self):
        with mock.patch.object(heavy.socket, "gethostname", return_value="Some-Mac.local"), \
                mock.patch.object(heavy.sys, "platform", "darwin"):
            self.assertEqual(heavy.caller_name({}), heavy.LEGACY_OWNER)
        # a Linux host that is not listed is never taken for the laptop
        with mock.patch.object(heavy.socket, "gethostname", return_value="other-box.lan"), \
                mock.patch.object(heavy.sys, "platform", "linux"):
            self.assertEqual(heavy.caller_name({}), "other-box")


class GoneCopies(unittest.TestCase):
    NAMES = {"mine": ("/mac/wt/a", T("{laptop}")), "legacy": ("/mac/wt/b", ""),
             "theirs": ("/home/ci/wt/c", T("{linux1}")), "live": ("/mac/wt/d", T("{laptop}"))}

    def isdir(self, path):
        return path == "/mac/wt/d"

    def test_laptop_judges_its_own_and_untagged_copies(self):
        gone, sources, owners, foreign = cleanup.gone_copies(self.NAMES, {}, T("{laptop}"), self.isdir)
        self.assertEqual(sorted(gone), ["legacy", "mine"])
        self.assertEqual(owners["legacy"], T("{laptop}"))
        self.assertEqual(owners["theirs"], T("{linux1}"))
        self.assertEqual(foreign, 1)

    def test_second_host_judges_only_its_own(self):
        gone, _, _, foreign = cleanup.gone_copies(self.NAMES, {}, T("{linux1}"), self.isdir)
        self.assertEqual(gone, ["theirs"])
        self.assertEqual(foreign, 2)

    def test_source_from_job_log_for_old_copies(self):
        gone, sources, _, _ = cleanup.gone_copies({"old": ("", "")}, {"old": "/mac/wt/x"}, T("{laptop}"), self.isdir)
        self.assertEqual(gone, ["old"])
        self.assertEqual(sources["old"], "/mac/wt/x")

    def test_clean_host_sends_owner_and_reports_owners(self):
        be = mock.Mock(base="/b", host="h", runner_path="/b/bin/cr_remote.py")
        be.remote_command = lambda action: "/usr/bin/python3 /b/bin/cr_remote.py " + action
        be.probe.return_value = {"tools": []}
        be.ssh_base.return_value = ["ssh"]
        sent = {}

        def run(argv, input=None, **kw):
            sent["req"] = json.loads(input)
            return mock.Mock(returncode=0, stdout=json.dumps({"deleted": [], "df_free_gb_before": 1, "df_free_gb_after": 1}), stderr="")
        cfg = {"machines": {T("{mini2}"): {"roles": []}}}
        with mock.patch.object(heavy, "backend_for", return_value=be), \
                mock.patch.object(cleanup, "remote_names", return_value=self.NAMES), \
                mock.patch.object(cleanup, "extra_pass", return_value={}), \
                mock.patch.object(cleanup.os.path, "isdir", side_effect=lambda path, real=os.path.isdir: (
                    self.isdir(path) if path.startswith("/mac/") else real(path))), \
                mock.patch.object(heavy, "caller_name", return_value=T("{linux1}")), \
                mock.patch.object(cleanup.subprocess, "run", side_effect=run):
            res = cleanup.clean_host(T("{mini2}"), cfg, True, {}, set(), {})
        self.assertEqual(sent["req"]["owner"], T("{linux1}"))
        self.assertEqual(sent["req"]["gone"], ["theirs"])
        self.assertEqual(res["owners"]["legacy"], T("{laptop}"))
        self.assertEqual(res["caller"], T("{linux1}"))
        self.assertEqual(res["foreign_gone_skipped"], 2)


class RemoteCleanup(unittest.TestCase):
    """cr_remote.py cleanup on a fake mini folder: the mini side checks the owner too (defence in depth)."""

    def setUp(self):
        self.folder = tempfile.mkdtemp(prefix="owner-test-")
        self.addCleanup(shutil.rmtree, self.folder, True)
        self.base = os.path.join(self.folder, "base")
        os.makedirs(os.path.join(self.base, "bin"))
        installed_runner.install(os.path.join(self.base, "bin", "cr_remote.py"))
        for name, owner in (("mine", T("{linux1}")), ("legacy", None), ("theirs", T("{laptop}")), ("busy", T("{linux1}"))):
            meta = os.path.join(self.base, "wt", name, ".heavy")
            os.makedirs(meta)
            with open(os.path.join(meta, "source"), "w") as f:
                f.write("/gone/" + name)
            if owner:
                with open(os.path.join(meta, "owner_host"), "w") as f:
                    f.write(owner)
        # These cases test ownership, independent of the mandatory freshness floor.
        when = time.time() - 7200
        for directory, dirs, files in os.walk(os.path.join(self.base, "wt"), topdown=False):
            for name in files:
                os.utime(os.path.join(directory, name), (when, when))
            os.utime(directory, (when, when))
        os.makedirs(os.path.join(self.base, "running"))
        with open(os.path.join(self.base, "running", "j1.json"), "w") as f:     # a live job on the "busy" copy
            json.dump({"pid": os.getpid(), "job": "j1", "wt_name": "busy"}, f)

    def run_cleanup(self, **req):
        req = dict({"gone": ["mine", "legacy", "theirs", "busy"], "idle_h": 1000, "min_free_gb": 0, "nm_idle_days": 1000,
                    "dry": False, "reap_orphans": False, "reap_e2e": False}, **req)
        r = subprocess.run([sys.executable, os.path.join(self.base, "bin", "cr_remote.py"), "cleanup"],
                           input=json.dumps(req), capture_output=True, text=True, timeout=120)
        self.assertEqual(r.returncode, 0, r.stderr)
        return json.loads(r.stdout.strip().splitlines()[-1])

    def left(self):
        return sorted(os.listdir(os.path.join(self.base, "wt")))

    def test_owner_request_deletes_only_owned_copies(self):
        out = self.run_cleanup(owner=T("{linux1}"))
        self.assertEqual(sorted(d["name"] for d in out["deleted"]), ["mine"])
        self.assertEqual(out["deleted"][0]["owner_host"], T("{linux1}"))
        self.assertIn("busy", out["kept_busy"])
        self.assertEqual(self.left(), ["busy", "legacy", "theirs"])

    def test_untagged_copies_belong_to_the_laptop(self):
        out = self.run_cleanup(owner=T("{laptop}"))
        self.assertEqual(sorted(d["name"] for d in out["deleted"]), ["legacy", "theirs"])
        self.assertEqual(self.left(), ["busy", "mine"])

    def test_old_caller_without_owner_keeps_old_rule_but_never_a_busy_copy(self):
        out = self.run_cleanup()
        self.assertEqual(sorted(d["name"] for d in out["deleted"]), ["legacy", "mine", "theirs"])
        self.assertEqual(self.left(), ["busy"])


class SeedOwner(unittest.TestCase):
    """The seed clone copies the donor's .heavy folder; the new copy takes the asking host's tag, not the donor's."""

    def test_seed_script_writes_or_drops_the_tag(self):
        self.assertIn('h.get("owner_host")', heavy.SEED_PY)
        self.assertIn('os.unlink(os.path.join(tmp, ".heavy", "owner_host"))', heavy.SEED_PY)


class HeaderOwner(unittest.TestCase):
    def test_run_header_carries_owner(self):
        with open(os.path.join(ROOT, "router", "heavy.py")) as f:
            src = f.read()
        self.assertIn('"owner_host": caller_name(cfg)', src)
        with open(RUNNER) as f:
            runner = f.read()
        self.assertIn('".heavy", "owner_host"', runner)


class MiniWatchClock(unittest.TestCase):
    def test_alert_time_uses_the_site_zone_else_the_local_zone(self):
        import mini_watch
        with mock.patch.object(mini_watch.site_config, "get", return_value="UTC"):
            self.assertEqual(mini_watch.clock(0), "00:00 UTC")
        with mock.patch.object(mini_watch.site_config, "get", return_value=None), \
                mock.patch.dict(os.environ, {"TZ": "UTC"}):
            time.tzset()
            try:
                self.assertEqual(mini_watch.clock(3600), "01:00 UTC")
            finally:
                os.environ.pop("TZ", None)
        time.tzset()


if __name__ == "__main__":
    unittest.main()
