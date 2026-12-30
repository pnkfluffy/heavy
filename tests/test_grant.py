"""A Mac hold grants a short-lived pin. linux1 work always uses live placement."""
import io
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy
import headroom_runtime
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)

POOL = heavy.site_config.table("runner_pool")
RUNNER = T("./runner.sh generic {app} 64 heavy %sQJk4lY {linux1} %s 4608 5242880"
           % (POOL["container_prefix"], POOL["large_label"]))


class Grant(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        for name, value in (("DATA", self.tmp.name), ("GRANTS", os.path.join(self.tmp.name, "grants")),
                            ("LOCAL_RUN", os.path.join(self.tmp.name, "running")), ("QUIET", False)):
            p = mock.patch.object(heavy, name, value)
            p.start()
            self.addCleanup(p.stop)

    def quiet(self, fn, *args, **kw):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            value = fn(*args, **kw)
        return value, out.getvalue(), err.getvalue()

    def create(self, seconds=60, host=T("{mini2}")):
        row = {"cmd": RUNNER, "class": "compute", "peak_reservation_cpus": 8.0, "reservation_cpus": 8.0, "kind": "heavy"}
        return self.quiet(heavy.grant_create, host, 8.0, row, seconds, {}, spawn=False)

    def test_hold_registration_until_redeemed(self):
        token, out, err = self.create()
        self.assertEqual(out, "")                                      # stdout is a contract: nothing new there
        self.assertRegex(err, T(r"\[heavy\] grant token=g[0-9a-f]{{16}} host={mini2} cpus=8.0 expires_in=60"))
        # one round of the holder writes the registration that admission counts
        clock, seen = [time.time()], []
        # while the holder holds (its sleep), its registration is there; when it ends, the registration goes
        self.quiet(heavy.cmd_grant_hold, token, clock=lambda: clock[0], rounds=1,
                   sleep=lambda s: seen.extend(headroom_runtime.registrations(heavy.LOCAL_RUN)))
        self.assertEqual(headroom_runtime.registrations(heavy.LOCAL_RUN), [])
        rows = [r for r in seen if r.get("host") == T("{mini2}")]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["grant"], token)
        # the launch redeems it: the holder's registration ends at once, the host comes back as a strict pin
        heavy.io_state.write_json(os.path.join(heavy.LOCAL_RUN, "grant-%s.json" % token), rows[0])
        granted, out, err = self.quiet(heavy.grant_redeem, token)
        self.assertEqual(granted["host"], T("{mini2}"))
        self.assertEqual(out, "")
        self.assertIn(T("grant %s: host {mini2}") % token, err)
        self.assertEqual(headroom_runtime.registrations(heavy.LOCAL_RUN), [])
        # a second use is a normal placement, not a failure
        again, _, err = self.quiet(heavy.grant_redeem, token)
        self.assertIsNone(again)
        self.assertIn("unknown or already used; normal placement", err)

    def test_an_expired_grant_is_a_normal_placement_and_the_holder_ends(self):
        token, _, _ = self.create(seconds=1)
        clock = [time.time() + 5]
        self.quiet(heavy.cmd_grant_hold, token, clock=lambda: clock[0], sleep=lambda s: None)
        self.assertFalse(os.path.exists(heavy.grant_path(token)))     # the holder removed its expired grant
        self.assertEqual(headroom_runtime.registrations(heavy.LOCAL_RUN), [])
        token, _, _ = self.create(seconds=1)
        got, _, err = self.quiet(heavy.grant_redeem, token, clock=lambda: time.time() + 5)
        self.assertIsNone(got)
        self.assertIn("expired", err)

    def test_bounds_and_no_host(self):
        self.assertIsNone(self.create(host=None)[0])
        with mock.patch.dict(heavy._OUTSIDE, {"plug": heavy.outside.Plug("fake", "/nonexistent")}):   # an outside runner is no host to hold
            self.assertIsNone(self.create(host="fake")[0])
        self.assertIsNone(self.create(host=T("{linux1}"))[0])
        token, _, err = self.create(seconds=9999)
        with open(heavy.grant_path(token)) as stream:
            grant = json.load(stream)
        self.assertLessEqual(grant["expires"] - grant["created"], heavy.GRANT_MAX_S + 0.01)
        self.assertIsNone(heavy.grant_path("../etc/passwd"))

    def test_the_wiring(self):
        with open(os.path.join(ROOT, "router", "heavy.py")) as stream:
            source = stream.read()
        # the grant line is written after the result line, on stderr
        where = source.index('forced_host if strict_host else None)\n        if flags.hold is not None:\n            grant_create(')
        self.assertGreater(where, 0)
        self.assertIn('forced_host, strict_host = granted["host"], True', source)
        self.assertEqual(heavy.heavy_cli.parse_command(["__grant-hold", "g1"]).kind, "tool")
        self.assertEqual(heavy.heavy_cli.parse_command(["__grant-hold", "g1", "x"]).kind, "job")


if __name__ == "__main__":
    unittest.main()
