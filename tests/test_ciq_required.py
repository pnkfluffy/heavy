"""CIQ_REQUIRED. On a second caller host the queue's order is required: a pass
without it keeps no candidate and no lease provider is used (fail closed). The Laptop default stays fail open.

This file is in tests/ and not in router/: deploy.py refuses a new file in a managed section after enrollment.
"""
import json
import os
import shutil
import subprocess
import tempfile
import sys
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))
import heavy  # noqa: E402
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


DEMO_SYSTEM = os.path.join(ROOT, "examples", "demo", "system.json")
WHERE = """
import pwd, subprocess, sys
class P(object):
    pw_dir = %r
    pw_name = "demo"
pwd.getpwuid = lambda uid: P
sys.platform = "linux"
sys.path.insert(0, %r)
sys.argv = ["heavy", "where", "--", "true"]
import heavy
from unittest.mock import patch
probe = {"tools": [], "ncpu": 2, "load": [0, 0, 0], "mem_free_pct": 80, "mem_used_pct": 20, "cpu_busy": 0,
         "platform": "linux", "running": []}
healthy = ("synthetic 419430400 209715200 209715200 50%% /\\nSWAP total = 0.00M  used = 0.00M  free = 0.00M\\n"
           "PRESSURE 1\\nSwapins: 0.\\nSwapouts: 0.\\n")
def here(self, command, timeout=20, **kw):
    if command.startswith("/bin/df -Pk ~"):  # the disk and memory probe: 200 GB free, no swap or pressure
        return subprocess.CompletedProcess(command, 0, healthy, "")
    return subprocess.run(["/bin/sh", "-c", command], capture_output=True, text=True, timeout=timeout)
with patch.object(heavy.SSHBackend, "probe", return_value=probe), patch.object(heavy.SSHBackend, "_ssh", here):
    raise SystemExit(heavy.main())
"""


def demo_folder(folder, routing):
    """folder/routing.json = routing beside a copy of the demo system file; returns its path."""
    shutil.copy(DEMO_SYSTEM, os.path.join(folder, "system.json"))
    path = os.path.join(folder, "routing.json")
    with open(path, "w") as stream:
        json.dump(routing, stream)
    return path


def where_on_demo(local_fallback):
    with tempfile.TemporaryDirectory() as home:
        routing = demo_folder(home, {"version": 1, "local_fallback": local_fallback})
        wrapper = os.path.join(home, "where.py")
        with open(wrapper, "w") as stream:
            stream.write(WHERE % (home, os.path.join(ROOT, "router")))
        env = {k: v for k, v in os.environ.items() if not k.startswith("CIQ_")}
        env.update(COMPUTE_ROUTING_CONFIG=routing, HEAVY_QUIET="0")
        run = subprocess.run([sys.executable, wrapper], capture_output=True, text=True, timeout=240, env=env, cwd=ROOT)
        return run.returncode, run.stdout, run.stderr


class FakeClient(object):
    def __init__(self, reply=None, raises=False):
        self.reply, self.raises = reply, raises

    def report(self, *args, **kw):
        if self.raises:
            raise OSError("socket")
        return self.reply

    def deny_reason(self, name):
        return "queue: an earlier job goes first"

    API = 2

    def overflow_reason(self):
        return "queue: minis not full"


class CiqRequired(unittest.TestCase):
    def setUp(self):
        self.real_note = heavy.queue_note
        self.data = tempfile.mkdtemp(prefix="ciq-required-")
        self.addCleanup(shutil.rmtree, self.data, True)
        for p in (mock.patch.dict(os.environ, {}, clear=False), mock.patch.object(heavy, "_GATE_JOB", heavy.job_record.Job({"job": "j1"})),
                  mock.patch.object(heavy, "queue_note", lambda *a, **k: None)):
            p.start()
            self.addCleanup(p.stop)
        os.environ.pop("CIQ_REQUIRED", None)

    def run_pass(self, client, cfg):
        candidates = [(0.5, T("{mini2}")), (0.4, T("{mini3}")), (0.3, heavy.LOCAL_HOST)]
        reasons = {}
        with mock.patch.object(heavy, "ciq_client", client):
            heavy.ciq_pass("compute", None, False, None, 0.0, (2, 1), candidates, reasons, {}, [], {}, cfg=cfg)
        return candidates, reasons

    def test_default_is_fail_open(self):
        self.assertFalse(heavy.ciq_required({}))
        candidates, _ = self.run_pass(FakeClient(reply=None), {})
        self.assertEqual([n for _, n in candidates], [T("{mini2}"), T("{mini3}"), heavy.LOCAL_HOST])
        candidates, _ = self.run_pass(None, {})
        self.assertEqual(len(candidates), 3)

    def test_env_and_config(self):
        self.assertTrue(heavy.ciq_required({"ciq_required": True}))
        os.environ["CIQ_REQUIRED"] = "1"
        self.assertTrue(heavy.ciq_required({}))
        os.environ["CIQ_REQUIRED"] = "0"
        self.assertFalse(heavy.ciq_required({"ciq_required": True}))

    def test_required_without_socket_keeps_no_candidate(self):
        os.environ["CIQ_REQUIRED"] = "1"
        candidates, reasons = self.run_pass(FakeClient(reply=None), {})
        self.assertEqual(candidates, [])
        self.assertIn("CIQ_REQUIRED", reasons[T("{mini2}")])
        self.assertIn(heavy.LOCAL_HOST, reasons)
        self.assertIn("queue did not answer this pass", heavy._GATE_JOB["ciq_closed"])
        self.assertNotIn("no queue socket", heavy._GATE_JOB["ciq_closed"])

    def test_no_answer_names_the_pass_on_stderr_only(self):
        """callers on linux1 read "no queue socket" as a queue outage and asked whether to
        resend. The words say what is true: one pass had no answer; the job keeps waiting."""
        import io
        from contextlib import redirect_stderr, redirect_stdout
        os.environ["CIQ_REQUIRED"] = "1"
        client = FakeClient(reply=None)
        client.last_miss = lambda: {"why": "no answer in 2s", "s": 2.0, "at": 0}
        heavy.__dict__.pop("_CIQ_CLOSED_NOTE", None)
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.object(heavy, "queue_note", self.real_note), mock.patch.object(heavy, "QUIET", False), \
                mock.patch.object(heavy, "DATA", self.data), redirect_stdout(out), redirect_stderr(err):
            candidates, reasons = self.run_pass(client, {})
        self.assertEqual(candidates, [])
        want = "queue did not answer this pass (no answer in 2s, 2.0 s); the job keeps waiting, do not resend"
        self.assertEqual(heavy._GATE_JOB["ciq_closed"], "queue required (CIQ_REQUIRED): " + want)
        self.assertIn("[heavy] " + want, err.getvalue())
        self.assertEqual(out.getvalue(), "")

    def test_required_without_client_module(self):
        candidates, _ = self.run_pass(None, {"ciq_required": True})
        self.assertEqual(candidates, [])
        self.assertIn("not installed", heavy._GATE_JOB["ciq_closed"])

    def test_required_with_client_mode(self):
        candidates, _ = self.run_pass(FakeClient(reply={"ok": True, "mode": "client"}), {"ciq_required": True})
        self.assertEqual(candidates, [])

    def test_required_with_error(self):
        candidates, _ = self.run_pass(FakeClient(raises=True), {"ciq_required": True})
        self.assertEqual(candidates, [])

    def test_first_unanswered_fleet_batch_pass_keeps_the_caller_waiting(self):
        heavy._GATE_JOB["merge_batch"] = {"project": "shop", "id": "batch-1"}
        cfg = {"machines": {T("{mini2}"): {}, T("{mini3}"): {}}}
        self.assertEqual(self.run_pass(FakeClient(), cfg)[0], [])
        standalone = dict(cfg, _queue_optional=True)
        self.assertEqual(len(self.run_pass(FakeClient(), standalone)[0]), 3)

    def test_merge_batch_hold_blocks_pro_until_queue_allows_it(self):
        heavy._GATE_JOB["merge_batch"] = {"project": "shop", "id": "batch-1", "recovery": False}
        held = FakeClient(reply={"mode": "order", "turn": [], "merge_batch_managed": True,
                                 "merge_batch_hold": "waiting for another project"})
        with mock.patch.object(held, "report", wraps=held.report) as report:
            candidates, reasons = self.run_pass(held, {})
        self.assertEqual(candidates, [])
        self.assertEqual(reasons[heavy.LOCAL_HOST], "waiting for another project")
        self.assertTrue(report.call_args.args[0]["merge_batch_local"])
        self.assertIs(report.call_args.args[0]["take_refusal"], True, "heavy says it honours a refused take")
        self.assertEqual(self.run_pass(FakeClient(reply=None), {})[0], [])

        released = FakeClient(reply={"mode": "order", "turn": [], "merge_batch_managed": True})
        self.assertEqual(self.run_pass(released, {})[0], [(0.3, heavy.LOCAL_HOST)])
        disabled = FakeClient(reply={"mode": "order", "turn": []})
        self.assertEqual(self.run_pass(disabled, {})[0], [(0.3, heavy.LOCAL_HOST)])
        self.assertEqual(len(self.run_pass(FakeClient(reply=None), {})[0]), 3)

    def test_a_refused_take_of_a_local_merge_batch_start_registers_nothing(self):
        pc = {"enabled": True, "max_jobs": {"quick": 2}, "max_swap_pages_per_min": 100, "mem_gb": {"quick": 1},
              "max_overflow_total": 2, "mem_settle_s": 30, "min_avail_gb_after": 1}
        fine = dict(pro_cfg=lambda cfg: pc, local_placement_block=lambda *a: None, pro_gc_before_placement=lambda cfg: None,
                    pro_swap_rate=lambda: (0, 60), pro_free_gb=lambda: 100, pro_gc_floor_gb=lambda cfg: 1,
                    suite_gate=lambda *a: (True, ""), measured_pro=lambda cfg: (1, 1), pro_running=lambda: [],
                    pro_mem_avail_gb=lambda: (64, 50), disk_gate=lambda *a, **k: (True, "disk ok"),
                    LOCAL_RUN=self.data, PRO_BASE=self.data)
        heavy._GATE_JOB.update(merge_batch={"project": "shop", "id": "batch-1"}, merge_batch_managed=True)
        for answer, started in ((False, False), (None, True), (True, True)):
            with self.subTest(answer=answer):
                lr = os.path.join(self.data, "job.json")
                take = mock.Mock(return_value=answer)
                with mock.patch.multiple(heavy, ciq_client=mock.Mock(take=take), **fine), \
                        mock.patch.object(heavy, "say") as said:
                    ok, why = heavy.pro_admit("quick", {}, (), lr, {})
                take.assert_called_once_with(heavy.LOCAL_HOST, provider=None)
                self.assertEqual((ok, os.path.exists(lr)), (started, started), why)
                self.assertEqual(said.call_count, 0 if started else 1)
                if os.path.exists(lr):
                    os.unlink(lr)
        heavy._GATE_JOB["merge_batch_managed"] = False
        take = mock.Mock(return_value=False)
        with mock.patch.multiple(heavy, ciq_client=mock.Mock(take=take), **fine):
            self.assertTrue(heavy.pro_admit("quick", {}, (), os.path.join(self.data, "plain.json"), {})[0])
        take.assert_not_called()

    def test_required_with_order_keeps_the_turn(self):
        reply = {"ok": True, "mode": "order", "turn": [T("{mini3}")]}
        candidates, reasons = self.run_pass(FakeClient(reply=reply), {"ciq_required": True})
        self.assertEqual([n for _, n in candidates], [T("{mini3}"), heavy.LOCAL_HOST])
        self.assertNotIn("ciq_closed", heavy._GATE_JOB)
        self.assertEqual(reasons[T("{mini2}")], "queue: an earlier job goes first")

    def test_lease_overflow_reason_names_the_queue_state(self):
        with mock.patch.object(heavy, "ciq_client", None):
            self.assertIn("CIQ_REQUIRED", heavy.ciq_overflow_reason())
        with mock.patch.object(heavy, "ciq_client", FakeClient()):
            self.assertEqual(heavy.ciq_overflow_reason(), "queue: minis not full")


class QueueOptional(unittest.TestCase):
    CFG = {"machines": {T("{mini2}"): {}, T("{mini3}"): {}}, "_queue_optional": True}

    def setUp(self):
        for p in (mock.patch.object(heavy, "_GATE_JOB", heavy.job_record.Job({"job": "j1"})), mock.patch.object(heavy, "queue_note", lambda *a, **k: None)):
            p.start()
            self.addCleanup(p.stop)

    def run_pass(self, client, cfg):
        candidates = [(0.5, T("{mini2}")), (0.4, T("{mini3}"))]
        reasons = {}
        with mock.patch.object(heavy, "ciq_client", client), mock.patch.dict(os.environ, {"CIQ_REQUIRED": ""}):
            heavy.ciq_pass("compute", None, False, None, 0.0, (2, 1), candidates, reasons, {}, [], {}, cfg=cfg)
        return [name for _, name in candidates], reasons

    def test_no_order_keeps_the_machines(self):
        for client in (None, FakeClient(reply=None), FakeClient(raises=True), FakeClient(reply={"mode": "shadow"})):
            self.assertEqual(self.run_pass(client, self.CFG)[0], [T("{mini2}"), T("{mini3}")])

    def test_an_order_still_decides(self):
        names, reasons = self.run_pass(FakeClient(reply={"mode": "order", "turn": [T("{mini3}")], "placement": True}),
                                       self.CFG)
        self.assertEqual(names, [T("{mini3}")])
        self.assertEqual(reasons[T("{mini2}")], "queue: an earlier job goes first")

    def test_fenced_fleet_names_the_queue_and_the_fix(self):
        names, reasons = self.run_pass(None, dict(self.CFG, _queue_optional=False))
        self.assertEqual(names, [])
        self.assertIn("ciq required by local_fallback false", reasons[T("{mini2}")])
        self.assertIn("the ciq client is not installed", reasons[T("{mini2}")])

    def test_ciq_required_beats_local_fallback(self):
        self.assertEqual(self.run_pass(None, dict(self.CFG, ciq_required=True))[0], [])


class LocalFallbackStrict(unittest.TestCase):
    CASES = ((None, False), ("false", False), ("true", False), (1, False), (False, False), (True, True))

    def load(self, value):
        """heavy's config of a routing file as written, without a system file beside it to fill local_fallback: the
        demo's effective routing with local_fallback replaced by value (None: absent)."""
        with tempfile.TemporaryDirectory() as demo, tempfile.TemporaryDirectory() as folder:
            cfg = heavy.site_config.system().read_routing(demo_folder(demo, {"version": 1}))
            cfg.pop("local_fallback")
            if value is not None:
                cfg["local_fallback"] = value
            path = os.path.join(folder, "routing.json")
            with open(path, "w") as stream:
                json.dump(cfg, stream)
            with mock.patch.object(heavy, "site_routing_path", return_value=path), \
                    mock.patch.object(heavy.sys, "platform", "darwin"):
                return cfg, heavy.load_cfg()

    def test_only_boolean_true_turns_it_on(self):
        for value, on in self.CASES:
            with self.subTest(value=value):
                _, cfg = self.load(value)
                self.assertIs(heavy.local_fallback_on(cfg), on)
                self.assertIs(cfg["_queue_optional"], on)

    def test_a_missing_or_string_value_keeps_the_hosts_fenced(self):
        for value in (None, "false"):
            with self.subTest(value=value), mock.patch.object(heavy, "_GATE_JOB", heavy.job_record.Job({"job": "j1"})), \
                    mock.patch.object(heavy, "ciq_client", None), mock.patch.object(heavy, "queue_note", lambda *a, **k: None):
                _, cfg = self.load(value)
                candidates, reasons = [(0.5, "demo-linux")], {}
                heavy.ciq_pass("compute", None, False, None, 0.0, (2, 1), candidates, reasons, {}, [], {}, cfg=cfg)
                self.assertEqual(candidates, [])
                self.assertIn("ciq required by local_fallback false", reasons["demo-linux"])

class CleanInstall(unittest.TestCase):

    def test_demo_scripts_pass(self):
        for script, last in (("run.sh", "gate passed"), ("batch.sh", "batch passed")):
            run = subprocess.run(["/bin/sh", os.path.join(ROOT, "examples", "demo", script)], capture_output=True,
                                 text=True, timeout=240)
            self.assertEqual(run.returncode, 0, run.stdout[-2000:] + run.stderr[-2000:])
            self.assertIn(last, run.stdout)

    @unittest.skipUnless(sys.platform.startswith("linux"), "examples/demo/system.json declares localhost as os linux")
    def test_demo_routing_places_on_its_host_without_ciq(self):
        code, out, err = where_on_demo(True)
        self.assertEqual(code, 0, out + err)
        self.assertTrue(out.splitlines()[-1].startswith("demo-linux ("), out + err)
        self.assertNotIn("ciq required", err)

    @unittest.skipUnless(sys.platform.startswith("linux"), "examples/demo/system.json declares localhost as os linux")
    def test_fenced_routing_refuses_and_says_why(self):
        code, out, err = where_on_demo(False)
        self.assertTrue(out.splitlines()[-1].startswith("queued ("), out + err)
        self.assertIn('refused host=demo-linux rule=other why="ciq required by local_fallback false: start ciq '
                      '(ciq.py serve; ciq.py mode order) or set local_fallback true for one caller; '
                      'the ciq client is not installed"', err)


if __name__ == "__main__":
    unittest.main()
