"""Per-job copies (APFS clones on macOS).

Test per-repository settings, copy names, reaping and router integration.
"""
import contextlib
import fcntl
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router", "remote"))
sys.path.insert(0, os.path.join(ROOT, "router"))
import cr_remote as r
import sys as _s, pathlib as _p; _s.path.append(str(next(d / "router" for d in _p.Path(__file__).resolve().parents if (d / "router" / "site_names.py").is_file()))); from site_names import T  # noqa: E402,E702  (real names: the site file's names)


def read(path):
    with open(path) as stream:
        return stream.read()


class Rule(unittest.TestCase):
    def test_off_unless_sent_and_on_macos(self):
        self.assertFalse(r.overlay_rule()["enabled"])
        self.assertFalse(r.overlay_rule({"overlay": None})["enabled"])
        self.assertFalse(r.overlay_rule({"overlay": {"enabled": "yes"}})["enabled"])
        with mock.patch.object(r.sys, "platform", "darwin"):
            rule = r.overlay_rule({"overlay": {"enabled": True, "trees_cap_gb": 5, "tree_idle_h": "x"}})
        self.assertTrue(rule["enabled"])
        self.assertEqual((rule["trees_cap_gb"], rule["tree_idle_h"]), (5.0, r.OVERLAY_DEFAULTS["tree_idle_h"]))
        for platform in ("linux", "freebsd"):
            with mock.patch.object(r.sys, "platform", platform):
                self.assertFalse(r.overlay_rule({"overlay": {"enabled": True}})["enabled"])

    def test_names(self):
        self.assertTrue(r.overlay_copy_name("ovl-20000101000000-0002"))
        self.assertFalse(r.overlay_copy_name("example-app-abcd1234ef"))
        self.assertFalse(r.overlay_copy_name("ovl-../x"))


class Paths(unittest.TestCase):
    def test_mountinfo_unescapes_and_finds_lowers(self):
        text = ("36 25 0:32 / /base/wt/ovl-J1 rw,relatime shared:1 - overlay overlay rw,lowerdir=/base/trees/k/aa,"
                "upperdir=/base/ovl/ovl-J1/upper,workdir=/base/ovl/ovl-J1/work,xino=on\n"
                "37 36 0:33 / /base/wt/ovl-J1/node_modules rw - overlay overlay rw,lowerdir=/base/nmcache/h1/node_modules,"
                "upperdir=/u,workdir=/w\n"
                "38 25 0:34 / /mnt/with\\040space rw - ext4 /dev/x rw\n")
        with mock.patch("builtins.open", mock.mock_open(read_data=text)):
            info = r.mountinfo()
        self.assertEqual(info[2][0], "/mnt/with space")
        with mock.patch.object(r, "mountinfo", lambda: info), mock.patch.object(r.os.path, "realpath", lambda p: p):
            self.assertEqual(r.mounts_under("/base/wt/ovl-J1"), ["/base/wt/ovl-J1/node_modules", "/base/wt/ovl-J1"])
            self.assertTrue(r.lower_in_use("/base/nmcache/h1"))
            self.assertTrue(r.lower_in_use("/base/trees/k/aa"))
            self.assertFalse(r.lower_in_use("/base/trees/k/bb"))

    def test_unsafe_paths_are_refused(self):
        with mock.patch.object(r, "BASE", "/base"), mock.patch.object(r.os.path, "realpath", lambda p: p), \
                mock.patch.object(r.os.path, "abspath", lambda p: p):
            r.overlay_path_ok("/base/ovl/x/upper")
            for bad in ("/elsewhere/x", "/base/a,b", "/base/a:b"):
                with self.assertRaises(r.OverlayError):
                    r.overlay_path_ok(bad)


class Reaper(unittest.TestCase):
    def setUp(self):
        self.base = tempfile.mkdtemp(prefix="ovl-fixture-")
        self.addCleanup(lambda: __import__("shutil").rmtree(self.base, ignore_errors=True))
        for name in ("wt", "ovl", "owners", "trees"):
            os.makedirs(os.path.join(self.base, name))
        self.released = []
        for patch in (mock.patch.object(r, "BASE", self.base),
                      mock.patch.object(r, "OVERLAY_DIR", os.path.join(self.base, "ovl")),
                      mock.patch.object(r, "OVERLAY_LOG", os.path.join(self.base, "overlay.jsonl")),
                      mock.patch.object(r, "TREES_DIR", os.path.join(self.base, "trees")),
                      mock.patch.object(r, "storage_path", lambda job: os.path.join(self.base, "owners", job + ".json")),
                      mock.patch.object(r, "running_jobs", lambda prune=True: [{"job": "RUN", "wt_name": "ovl-RUN"}]),
                      mock.patch.object(r, "overlay_release", lambda name, why, dry=False: self.released.append(name) or {"copy": name}),
                      mock.patch.object(r, "lower_in_use", lambda path: path.endswith("busy" * 10)),
                      mock.patch.object(r, "mountinfo", lambda: [])):
            patch.start()
            self.addCleanup(patch.stop)

    def copy(self, job, record=None, age=0):
        path = os.path.join(self.base, "wt", "ovl-" + job)
        os.makedirs(path)
        os.makedirs(os.path.join(self.base, "ovl", "ovl-" + job))
        then = time.time() - age
        os.utime(os.path.join(self.base, "ovl", "ovl-" + job), (then, then))
        if record is not None:
            with open(os.path.join(self.base, "owners", job + ".json"), "w") as stream:
                json.dump(record, stream)

    def test_release_decisions(self):
        now = time.time()
        self.copy("RUN", {"state": "running"})
        self.copy("SAVED", {"outputs_saved": True})
        self.copy("ENDED", {"finished_at": now - 3600})
        self.copy("FRESH", {"finished_at": now - 10})
        self.copy("NOREC_OLD", None, age=7200)
        self.copy("NOREC_NEW", None, age=10)
        self.copy("CANCELLED", {"state": "cancelled"}, age=120)
        out = r.reap_overlays(set(), now=now)
        self.assertEqual(sorted(self.released), ["ovl-CANCELLED", "ovl-ENDED", "ovl-NOREC_OLD", "ovl-SAVED"])
        self.assertEqual(len(out["released"]), 4)

    def test_finish_and_sweep_keep_active_or_uncollected_copies(self):
        now = time.time()
        self.copy("ACTIVE", {"state": "running", "outputs_saved": True})
        self.copy("WAIT", {"state": "finished", "copy_outputs_pending": True,
                           "finished_at": now - 3600})
        self.copy("DONE", {"state": "finished", "copy_outputs_pending": False,
                           "finished_at": now})
        self.copy("LOCKED", {"state": "finished", "outputs_saved": True})
        with mock.patch.object(r, "copy_in_use", side_effect=lambda path: path.endswith("ovl-LOCKED")), \
                mock.patch.object(r, "copy_has_process", return_value=False):
            for job in ("ACTIVE", "WAIT", "DONE", "LOCKED"):
                r.overlay_release_for_record({"job": job, "wt_name": "ovl-" + job}, "job finished")
            r.reap_overlays(set(), now=now, trim_trees=False)
        self.assertEqual(self.released, ["ovl-DONE"])

    def test_router_trash_ages_and_protects_open_paths(self):
        now = time.time()
        for name, age in (("trash/stale", 7200), ("trash/live", 7200), ("trash/new", 10),
                          ("tmp/trash-interrupted", 7200), ("tmp/unmanaged", 7200)):
            path = os.path.join(self.base, name)
            os.makedirs(path)
            os.utime(path, (now - age, now - age))
        with mock.patch.object(r, "copy_has_process", side_effect=lambda path: path.endswith("/live")):
            dry = r.reap_router_trash(3600, dry=True, now=now)
            self.assertTrue(os.path.isdir(os.path.join(self.base, "trash/stale")))
            apply = r.reap_router_trash(3600, now=now)
        self.assertEqual(dry["deleted"], apply["deleted"])
        self.assertEqual({row["name"] for row in apply["deleted"]}, {"trash/stale", "tmp/trash-interrupted"})
        self.assertTrue(os.path.isdir(os.path.join(self.base, "trash/live")))

    def test_mac_router_trash_expires_a_read_only_checkout(self):
        now = time.time()
        path = os.path.join(self.base, "tmp", "trash-interrupted")
        scripts = os.path.join(path, "qa-harness", "bin")
        os.makedirs(scripts)
        with open(os.path.join(scripts, "record.mjs"), "w"):
            pass
        os.chmod(scripts, 0o555)
        os.utime(path, (now - 7200, now - 7200))
        try:
            with mock.patch.object(r, "LINUX", False), mock.patch.object(r, "contains_mount", return_value=False), \
                    mock.patch.object(r, "lower_in_use", return_value=False), \
                    mock.patch.object(r, "copy_has_process", return_value=False):
                applied = r.reap_router_trash(3600, now=now)
            self.assertEqual([row["name"] for row in applied["deleted"]], ["tmp/trash-interrupted"])
            self.assertEqual(applied["errors"], [])
            self.assertFalse(os.path.exists(path))
        finally:
            if os.path.isdir(scripts):
                os.chmod(scripts, 0o755)

    def test_mac_sweep_retires_only_dead_abandoned_clone_stages(self):
        job = "20260101231740-ef76"
        stale = os.path.join(self.base, "wt", "ovl-" + job + ".part-1001")
        open_stage = os.path.join(self.base, "wt", "ovl-" + job + ".part-1002")
        now = time.time()
        for path in (stale, open_stage):
            os.mkdir(path)
            os.utime(path, (now - 7200, now - 7200))
        with mock.patch.object(r, "LINUX", False), mock.patch.object(r, "pid_alive", return_value=False), \
                mock.patch.object(r, "copy_claimed", return_value=False), \
                mock.patch.object(r, "contains_mount", return_value=False), \
                mock.patch.object(r, "copy_has_process", side_effect=lambda path: path == open_stage):
            dry = r.reap_overlays(set(), dry=True, now=now, trim_trees=False)
            self.assertTrue(os.path.isdir(stale))
            applied = r.reap_overlays(set(), now=now, trim_trees=False)
        self.assertEqual([row["copy"] for row in dry["released"]], [os.path.basename(stale)])
        self.assertEqual([row["copy"] for row in applied["released"]], [os.path.basename(stale)])
        self.assertFalse(os.path.exists(stale))
        self.assertTrue(os.path.exists(open_stage))

    def test_sweep_repairs_dead_runner_without_discarding_pending_outputs(self):
        self.copy("DEAD", {"job": "DEAD", "state": "running", "runner_pid": 91234,
                           "copy_outputs_pending": True})
        path = os.path.join(self.base, "owners", "DEAD.json")
        with mock.patch.object(r, "pid_alive", return_value=False), \
                mock.patch.object(r, "copy_has_process", return_value=False):
            r.reap_overlays(set(), dry=True, trim_trees=False)
            with open(path) as stream:
                self.assertEqual(json.load(stream)["state"], "running")
            r.reap_overlays(set(), trim_trees=False)
        with open(path) as stream:
            record = json.load(stream)
        self.assertEqual(record["state"], "finished")
        self.assertEqual(record["finish_reason"], "dead-runner")
        self.assertTrue(r.copy_collection_pending(record))
        self.assertEqual(self.released, [])

    def test_trees_idle_or_over_cap_are_removed_unless_mounted(self):
        now = time.time()
        for sha, age in (("a" * 40, 10 * 3600), ("b" * 40, 60), ("busy" * 10, 10 * 3600)):
            path = os.path.join(self.base, "trees", "k__r", sha)
            os.makedirs(path)
            with open(os.path.join(path, "f"), "w") as stream:
                stream.write("x")
            open(path + ".used", "w").close()
            os.utime(path + ".used", (now - age, now - age))
        out = r.reap_overlays(set(), now=now)
        self.assertEqual(out["trees_removed"], ["k__r/" + "a" * 40])
        self.assertTrue(os.path.isdir(os.path.join(self.base, "trees", "k__r", "busy" * 10)))


class Checkout(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory(prefix="ovl-checkout-")
        self.addCleanup(temp.cleanup)
        root = Path(temp.name).resolve()
        self.base = root / "runner"
        self.name = "ovl-20260101211533-c8ea"
        self.job = self.name[4:]
        self.key = "fixture__repo"
        stack = contextlib.ExitStack()
        self.addCleanup(stack.close)
        for attribute, value in {
            "BASE": str(self.base), "OVERLAY_DIR": str(self.base / "ovl"),
            "OVERLAY_LOG": str(self.base / "overlay.jsonl"), "TREES_DIR": str(self.base / "trees"), "LINUX": True,
            "running_jobs": lambda prune=True: [], "copy_has_process": lambda *args: False,
            "process_copy_paths": lambda *args, **kwargs: [],
            "root_helper": lambda args, **kwargs: self.fail("unexpected root helper operation %s" % args),
        }.items():
            stack.enter_context(mock.patch.object(r, attribute, value))
        r.ensure_dirs()
        self.mirror = r.git_seed_mirror(self.key)
        repo = root / "source"
        subprocess.run(["git", "init", "-q", str(repo)], check=True, capture_output=True)
        (repo / "file.txt").write_text("same commit\n")
        subprocess.run(["git", "-C", str(repo), "add", "file.txt"], check=True)
        subprocess.run(["git", "-C", str(repo), "-c", "user.name=Test", "-c", "user.email=t@localhost",
                        "-c", "commit.gpgsign=false", "commit", "-qm", "seed"], check=True)
        self.sha = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()
        subprocess.run(["git", "--git-dir=" + self.mirror, "fetch", "-q", str(repo),
                        self.sha + ":refs/heavy/" + self.sha], check=True, capture_output=True)
        r.save_storage(dict(job=self.job, wt_name=self.name, state="reserved"))

    def checkout(self, **fields):
        request = dict(action="checkout", key=self.key, sha=self.sha, wt_name=self.name, **fields)
        with mock.patch.object(r.sys, "stdin", io.StringIO(json.dumps(request))), contextlib.redirect_stdout(io.StringIO()) as out:
            r.cmd_git_seed()
        return json.loads(out.getvalue())

    def test_ordinary_checkout_keeps_the_shared_mirror_lock(self):
        with mock.patch.object(r, "mirror_lock_take", wraps=r.mirror_lock_take) as take:
            result = self.checkout()
        self.assertEqual(take.call_args.args[2], fcntl.LOCK_SH)
        self.assertNotIn("overlay", result)

    def test_overlay_request_on_linux_is_a_plain_copy(self):
        with mock.patch.object(r.sys, "platform", "linux"):
            result = self.checkout(overlay={"enabled": True})
        self.assertNotIn("overlay", result)
        self.assertEqual((self.base / "wt" / self.name / "file.txt").read_text(), "same commit\n")
        self.assertFalse((self.base / "ovl").exists() and os.listdir(self.base / "ovl"))


class Wiring(unittest.TestCase):
    def test_runner_hooks(self):
        source = read(r.__file__)
        for text in ('overlay_release_for_record(record, "outputs saved")',
                     'overlay_release_for_record(cancelled, "reservation cancelled")',
                     'guarded("overlays", "reap_overlays", lambda: reap_overlays(',
                     'if os.path.exists(cache) and LINUX and lower_in_use(cache):',
                     "if overlay_copy_name(name):\n            busy.add(name)"):
            self.assertIn(text, source)

    def test_cow_seed_request_only_for_linux_1_work_overlays(self):
        import heavy
        name = "ovl-20260101211533-c8ea"
        with mock.patch.object(heavy, "_GATE_JOB", heavy.job_record.Job({"named_lane": "work"})):
            self.assertTrue(heavy.SSHBackend.uses_cheap_seed(SimpleNamespace(name=heavy.AGENT_HOME_HOST), name))
            self.assertFalse(heavy.SSHBackend.uses_cheap_seed(SimpleNamespace(name=T("{mini3}")), name))
            self.assertFalse(heavy.SSHBackend.uses_cheap_seed(SimpleNamespace(name=heavy.AGENT_HOME_HOST), None))
        with mock.patch.object(heavy, "_GATE_JOB", heavy.job_record.Job({"named_lane": "gate"})):
            self.assertFalse(heavy.SSHBackend.uses_cheap_seed(SimpleNamespace(name=heavy.AGENT_HOME_HOST), name))


    def test_copy_in_receipt_adds_each_runner_phase_and_ignores_unknown_fields(self):
        import heavy
        backend = heavy.SSHBackend("fixture", {}, {})
        backend.add_copy_in_phases({"lock_wait_s": 4.0, "base_checkout_s": 0.25, "unknown": 9})
        backend.add_copy_in_phases({"lock_wait_s": 1.5, "overlay_mount_s": 0.1, "tree_proof_s": False})
        self.assertEqual(backend.copy_in_phases,
                         {"lock_wait_s": 5.5, "base_checkout_s": 0.25, "overlay_mount_s": 0.1})



if __name__ == "__main__":
    unittest.main()


@unittest.skipUnless(sys.platform == "darwin", "APFS clone")
class MacClone(unittest.TestCase):
    """On macOS a per-job copy is an APFS clone of the clean tree, removed with the job."""
    def test_clone_and_release(self):
        base = tempfile.mkdtemp(prefix="clone-fixture-")
        self.addCleanup(lambda: __import__("shutil").rmtree(base, ignore_errors=True))
        tree = os.path.join(base, "trees", "k__r", "a" * 40)
        os.makedirs(os.path.join(tree, "src"))
        with open(os.path.join(tree, "src", "x.js"), "w") as stream:
            stream.write("x")
        os.makedirs(os.path.join(base, "wt"))
        with mock.patch.object(r, "BASE", base), mock.patch.object(r, "TREES_DIR", os.path.join(base, "trees")), \
                mock.patch.object(r, "OVERLAY_DIR", os.path.join(base, "ovl")), \
                mock.patch.object(r, "OVERLAY_LOG", os.path.join(base, "overlay.jsonl")):
            r.clone_job_copy("ovl-J1", tree)
            dest = os.path.join(base, "wt", "ovl-J1")
            with open(os.path.join(dest, "src", "x.js")) as stream:
                self.assertEqual(stream.read(), "x")
            with open(os.path.join(dest, "src", "x.js"), "w") as stream:
                stream.write("changed by the job")
            with open(os.path.join(tree, "src", "x.js")) as stream:
                self.assertEqual(stream.read(), "x")              # the clean tree is not touched
            self.assertTrue(r.overlay_rule({"overlay": {"enabled": True}})["enabled"])
            r.overlay_release("ovl-J1", "test")
            self.assertFalse(os.path.exists(dest))
class LocalAgentCleanup(unittest.TestCase):
    def test_the_local_agents_runner_cleanup_is_its_own_job(self):
        import heavy
        # realpath is the identity below; on macOS REAL_HOME can hold a symlink (/var -> /private/var on a CI host)
        base = heavy.site_config.home_path("paths.local_agent")      # site.json paths.local_agent
        job = os.path.join(base, "jobs", "linux", "local-job-nYfKYr")
        with mock.patch.object(heavy.os.path, "realpath", lambda p: p):
            self.assertTrue(heavy.is_local_agent_ci(job, ["./cleanup.sh", "local-job-nYfKYr-bf1902acf5"], False))
            self.assertFalse(heavy.is_local_agent_ci(job, ["./cleanup.sh", "../../x"], False))
            self.assertFalse(heavy.is_local_agent_ci("/elsewhere/local-job-1", ["./cleanup.sh", "local-job-1"], False))
