"""Snapshot tree identity, observed runner platform, and rerun identity handling."""
import hashlib
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "router"))

import git_seed_common  # noqa: E402
import job_tree  # noqa: E402
import rerun  # noqa: E402
import test_results  # noqa: E402
from remote import cr_remote, gate_admission  # noqa: E402


def git(repo, *args, env=None):
    run_env = dict(os.environ, GIT_OPTIONAL_LOCKS="0") if env is None else env
    return subprocess.run(
        ["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@example.invalid",
         "-c", "commit.gpgsign=false", *args],
        check=True, capture_output=True, text=True, env=run_env,
    ).stdout.strip()


def write(base, rel, text, mode=None):
    path = os.path.join(base, rel)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="") as stream:
        stream.write(text)
    if mode is not None:
        os.chmod(path, mode)


def archive_snapshot(repo, commit, dest, marker_commit=None, include_inputs=True):
    os.makedirs(dest, exist_ok=True)
    with subprocess.Popen(["git", "-C", repo, "archive", "--format=tar", commit], stdout=subprocess.PIPE) as arch:
        subprocess.run(["tar", "-xf", "-", "-C", dest], stdin=arch.stdout, check=True, capture_output=True)
    write(dest, ".heavy-seed.json", json.dumps({"worktree": repo, "commit": marker_commit or commit}))
    if include_inputs:
        write(dest, ".gate-inputs/batch.json", "{}")
    return dest


def git_oracle(tree):
    clean_env = git_seed_common.git_copy_env()
    with tempfile.TemporaryDirectory() as copy_parent:
        copy = os.path.join(copy_parent, "oracle")
        shutil.copytree(
            tree, copy, symlinks=True,
            ignore=lambda d, names: [n for n in names if d == tree and n in (".heavy-seed.json", ".gate-inputs")],
        )
        git(copy, "init", "-q", env=clean_env)
        git(copy, "-c", "core.fileMode=true", "-c", "core.autocrlf=false", "-c", "core.symlinks=true", "add", "-A", "-f", env=clean_env)
        return git(copy, "write-tree", env=clean_env)


def repo_state(repo):
    git_dir = Path(git(repo, "rev-parse", "--absolute-git-dir"))
    index = git_dir / "index"
    return {
        "head": git(repo, "rev-parse", "HEAD"),
        "status": git(repo, "status", "--porcelain=v1", "--untracked-files=all"),
        "index_sha256": hashlib.sha256(index.read_bytes()).hexdigest(),
        "index_mtime_ns": index.stat().st_mtime_ns,
        "objects": git(repo, "count-objects", "-v").splitlines()[0],
        "index_lock": (git_dir / "index.lock").exists(),
    }


class SnapshotIdentity(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.repo = os.path.join(self.tmp.name, "repo")
        os.makedirs(self.repo)
        git(self.repo, "init", "-q", "-b", "main")
        write(self.repo, ".gitignore", "node_modules/\ndist/\n")
        write(self.repo, "src/app.js", "export const v = 1;\n")
        write(self.repo, "bin/run.sh", "#!/bin/sh\necho ok\n", 0o755)
        os.symlink("src/app.js", os.path.join(self.repo, "link.js"))
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-q", "-m", "c0")
        self.c0 = git(self.repo, "rev-parse", "HEAD")
        self.t0 = git(self.repo, "rev-parse", "HEAD^{tree}")
        write(self.repo, "src/app.js", "export const v = 2;\n")
        git(self.repo, "commit", "-q", "-am", "c1")
        self.c1 = git(self.repo, "rev-parse", "HEAD")
        self.t1 = git(self.repo, "rev-parse", "HEAD^{tree}")

    def test_clean_snapshot_exclusions_and_zero_source_side_effects(self):
        snap = archive_snapshot(self.repo, self.c1, os.path.join(self.tmp.name, "snap"))
        before_repo = repo_state(self.repo)
        before_snap = sorted(os.listdir(snap))
        marker = {"worktree": self.repo, "commit": self.c1}

        clean = job_tree.tree_facts(snap, marker=marker)
        self.assertEqual(list(clean), ["id", "head", "changed", "s"])
        self.assertEqual((clean["id"], clean["head"], clean["changed"]), (self.t1, self.t1, 0))
        self.assertEqual(repo_state(self.repo), before_repo)
        self.assertEqual(sorted(os.listdir(snap)), before_snap)

        write(snap, ".gate-inputs/extra.py", "print(1)\n")
        still_clean = job_tree.tree_facts(snap, marker=marker)
        self.assertEqual((still_clean["id"], still_clean["changed"]), (self.t1, 0))

        write(snap, "src/.gate-inputs/nested.json", "{}")
        nested_gate = job_tree.tree_facts(snap, marker=marker)
        self.assertEqual(nested_gate["id"], git_oracle(snap))
        self.assertNotEqual(nested_gate["id"], self.t1)
        self.assertEqual(nested_gate["changed"], 1)
        self.assertEqual(repo_state(self.repo), before_repo)

        write(snap, "src/.heavy-seed.json", "{}")
        nested_marker = job_tree.tree_facts(snap, marker=marker)
        self.assertEqual(nested_marker["id"], git_oracle(snap))
        self.assertEqual(nested_marker["changed"], 2)
        self.assertEqual(repo_state(self.repo), before_repo)

    def test_normal_git_checkout_does_not_exclude_bookkeeping_names(self):
        write(self.repo, ".heavy-seed.json", "{}")
        write(self.repo, ".gate-inputs/batch.json", "{}")
        facts = job_tree.tree_facts(self.repo)
        self.assertNotEqual(facts["id"], self.t1)
        self.assertEqual(facts["changed"], 2)

    def test_mutations_mode_bits_ignored_files_and_lying_marker_match_git(self):
        snap = archive_snapshot(self.repo, self.c1, os.path.join(self.tmp.name, "mut"))
        marker = {"worktree": self.repo, "commit": self.c1}

        os.chmod(os.path.join(snap, "bin/run.sh"), 0o654)
        mode_facts = job_tree.tree_facts(snap, marker=marker)
        self.assertEqual(mode_facts["id"], git_oracle(snap))
        self.assertNotEqual(mode_facts["id"], self.t1)
        self.assertEqual(mode_facts["changed"], 1)

        write(snap, "node_modules/pkg/index.js", "export default 1;\n")
        write(snap, "odd\nname.txt", "line\n")
        dirty = job_tree.tree_facts(snap, marker=marker)
        self.assertEqual(dirty["id"], git_oracle(snap))
        self.assertEqual(dirty["changed"], 3)

        lying = archive_snapshot(self.repo, self.c0, os.path.join(self.tmp.name, "lying"), marker_commit=self.c1)
        lie_facts = job_tree.tree_facts(lying, marker={"worktree": self.repo, "commit": self.c1})
        self.assertEqual((lie_facts["id"], lie_facts["head"], lie_facts["changed"]), (self.t0, self.t1, 1))

    def test_non_utf8_filename_in_snapshot_matches_git_when_supported(self):
        snap = archive_snapshot(self.repo, self.c1, os.path.join(self.tmp.name, "nonutf8"))
        try:
            with open(os.path.join(os.fsencode(snap), b"bad-\xff-name"), "wb") as stream:
                stream.write(b"x")
        except OSError:
            self.skipTest("filesystem rejects non-UTF-8 filenames")
        facts = job_tree.tree_facts(snap, marker={"worktree": self.repo, "commit": self.c1})
        self.assertEqual(facts["id"], git_oracle(snap))
        self.assertNotEqual(facts["id"], self.t1)
        self.assertEqual(facts["changed"], 1)

    def test_readonly_source_git_and_odd_source_configs_still_hash_cleanly(self):
        git(self.repo, "config", "core.fileMode", "false")
        git(self.repo, "config", "core.fsmonitor", "true")
        git(self.repo, "config", "core.untrackedCache", "true")
        linked = os.path.join(self.tmp.name, "linked")
        git(self.repo, "worktree", "add", "-q", "--detach", linked, self.c1)
        snap = archive_snapshot(linked, self.c1, os.path.join(self.tmp.name, "ro-snap"))

        git_dir = os.path.join(self.repo, ".git")
        for folder, _, files in os.walk(git_dir, topdown=False):
            for name in files:
                os.chmod(os.path.join(folder, name), 0o444)
            os.chmod(folder, 0o555)
        try:
            with mock.patch.dict(os.environ, {"GIT_DIR": "/nonexistent", "GIT_INDEX_FILE": "/nonexistent"}):
                clean = job_tree.tree_facts(snap, marker={"worktree": linked, "commit": self.c1})
                self.assertEqual((clean["id"], clean["changed"]), (self.t1, 0))
                os.chmod(os.path.join(snap, "bin/run.sh"), 0o644)
                dirty = job_tree.tree_facts(snap, marker={"worktree": linked, "commit": self.c1})
                self.assertEqual(dirty["id"], git_oracle(snap))
                self.assertNotEqual(dirty["id"], self.t1)
                self.assertEqual(dirty["changed"], 1)
        finally:
            for folder, _, files in os.walk(git_dir):
                os.chmod(folder, 0o755)
                for name in files:
                    os.chmod(os.path.join(folder, name), 0o644)

    def test_special_files_unreadable_paths_and_bad_markers_fail_closed(self):
        marker = {"worktree": self.repo, "commit": self.c1}

        fifo_snap = archive_snapshot(self.repo, self.c1, os.path.join(self.tmp.name, "fifo"))
        os.mkfifo(os.path.join(fifo_snap, "pipe"))
        self.assertEqual(job_tree.tree_facts(fifo_snap, marker=marker), {"error": "special_file"})

        nested_fifo = archive_snapshot(self.repo, self.c1, os.path.join(self.tmp.name, "nested-fifo"))
        os.makedirs(os.path.join(nested_fifo, "src/.gate-inputs"))
        os.mkfifo(os.path.join(nested_fifo, "src/.gate-inputs/pipe"))
        self.assertEqual(job_tree.tree_facts(nested_fifo, marker=marker), {"error": "special_file"})

        sock_snap = archive_snapshot(self.repo, self.c1, os.path.join(self.tmp.name, "sock"))
        sock_path = os.path.join(sock_snap, "s")
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.bind(sock_path)
            self.assertEqual(job_tree.tree_facts(sock_snap, marker=marker), {"error": "special_file"})
        finally:
            sock.close()

        unreadable_dir = archive_snapshot(self.repo, self.c1, os.path.join(self.tmp.name, "unreadable-dir"))
        secret_dir = os.path.join(unreadable_dir, "locked")
        os.makedirs(secret_dir)
        os.chmod(secret_dir, 0o000)
        try:
            res = job_tree.tree_facts(unreadable_dir, marker=marker)
            self.assertNotIn("id", res)
            self.assertIn("error", res)
        finally:
            os.chmod(secret_dir, 0o755)

        unreadable_file = archive_snapshot(self.repo, self.c1, os.path.join(self.tmp.name, "unreadable-file"))
        target = os.path.join(unreadable_file, "src/app.js")
        os.chmod(target, 0o000)
        try:
            res = job_tree.tree_facts(unreadable_file, marker=marker)
            self.assertNotIn("id", res)
            self.assertIn("error", res)
        finally:
            os.chmod(target, 0o644)

        self.assertNotIn("id", job_tree.tree_facts(fifo_snap, marker={"worktree": self.repo, "commit": "0" * 40}))
        self.assertNotIn("id", job_tree.tree_facts(os.path.join(self.tmp.name, "missing"), marker=marker))

        with mock.patch.dict(git_seed_common.UNSIGNED_POLICY, {"mode": "refuse"}):
            self.assertIsNone(git_seed_common.seed_marker(fifo_snap))

    def test_snapshot_hashes_raw_bytes_ignoring_gitattributes_and_filters(self):
        repo = os.path.join(self.tmp.name, "attrs-repo")
        os.makedirs(repo)
        git(repo, "init", "-q", "-b", "main")
        write(repo, ".gitattributes", "check.sh text eol=lf\nfiltered.txt filter=strip\nident.txt ident\n")
        write(repo, "check.sh", "test ok = ok\n", 0o755)
        write(repo, "filtered.txt", "body\n")
        write(repo, "ident.txt", "body $Id$\n")
        git(repo, "config", "filter.strip.clean", "sed 's/DIRTY/body/'")
        git(repo, "add", "-A")
        git(repo, "commit", "-q", "-m", "attrs")
        sha = git(repo, "rev-parse", "HEAD")
        head_tree = git(repo, "rev-parse", "HEAD^{tree}")
        snap = archive_snapshot(repo, sha, os.path.join(self.tmp.name, "attrs-snap"))
        marker = {"worktree": repo, "commit": sha}

        # git archive expands $Id$ in ident.txt; raw-byte identity detects that archive expansion.
        expanded = job_tree.tree_facts(snap, marker=marker)
        self.assertNotEqual(expanded["id"], head_tree)
        self.assertEqual(expanded["changed"], 1)

        with open(os.path.join(snap, "ident.txt"), "wb") as stream:
            stream.write(b"body $Id$\n")
        clean = job_tree.tree_facts(snap, marker=marker)
        self.assertEqual((clean["id"], clean["head"], clean["changed"]), (head_tree, head_tree, 0))

        with open(os.path.join(snap, "check.sh"), "wb") as stream:
            stream.write(b"test ok = ok\r\n")
        crlf = job_tree.tree_facts(snap, marker=marker)
        self.assertNotEqual(crlf["id"], head_tree)
        self.assertEqual(crlf["changed"], 1)

        with open(os.path.join(snap, "check.sh"), "wb") as stream:
            stream.write(b"test ok = ok\n")
        with open(os.path.join(snap, "filtered.txt"), "wb") as stream:
            stream.write(b"DIRTY\n")
        filtered = job_tree.tree_facts(snap, marker=marker)
        self.assertNotEqual(filtered["id"], head_tree)
        self.assertEqual(filtered["changed"], 1)

    def test_snapshot_does_not_refresh_source_loose_or_packed_object_timestamps(self):
        def object_times(git_dir):
            out = {}
            for path in sorted((Path(git_dir) / "objects").rglob("*")):
                if path.is_file() and (path.suffix == ".pack" or len(path.name) == 38):
                    st = path.stat()
                    out[str(path.relative_to(git_dir))] = (st.st_mtime_ns, st.st_ctime_ns)
            return out

        git_dir = Path(git(self.repo, "rev-parse", "--absolute-git-dir"))
        marker = {"worktree": self.repo, "commit": self.c1}
        for label, packed in (("loose", False), ("packed", True)):
            if packed:
                git(self.repo, "repack", "-ad")
            snap = archive_snapshot(self.repo, self.c1, os.path.join(self.tmp.name, f"immut-{label}"))
            for rel in object_times(git_dir):
                os.utime(git_dir / rel, (1500000000, 1500000000))
            before = object_times(git_dir)
            self.assertTrue(before, f"expected {label} objects in source repo")
            clean = job_tree.tree_facts(snap, marker=marker)
            self.assertEqual((clean["id"], clean["changed"]), (self.t1, 0))
            self.assertEqual(object_times(git_dir), before, f"{label} clean snapshot refreshed source objects")
            write(snap, "src/app.js", f"export const v = '{label}';\n")
            dirty = job_tree.tree_facts(snap, marker=marker)
            self.assertNotEqual(dirty["id"], self.t1)
            self.assertEqual(dirty["changed"], 1)
            self.assertEqual(object_times(git_dir), before, f"{label} dirty snapshot refreshed source objects")


class ObservedPlatform(unittest.TestCase):
    def test_runner_status_reply_reports_platform_even_without_loadavg(self):
        with tempfile.TemporaryDirectory() as tmp:
            job_dir = os.path.join(tmp, "jobs", "j1.remote")
            os.makedirs(job_dir)
            write(job_dir, "exit", "0")
            with mock.patch.object(cr_remote, "BASE", tmp), \
                    mock.patch.object(cr_remote.os, "getloadavg", side_effect=OSError("unavailable")):
                reply = cr_remote.detached_reply({"action": "status", "job": "j1"})
            self.assertEqual(reply["platform"], sys.platform)
            self.assertNotIn("host_load1", reply)

    def test_update_transport_load_captures_observed_platform_only(self):
        base = {"host_load1": None, "host_ncpu": None, "host_load_max": None, "host_overload": False}
        overloaded = mock.Mock(return_value=False)

        facts = dict(base)
        gate_admission.update_transport_load({"platform": "linux"}, facts, {}, overloaded)
        self.assertEqual(facts["platform"], "linux")
        overloaded.assert_not_called()

        facts = dict(base)
        gate_admission.update_transport_load({"host_load1": 1.0, "host_ncpu": 4}, facts, {}, overloaded)
        self.assertNotIn("platform", facts)

        facts = dict(base)
        gate_admission.update_transport_load({"platform": 123}, facts, {}, overloaded)
        self.assertNotIn("platform", facts)

    def test_test_results_records_emit_platform(self):
        rows = test_results.records(
            [{"file": "a.test.ts", "runner": "vitest", "outcome": "pass", "seconds": 0.5, "cases": 1}],
            job="j1", attempt=1, host="m1", load=1.0, tree="a" * 40, platform="darwin",
        )
        self.assertEqual(rows[0]["platform"], "darwin")


class RerunSnapshotIdentity(unittest.TestCase):
    def _finish(self, first_tree, second_tree_row):
        with tempfile.TemporaryDirectory() as tmp:
            cwd = os.path.join(tmp, "snap")
            os.makedirs(cwd)
            jobs_log = os.path.join(tmp, "jobs.log")
            results_log = os.path.join(tmp, "test-results.jsonl")
            reruns_log = os.path.join(tmp, "reruns.jsonl")
            row = {"job": "j2", "attempt": 1, "exit": 0}
            if second_tree_row is not None:
                row["tree"] = second_tree_row
            write(tmp, "jobs.log", json.dumps(row) + "\n")
            write(tmp, "test-results.jsonl", json.dumps({
                "v": 1, "file": "tests/a.test.mjs", "runner": "node-test", "outcome": "pass",
                "seconds": 0.2, "cases": None, "attempt": 1, "job": "j2", "host": "m2", "load": 0.5,
                "tree": (second_tree_row or {}).get("id"), "platform": "darwin",
            }) + "\n")
            write(tmp, rerun.PENDING_FILE, json.dumps({"log": reruns_log, "lines": []}))
            spec = {
                "first": {"job": "j1", "host": "m1", "exit": 1, "argv": ["node", "--test", "tests/a.test.mjs"],
                          "kind": "test", "lane": "pr", "project": "demo", "wall_s": 1.0, "infra": False, "mac": True},
                "plan": {"units": [{"name": "tests/a.test.mjs", "runner": "node-test", "seconds": 0.2}],
                         "argv": ["node", "--test", "tests/a.test.mjs"], "env": {}, "avoid": "m1",
                         "budget_s": 60.0, "wait_s": 10.0, "deadline_s": 120.0, "narrowed": False, "mac_only": True},
                "facts": {"repo": "o/r", "tree": first_tree, "task": None}, "folder": tmp,
                "mode": "shadow", "cwd": cwd, "log": reruns_log, "results": results_log, "jobs": jobs_log,
                "attached": False, "argv": ["heavy", "--", "node", "--test", "tests/a.test.mjs"],
            }
            second = rerun.Second("j2", "m2", 0, [], 0.2, 0.0, None)
            outcome, lines = rerun.finish(spec, second)
            return outcome, lines

    def test_clean_changed_and_missing_identities(self):
        t1, t2 = "1" * 40, "2" * 40
        outcome, lines = self._finish(t1, {"id": t1, "head": t1, "changed": 0})
        self.assertIsInstance(outcome, rerun.Outcome)
        self.assertEqual(outcome.verdict, "green")
        self.assertEqual(lines[0]["tree"], t1)

        changed_outcome, changed_lines = self._finish(t1, {"id": t2, "head": t1, "changed": 1})
        self.assertEqual(changed_outcome, rerun.Skip("tree-changed"))
        self.assertEqual(changed_lines[0]["skipped"], "tree-changed")

        missing_second, _ = self._finish(t1, {"error": "special_file"})
        self.assertEqual(missing_second, rerun.Skip("tree-changed"))

        missing_both, missing_lines = self._finish(None, None)
        self.assertIsInstance(missing_both, rerun.Outcome)
        self.assertEqual(missing_both.verdict, "green")
        self.assertIsNone(missing_lines[0]["tree"])


if __name__ == "__main__":
    unittest.main()
