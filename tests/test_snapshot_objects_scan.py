"""Counter proofs, differential parity and fail-closed tests for snapshot_objects."""
import binascii
from collections import Counter
import errno
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from typing import Optional, Union
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "router"))
import git_seed_common as gsc


def _git_env() -> dict[str, str]:
    return gsc.git_copy_env()


def _run_git(repo: Path, *args: str, input: Optional[bytes] = None) -> bytes:
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false",
         "-c", "init.defaultBranch=main", "-C", str(repo), *args],
        env=_git_env(), input=input, capture_output=True, check=True,
    ).stdout


def _counting_git(repo: Path, trees=None):
    counts: Counter[str] = Counter()
    env = _git_env()

    def call(*args, timeout=120, check=True, **kwargs):
        counts[str(args[0])] += 1
        cache = trees is not None and args[0] == "ls-tree"
        if cache and args in trees:
            return trees[args]
        result = subprocess.run(["git", "-C", str(repo), *args], env=env, capture_output=True,
                                check=check, timeout=timeout, **kwargs)
        if cache:
            trees[args] = result
        return result

    return call, counts


def _reference_snapshot_objects(git, head, roots, exclude, never_sync):
    excluded = {exclude} | {oid for _, oid, _ in gsc.never_sync_tree(git, head, exclude)} if exclude else set()
    shipped = set()
    for tree in sorted(roots, key=lambda tree: (roots[tree] != head, tree)):
        commit = roots[tree]
        entries = [(oid, path) for mode, oid, path in gsc.never_sync_tree(git, commit, tree)
                   if mode != b"160000" and oid not in excluded]
        if never_sync:
            gsc.refuse_never_sync(head, commit, (path for _, path in entries), never_sync)
        shipped.update(oid for oid, _ in entries)
        if tree not in excluded:
            shipped.add(tree)
    return shipped


def _build_long_range_repo(repo: Path, commit_count: int = 300) -> tuple[str, str]:
    _run_git(repo, "init", "-q", "-b", "main")
    lines: list[bytes] = []
    mark = 1

    def blob(text: str) -> int:
        nonlocal mark
        data = text.encode()
        m = mark
        mark += 1
        lines.append(f"blob\nmark :{m}\ndata {len(data)}\n".encode() + data + b"\n")
        return m

    init_files = [(f"pkg{d // 5}/mod{d:02d}/f{f}.txt", blob(f"init {d} {f}\n")) for d in range(20) for f in range(5)]
    legacy = [(f"legacy/s{d}/old{f}.txt", blob(f"legacy {d} {f}\n")) for d in range(5) for f in range(4)]
    base_cm = mark
    mark += 1
    lines.append(f"commit refs/heads/main\nmark :{base_cm}\ncommitter T <t@example.invalid> 1700000000 +0000\ndata 4\nbase\n".encode())
    for path, bm in init_files + legacy:
        lines.append(f"M 100644 :{bm} {path}\n".encode())
    lines.append(b"\n")

    prev = base_cm
    side_tip = base_cm
    t = 1700000000
    for i in range(1, commit_count + 1):
        bm = blob(f"rev {i}\n")
        cm = mark
        mark += 1
        t += 1
        d = i % 20
        lines.append(
            f"commit refs/heads/feat\nmark :{cm}\ncommitter T <t@example.invalid> {t} +0000\ndata 4\nc{i:03d}\nfrom :{prev}\n".encode()
        )
        lines.append(f"M 100644 :{bm} pkg{d // 5}/mod{d:02d}/f{i % 5}.txt\n".encode())
        if i == commit_count // 2:
            lines.append(b"D legacy\n")
        lines.append(b"\n")
        prev = cm
        if i == 10:
            sbm = blob("side branch change\n")
            scm = mark
            mark += 1
            t += 1
            lines.append(
                f"commit refs/heads/side\nmark :{scm}\ncommitter T <t@example.invalid> {t} +0000\ndata 4\nside\nfrom :{base_cm}\n"
                f"M 100644 :{sbm} side/note.txt\n\n".encode()
            )
            side_tip = scm
        if i == commit_count - 10:
            mbm = blob("merged side\n")
            mcm = mark
            mark += 1
            t += 1
            lines.append(
                f"commit refs/heads/feat\nmark :{mcm}\ncommitter T <t@example.invalid> {t} +0000\ndata 5\nmerge\n"
                f"from :{prev}\nmerge :{side_tip}\nM 100644 :{mbm} side/note.txt\n\n".encode()
            )
            prev = mcm

    _run_git(repo, "fast-import", "--quiet", input=b"".join(lines))
    base_sha = _run_git(repo, "rev-parse", "refs/heads/main").decode().strip()
    head_sha = _run_git(repo, "rev-parse", "refs/heads/feat").decode().strip()
    _run_git(repo, "update-ref", "refs/remotes/origin/main", base_sha)
    return base_sha, head_sha


class LongRangeScanCounts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.tmp.cleanup)
        cls.repo = Path(cls.tmp.name) / "repo"
        cls.repo.mkdir()
        cls.base, cls.head = _build_long_range_repo(cls.repo, commit_count=300)

    def test_pinned_and_shallow_history_match_reference_and_avoid_repeated_ls_tree(self):
        patterns = ("*.env", ".env*", "*.pem")
        reference_trees = {}
        for borrowed in (True, False):
            with self.subTest(channel="pinned", borrowed=borrowed):
                git_new, counts_new = _counting_git(self.repo)
                hist_new, objs_new = gsc.pinned_history(self.head, git_new, borrowed_head=borrowed, never_sync=patterns)
                git_ref, counts_ref = _counting_git(self.repo, reference_trees)
                original = gsc.snapshot_objects
                gsc.snapshot_objects = _reference_snapshot_objects
                try:
                    hist_ref, objs_ref = gsc.pinned_history(self.head, git_ref, borrowed_head=borrowed, never_sync=patterns)
                finally:
                    gsc.snapshot_objects = original
                self.assertEqual(hist_new, hist_ref)
                self.assertEqual(objs_new, objs_ref)
                self.assertGreater(counts_ref["ls-tree"], 300)
                self.assertEqual(counts_new["ls-tree"], 1 if borrowed else 0)
                self.assertEqual(counts_new["diff-tree"], 4)

            with self.subTest(channel="shallow", borrowed=borrowed):
                git_new, counts_new = _counting_git(self.repo)
                hist_new, objs_new = gsc.shallow_job_history(self.head, self.base, git_new, borrowed, never_sync=patterns)
                git_ref, counts_ref = _counting_git(self.repo, reference_trees)
                original = gsc.snapshot_objects
                gsc.snapshot_objects = _reference_snapshot_objects
                try:
                    hist_ref, objs_ref = gsc.shallow_job_history(self.head, self.base, git_ref, borrowed, never_sync=patterns)
                finally:
                    gsc.snapshot_objects = original
                self.assertEqual(hist_new, hist_ref)
                self.assertEqual(objs_new, objs_ref)
                self.assertGreater(counts_ref["ls-tree"], 300)
                self.assertEqual(counts_new["ls-tree"], 1 if borrowed else 0)
                self.assertEqual(counts_new["diff-tree"], 4)

    def test_generated_pack_restores_full_comparison_in_fresh_repo(self):
        git_call, _ = _counting_git(self.repo)
        history, objects = gsc.pinned_history(self.head, git_call, borrowed_head=False)
        pack = _run_git(self.repo, "pack-objects", "-q", "--stdout", input=b"\n".join(objects) + b"\n")
        bare = Path(self.tmp.name) / "restored.git"
        _run_git(Path(self.tmp.name), "init", "--bare", "-q", str(bare))
        _run_git(bare, "unpack-objects", "-q", input=pack)
        self.assertEqual(_run_git(bare, "merge-base", self.head, self.base).decode().strip(), self.base)
        self.assertEqual(history["bases"], [self.base])
        self.assertEqual(
            _run_git(bare, "rev-list", "--count", f"{self.base}..{self.head}").decode().strip(),
            _run_git(self.repo, "rev-list", "--count", f"{self.base}..{self.head}").decode().strip(),
        )
        self.assertEqual(
            _run_git(bare, "diff", "--name-status", self.base, self.head),
            _run_git(self.repo, "diff", "--name-status", self.base, self.head),
        )


class DifferentialSemantics(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.repo = Path(self.tmp.name) / "repo"
        self.repo.mkdir()
        _run_git(self.repo, "init", "-q", "-b", "main")

    def write(self, rel: str, data: Union[str, bytes]) -> None:
        path = self.repo / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data.encode() if isinstance(data, str) else data)

    def commit(self, msg: str, *gitlinks: tuple[str, str]) -> str:
        _run_git(self.repo, "add", "-A")
        for path, oid in gitlinks:
            _run_git(self.repo, "update-index", "--add", "--cacheinfo", f"160000,{oid},{path}")
        _run_git(self.repo, "commit", "--allow-empty", "-qm", msg)
        return _run_git(self.repo, "rev-parse", "HEAD").decode().strip()

    def tree(self, rev: str) -> bytes:
        return _run_git(self.repo, "rev-parse", f"{rev}^{{tree}}").strip()

    def assert_parity(self, head: str, roots: dict[bytes, str], exclude: Optional[bytes], never_sync: tuple[str, ...]):
        git_new, _ = _counting_git(self.repo)
        git_ref, _ = _counting_git(self.repo)
        try:
            ref_objs = _reference_snapshot_objects(git_ref, head, roots, exclude, never_sync)
            ref_err = None
        except gsc.NeverSyncRefused as err:
            ref_objs, ref_err = None, err
        try:
            new_objs = gsc.snapshot_objects(git_new, head, roots, exclude, never_sync)
            new_err = None
        except gsc.NeverSyncRefused as err:
            new_objs, new_err = None, err
        if ref_err is not None:
            self.assertIsNotNone(new_err, f"expected refusal {ref_err}, got {new_objs}")
            self.assertEqual(new_err.reason, ref_err.reason)
            return new_err
        self.assertIsNone(new_err, f"unexpected refusal {new_err}")
        self.assertEqual(new_objs, ref_objs)
        return new_objs

    def test_changed_prefixes_exclusions_and_duplicate_blobs(self):
        self.write("safe/sub/a.txt", "payload-a\n")
        self.write("shared/sub/s.txt", "shared-s\n")
        c1 = self.commit("c1")

        shutil.move(str(self.repo / "safe/sub"), str(self.repo / ".env/sub"))
        c2 = self.commit("c2")

        shutil.rmtree(self.repo / ".env")
        self.write("ok.txt", "dup-blob\n")
        c3 = self.commit("c3")
        self.write(".env", "dup-blob\n")
        c4 = self.commit("c4")
        (self.repo / ".env").unlink()
        (self.repo / "ok.txt").unlink()

        shutil.copytree(self.repo / "shared/sub", self.repo / ".env/sub")
        c5_same_oid = self.commit("c5_same_oid")
        self.write(".env/extra.txt", "distinct-tree\n")
        c5_new_oid = self.commit("c5_new_oid")
        shutil.rmtree(self.repo / ".env")
        self.write("head.txt", "head-only\n")
        c_head = self.commit("head")
        head_tree = self.tree(c_head)

        all_roots = {self.tree(c): c for c in (c_head, c5_new_oid, c5_same_oid, c4, c3, c2, c1)}
        for exclude in (head_tree, None):
            self.assert_parity(c_head, all_roots, exclude, ())

        err = self.assert_parity(c_head, {self.tree(c1): c1, self.tree(c2): c2}, head_tree, (".env",))
        self.assertIn("'.env'", err.detail)

        err = self.assert_parity(c_head, {self.tree(c3): c3, self.tree(c4): c4}, head_tree, (".env",))
        self.assertIn("'.env'", err.detail)

        self.assertIsInstance(self.assert_parity(c_head, {self.tree(c5_same_oid): c5_same_oid}, head_tree, (".env",)), set)
        err = self.assert_parity(c_head, {self.tree(c5_new_oid): c5_new_oid}, head_tree, (".env",))
        self.assertIn("'.env'", err.detail)

        sub_tree = _run_git(self.repo, "rev-parse", f"{c_head}:shared/sub").strip()
        self.assertEqual(self.assert_parity(c_head, {sub_tree: c1, head_tree: c_head}, head_tree, ("s.txt",)), set())

    def test_gitlinks_type_swaps_mode_changes_and_empty_tree(self):
        self.write("swap", "file\n")
        self.write("exec.sh", "#!/bin/sh\n")
        self.write("a.txt", "a\n")
        c1 = self.commit("c1", ("mod", "e" * 40), (".env", "d" * 40))

        (self.repo / "swap").unlink()
        self.write("swap/inner.env", "secret\n")
        _run_git(self.repo, "rm", "--cached", "-q", "mod")
        self.write("mod", "now-blob\n")
        _run_git(self.repo, "rm", "--cached", "-q", "a.txt")
        (self.repo / "a.txt").unlink()
        os.chmod(self.repo / "exec.sh", 0o755)
        (self.repo / "sym").symlink_to("exec.sh")
        c2 = self.commit("c2", ("a.txt", "f" * 40))

        c3 = self.commit("c3", ("a.txt", "1" * 40))

        for child in list(self.repo.iterdir()):
            if child.name == ".git":
                continue
            if child.is_dir() and not child.is_symlink():
                shutil.rmtree(child)
            else:
                child.unlink()
        _run_git(self.repo, "rm", "--cached", "-rq", "--ignore-unmatch", ".")
        c4 = self.commit("empty")

        roots = {self.tree(c): c for c in (c4, c3, c2, c1)}
        for exclude in (self.tree(c4), self.tree(c1), None):
            self.assert_parity(c4, roots, exclude, ())

        self.assert_parity(c1, {self.tree(c1): c1}, None, (".env",))
        err = self.assert_parity(c4, roots, self.tree(c4), ("*.env",))
        self.assertIn("swap/inner.env", err.detail)

    def test_hostile_repo_config_and_special_filenames(self):
        _run_git(self.repo, "config", "diff.relative", "true")
        _run_git(self.repo, "config", "core.abbrev", "7")
        _run_git(self.repo, "config", "diff.renames", "copies")
        _run_git(self.repo, "config", "diff.ignoreSubmodules", "all")
        _run_git(self.repo, "config", "core.quotePath", "true")
        self.write("sub/keep.txt", "keep\n")
        self.write(":colon.txt", "colon\n")
        c1 = self.commit("c1")
        try:
            self.write("a\nb/ok.txt", "nl\n")
            self.write("a\nb/.env", "secret\n")
        except OSError as error:
            if error.errno != errno.EILSEQ:
                raise
            self.skipTest("filesystem refuses newline filename")
        c2 = self.commit("c2")

        subdir_git, _ = _counting_git(self.repo / "sub")
        ref_git, _ = _counting_git(self.repo)
        roots = {self.tree(c2): c2, self.tree(c1): c1}
        self.assertEqual(
            gsc.snapshot_objects(subdir_git, c2, roots, None, ()),
            _reference_snapshot_objects(ref_git, c2, roots, None, ()),
        )
        with self.assertRaises(gsc.NeverSyncRefused) as caught:
            gsc.snapshot_objects(subdir_git, c2, roots, self.tree(c1), (".env",))
        self.assertEqual(caught.exception.reason, "git_history_excluded_path")
        self.assertIn("a\\nb/.env", caught.exception.detail)

    def test_slash_named_tree_entry_refused_across_all_scan_paths(self):
        blobs = [_run_git(self.repo, "hash-object", "-w", "--stdin", input=f"b{i}\n".encode()).strip().decode()
                 for i in range(3)]

        def raw_tree(*entries: tuple[bytes, bytes, str]) -> bytes:
            raw = b"".join(m + b" " + n + b"\0" + binascii.unhexlify(o) for m, n, o in entries)
            return _run_git(self.repo, "hash-object", "-t", "tree", "-w", "--literally", "--stdin", input=raw).strip()

        def commit_tree(tree_oid: bytes, *parents: str) -> str:
            args = [part for parent in parents for part in ("-p", parent)]
            return _run_git(self.repo, "commit-tree", "-m", "c", *args, tree_oid.decode()).decode().strip()

        inner = raw_tree((b"100644", b"inner", blobs[0])).decode()
        honest = raw_tree((b"100644", b"a", blobs[1]), (b"40000", b"d", inner))
        crafted = raw_tree((b"100644", b"a", blobs[1]), (b"40000", b"d/.env", inner))
        other = raw_tree((b"100644", b"a", blobs[2]))
        nested_honest = raw_tree((b"40000", b"sub", honest.decode()))
        nested_crafted = raw_tree((b"40000", b"sub", crafted.decode()))

        c_honest, c_crafted, c_other = commit_tree(honest), commit_tree(crafted), commit_tree(other)
        c_nh, c_nc = commit_tree(nested_honest), commit_tree(nested_crafted)

        err = self.assert_parity(c_honest, {honest: c_honest, crafted: c_crafted}, None, (".env",))
        self.assertIn("'d/.env'", err.detail)
        self.assert_parity(c_honest, {honest: c_honest, crafted: c_crafted}, None, ())
        err = self.assert_parity(c_other, {honest: c_honest, crafted: c_crafted}, other, (".env",))
        self.assertIn("'d/.env'", err.detail)
        self.assertEqual(self.assert_parity(c_honest, {crafted: c_crafted}, honest, (".env",)), {crafted})
        err = self.assert_parity(c_nh, {nested_honest: c_nh, nested_crafted: c_nc}, None, (".env",))
        self.assertIn("'sub/d/.env'", err.detail)

        root = commit_tree(other)
        old_crafted = commit_tree(crafted, root)
        newer_honest = commit_tree(honest, old_crafted)
        tip = commit_tree(raw_tree((b"100644", b"a", blobs[0])), newer_honest)
        _run_git(self.repo, "update-ref", "refs/remotes/origin/main", root)

        for channel, head_sha, borrowed in (
            ("pinned", newer_honest, False), ("pinned", tip, True),
            ("shallow", newer_honest, False), ("shallow", tip, True),
        ):
            with self.subTest(channel=channel, borrowed=borrowed):
                git_call, _ = _counting_git(self.repo)
                with self.assertRaises(gsc.NeverSyncRefused) as caught:
                    if channel == "pinned":
                        gsc.pinned_history(head_sha, git_call, borrowed_head=borrowed, never_sync=(".env",))
                    else:
                        gsc.shallow_job_history(head_sha, root, git_call, borrowed, never_sync=(".env",))
                self.assertEqual(caught.exception.reason, "git_history_excluded_path")
                self.assertIn("'d/.env'", caught.exception.detail)
                git_new, _ = _counting_git(self.repo)
                git_ref, _ = _counting_git(self.repo)
                original = gsc.snapshot_objects
                try:
                    new_res = (gsc.pinned_history(head_sha, git_new, borrowed_head=borrowed) if channel == "pinned"
                               else gsc.shallow_job_history(head_sha, root, git_new, borrowed))
                    gsc.snapshot_objects = _reference_snapshot_objects
                    ref_res = (gsc.pinned_history(head_sha, git_ref, borrowed_head=borrowed) if channel == "pinned"
                               else gsc.shallow_job_history(head_sha, root, git_ref, borrowed))
                finally:
                    gsc.snapshot_objects = original
                self.assertEqual(new_res, ref_res)


class FailClosedAndMissingObjects(unittest.TestCase):
    def test_missing_tree_object_fails_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "repo"
            repo.mkdir()
            _run_git(repo, "init", "-q", "-b", "main")
            (repo / "a.txt").write_text("1\n")
            _run_git(repo, "add", "-A")
            _run_git(repo, "commit", "-qm", "c1")
            c1 = _run_git(repo, "rev-parse", "HEAD").decode().strip()
            t1 = _run_git(repo, "rev-parse", "HEAD^{tree}").strip()
            (repo / "sub").mkdir()
            (repo / "sub/b.txt").write_text("2\n")
            _run_git(repo, "add", "-A")
            _run_git(repo, "commit", "-qm", "c2")
            c2 = _run_git(repo, "rev-parse", "HEAD").decode().strip()
            t2 = _run_git(repo, "rev-parse", "HEAD^{tree}").strip()
            sub_tree = _run_git(repo, "rev-parse", f"{c2}:sub").decode().strip()
            (repo / ".git/objects" / sub_tree[:2] / sub_tree[2:]).unlink()

            git_call, _ = _counting_git(repo)
            with self.assertRaises(gsc.NeverSyncRefused) as caught:
                gsc.snapshot_objects(git_call, c1, {t2: c2}, t1, ())
            self.assertEqual(caught.exception.reason, "git_history_unverifiable")

    def test_malformed_and_failing_diff_tree_outputs_fail_closed(self):
        t0, t1, b1 = b"0" * 40, b"a" * 40, b"1" * 40
        hdr = t0 + b" " + t1 + b"\n"
        bad_outputs = {
            "empty": b"",
            "missing_header": b":000000 100644 %s %s A\x00a.txt\x00" % (t0, b1),
            "wrong_header": t1 + b" " + t0 + b"\n",
            "truncated_path": hdr + b":000000 100644 %s %s A\x00a.txt" % (t0, b1),
            "rename_status": hdr + b":100644 100644 %s %s R100\x00a\x00b\x00" % (b1, b1),
            "delete_nonzero_mode": hdr + b":100644 100644 %s %s D\x00a.txt\x00" % (b1, t0),
            "add_zero_mode": hdr + b":000000 000000 %s %s A\x00a.txt\x00" % (t0, b1),
            "abbreviated_oid": hdr + b":000000 100644 0000000 1234567 A\x00a.txt\x00",
            "trailing_garbage": hdr + b":000000 100644 %s %s A\x00a.txt\x00junk" % (t0, b1),
            "ls_tree_format": b"100644 blob %s\ta.txt\x00" % b1,
        }
        for name, reply in bad_outputs.items():
            with self.subTest(case=name):
                def fake(*args, _reply=reply, **kwargs):
                    if args[0] == "hash-object":
                        return subprocess.CompletedProcess(args, 0, t0 + b"\n", b"")
                    return subprocess.CompletedProcess(args, 0, _reply, b"")

                with self.assertRaises(gsc.NeverSyncRefused) as caught:
                    gsc.snapshot_objects(fake, "h", {t1: "c1"}, None, ("*.env",))
                self.assertEqual(caught.exception.reason, "git_history_unverifiable")

        for exc in (subprocess.CalledProcessError(128, "git"), subprocess.TimeoutExpired("git", 1), OSError("boom")):
            with self.subTest(exc=type(exc).__name__):
                def failing(*args, _exc=exc, **kwargs):
                    if args[0] == "hash-object":
                        return subprocess.CompletedProcess(args, 0, t0 + b"\n", b"")
                    raise _exc

                with self.assertRaises(gsc.NeverSyncRefused) as caught:
                    gsc.snapshot_objects(failing, "h", {t1: "c1"}, None, ())
                self.assertEqual(caught.exception.reason, "git_history_unverifiable")

        def hash_fail(*args, **kwargs):
            raise subprocess.CalledProcessError(128, "git")

        with self.assertRaises(gsc.NeverSyncRefused) as caught:
            gsc.snapshot_objects(hash_fail, "h", {t1: "c1"}, None, ())
        self.assertEqual(caught.exception.reason, "git_history_unverifiable")

    def test_malformed_flat_tree_check_output_fails_closed(self):
        t0, t1, b1 = b"0" * 40, b"a" * 40, b"1" * 40
        good_rec = t0 + b" " + t1 + b"\n:000000 100644 %s %s A\x00ok.txt\x00" % (t0, b1)
        for name, bad_flat in (
            ("empty", b""),
            ("wrong_header", t1 + b" " + t0 + b"\n"),
            ("truncated_entry", t0 + b" " + t1 + b"\n:000000 100644 %s %s A\x00ok.txt" % (t0, b1)),
            ("trailing_garbage", good_rec + b"junk"),
        ):
            with self.subTest(case=name):
                calls = 0

                def fake(*args, _bad=bad_flat, **kwargs):
                    nonlocal calls
                    if args[0] == "hash-object":
                        return subprocess.CompletedProcess(args, 0, t0 + b"\n", b"")
                    calls += 1
                    return subprocess.CompletedProcess(args, 0, good_rec if calls == 1 else _bad, b"")

                with self.assertRaises(gsc.NeverSyncRefused) as caught:
                    gsc.snapshot_objects(fake, "h", {t1: "c1"}, None, (".env",))
                self.assertEqual(caught.exception.reason, "git_history_unverifiable")


if __name__ == "__main__":
    unittest.main()
