"""The Git tree of what a job runs: HEAD plus uncommitted and untracked (not ignored) changes.

Pending computes it in a thread while the job queues and runs, so it adds no wait to a job that queues or runs
for more than the time git needs (48 s once on a checkout with 1,162 untracked files; 40 to 160 ms on agent trees).
The id is a real Git tree id, so a job on a dirty work tree and a later job on the commit of the same content get
the same id. It is computed in a temporary copy of the index; the real index and HEAD are not touched. The copy keeps
the time of the real index, so Git still reads again a file that changed in the same second as the index. `git add`
writes the changed files as loose objects into the repository (git gc removes them).

A snapshot folder (no .git, a validated seed marker) hashes its raw file bytes, symlink targets, and owner-execute
bits directly into a Git tree id without writing or refreshing objects in the source repository (no alternates, no
Git attributes or filters). Heavy sends every file of a snapshot, so repository-ignored files count; only top-level
.heavy-seed.json and .gate-inputs are excluded. Special files (FIFOs, sockets, devices) return an error instead of
a tree id.
"""

import hashlib
import os
import shutil
import stat
import subprocess
import tempfile
import threading
import time
from typing import Optional, Union, final

from git_seed_common import Marker, git_copy_env

TIMEOUT_S = 30.0
TreeFacts = dict[str, Union[str, int, float]]
_SKIP_TOP = frozenset((b".heavy-seed.json", b".gate-inputs"))


class _SpecialFile(Exception): ...


def _git(root: str, args: list[str], env: dict[str, str], timeout: float) -> "subprocess.CompletedProcess[str]":
    return subprocess.run(["git", "-C", root, *args], capture_output=True, text=True, env=env, timeout=timeout)


def _blob_oid(path: bytes, symlink: bool) -> bytes:
    if symlink:
        data = os.readlink(path)
    else:
        with open(path, "rb") as stream:
            data = stream.read()
    return hashlib.sha1(b"blob %d\0" % len(data) + data).digest()


def _build_tree(folder: bytes, prefix: bytes, leaves: dict[bytes, tuple[bytes, bytes]], deadline: float) -> Optional[bytes]:
    entries: list[tuple[bytes, bytes, bytes, bytes]] = []
    with os.scandir(folder) as scan:
        for entry in scan:
            name = entry.name
            if not prefix and name in _SKIP_TOP:
                continue
            if time.monotonic() > deadline:
                raise subprocess.TimeoutExpired("job_tree", 0)
            st = entry.stat(follow_symlinks=False)
            kind = stat.S_IFMT(st.st_mode)
            rel = prefix + name
            if kind == stat.S_IFDIR:
                sub = _build_tree(entry.path, rel + b"/", leaves, deadline)
                if sub is not None:
                    entries.append((name + b"/", b"40000", name, sub))
            elif kind in (stat.S_IFREG, stat.S_IFLNK):
                is_link = kind == stat.S_IFLNK
                mode = b"120000" if is_link else (b"100755" if st.st_mode & stat.S_IXUSR else b"100644")
                oid = _blob_oid(entry.path, is_link)
                leaves[rel] = (mode, oid)
                entries.append((name, mode, name, oid))
            else:
                raise _SpecialFile()
    if not entries and prefix:
        return None
    entries.sort()
    body = b"".join(mode + b" " + name + b"\0" + oid for _, mode, name, oid in entries)
    return hashlib.sha1(b"tree %d\0" % len(body) + body).digest()


def _snapshot_facts(root: str, marker: Marker, timeout: float, t0: float) -> TreeFacts:
    env, repo, deadline = git_copy_env(), str(marker["worktree"]), time.monotonic() + timeout
    base = str(marker.get("commit") or "HEAD")

    def run_git(*args: str) -> bytes:
        left = max(0.1, deadline - time.monotonic())
        return subprocess.check_output(["git", "-C", repo, *args], stderr=subprocess.DEVNULL, env=env, timeout=left)

    head = run_git("rev-parse", "--verify", "--quiet", base + "^{tree}").decode("ascii").strip()
    leaves: dict[bytes, tuple[bytes, bytes]] = {}
    try:
        digest = _build_tree(os.fsencode(root), b"", leaves, deadline)
    except _SpecialFile:
        return {"error": "special_file"}
    tree = (digest or b"").hex()
    changed = 0
    if tree != head:
        head_leaves: dict[bytes, tuple[bytes, bytes]] = {}
        for row in filter(None, run_git("ls-tree", "-r", "-z", head).split(b"\0")):
            meta, path = row.split(b"\t", 1)
            mode, _, oid_hex = meta.split(b" ")
            head_leaves[path] = (mode, bytes.fromhex(oid_hex.decode("ascii")))
        changed = len(head_leaves.keys() ^ leaves.keys()) + sum(
            head_leaves[p] != leaves[p] for p in head_leaves.keys() & leaves.keys()
        )
    return {"id": tree, "head": head, "changed": changed, "s": round(time.time() - t0, 3)}


def tree_facts(root: str, timeout: float = TIMEOUT_S, marker: Optional[Marker] = None) -> TreeFacts:
    """-> {"id": tree of the work tree, "head": tree of HEAD, "changed": changed paths, "s": seconds}, or
    {"error": ...}. Never raises. marker: validated seed marker of a snapshot folder; "head" is its commit's tree."""
    t0 = time.time()
    env = dict(os.environ, GIT_OPTIONAL_LOCKS="0")
    try:
        if marker:
            return _snapshot_facts(root, marker, timeout, t0)
        head = _git(root, ["rev-parse", "--verify", "--quiet", "HEAD^{tree}"], env, timeout).stdout.strip()
        if len(head) != 40:
            return {"error": "no_head"}
        status = _git(root, ["status", "--porcelain=v1", "-z", "--untracked-files=all"], env, timeout)
        if status.returncode:
            return {"error": "status_%d" % status.returncode}
        changed = sum(1 for entry in status.stdout.split("\0") if len(entry) > 3 and entry[2] == " ")
        tree = head
        if changed:
            index = os.path.join(root, _git(root, ["rev-parse", "--git-path", "index"], env, timeout).stdout.strip())
            with tempfile.TemporaryDirectory(prefix="heavy-tree-") as folder:
                scratch = env["GIT_INDEX_FILE"] = os.path.join(folder, "index")
                if os.path.exists(index):
                    times = os.stat(index)
                    shutil.copyfile(index, scratch)
                    os.utime(scratch, ns=(times.st_atime_ns, times.st_mtime_ns))
                left = max(0.1, timeout - (time.time() - t0))
                if _git(root, ["add", "-A", "--", "."], env, left).returncode:
                    return {"error": "add", "head": head, "changed": changed}
                tree = _git(root, ["write-tree"], env, left).stdout.strip()
        return {"id": tree, "head": head, "changed": changed, "s": round(time.time() - t0, 3)}
    except (OSError, subprocess.SubprocessError) as error:
        return {"error": type(error).__name__}


@final
class Pending:
    """tree_facts(root) in a daemon thread; result() waits for it at most `wait` seconds."""

    def __init__(self, root: str, marker: Optional[Marker] = None, timeout: float = TIMEOUT_S) -> None:
        self.facts: Optional[TreeFacts] = None
        self.thread = threading.Thread(target=self._run, args=(root, timeout, marker), daemon=True, name="heavy-tree")
        self.thread.start()

    def _run(self, root: str, timeout: float, marker: Optional[Marker]) -> None:
        self.facts = tree_facts(root, timeout, marker)

    def result(self, wait: float = TIMEOUT_S) -> TreeFacts:
        self.thread.join(wait)
        return self.facts if self.facts is not None else {"error": "pending"}
