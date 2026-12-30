"""Proofs by input: reuse the verdict of a test file when none of the inputs it read changed.

A project runner can write per-file traces with HEAVY_INPUT_TRACE_OUT. closure() combines them:
  {"v", "file", "reads": [path], "present": [path that existed when read], "lists": [[dir, glob]],
   "probes": [[dir, name]], "env": [name], "env_all", "runtimes": [python, node], "whole_tree", "why": [reason]}
A proof is one immutable record per test file and run, written only by trusted code with the run's commit:
  {"v", "file", "commit", "ref", "host", "job", "env_class", "closure", "inputs", "env", "outcome", "cases",
   "skips", "skip_ids", "mac"}
`inputs` is the digest of the closure against the Git tree of the commit (inputs()); a closure that read a file the
commit does not hold (generated, ignored or left by another run) is the whole tree: the mode and blob of every read
path ("absent" when the tree has none), the names and modes of every listed folder, the entries a module search could
find. `env` holds the values that the run's environment profile gave the names the closure read (profile()), and the
digest of the whole profile when the run iterated the environment; each runtime that ran adds the names its
interpreter reads at start-up (RUNTIME_ENV). `env_class` is the digest of the operating system, the toolchain (each
interpreter resolved, with its version, and the runner mode: PER_FILE or no class) and the test command (env_class()).

select() decides, from a Git tree only (one `git ls-tree`, no code of the change runs), which test files must run:
  - only proofs of `ref` main whose commit is in the caller's list of verified main commits count, so the run of a
    change can never narrow its own closure;
  - a file runs when no such proof exists, when a closure is the whole tree (also when one host's closure is the
    whole tree at the commit of another host's narrow one), when the inputs digest of every proof differs on the new
    tree, when the environment profile or class differs, when the matching proofs disagree on outcome, case count or
    skipped tests (a host-dependent result), when no matching proof passed with at least one case, or when a canary
    disabled its reuse;
  - CANARY_SHARE (2 in 100) of the reused files, by a hash of the merge commit and the file, are canaries: an idle
    host runs them, and canary_result() disables reuse of the file and writes an alert when the result disagrees.

Environment names whose value is a per-job folder, id or lease (VOLATILE_ENV) are keyed by presence only; a per-job
path in a value is written with a mark (_job_paths()). The store keeps one JSON file per record under STORE folders,
written once by rename, so writers on several hosts never share a file; each record is signed with the store key
(Store, load_key()).
"""
from __future__ import annotations

import hashlib
from collections import defaultdict
from contextlib import suppress
from collections.abc import Callable, Container, Iterable, Iterator, Mapping, Sequence
import hmac
import json
import os
import posixpath
import re
import stat
import subprocess
import tempfile
from fnmatch import fnmatchcase
from pathlib import Path
from typing import NamedTuple, Protocol, TypedDict, cast, final

import test_results

VERSION = 3
CANARY_SHARE = (2, 100)
IMPLICIT_ENV = ("LANG", "LC_ALL", "LC_CTYPE", "TZ", "PATH")
RUNTIME_ENV = {
    "python": (("PYTHONHASHSEED", "PYTHONIOENCODING", "PYTHONUTF8", "PYTHONPATH"), ("PYTHON", "LC_")),
    "node": (("NODE_OPTIONS",), ("NODE_", "LC_", "NPM_CONFIG_")),
}
RUNTIMES = ((".py.jsonl", "python"), (".node.jsonl", "node"), (".hooks.jsonl", "node"))
VOLATILE_ENV = frozenset(("TMPDIR", "TMP", "TEMP", "PWD", "OLDPWD", "SHLVL", "_", "HEAVY_INPUT_TRACE",
                          "HEAVY_INPUT_ROOT", "HEAVY_INPUT_TRACE_OUT", "HEAVY_JOB", "HEAVY_PORT_BASE"))
KEY_BYTES = 32
TRACE_LOADER = "tests/input_trace.mjs"
# Recognize test inputs in the project being checked, including its own runner.
ALWAYS_READ = ("tests/sitecustomize.py", "tests/input_trace.py", "tests/run_files.py")
STORE = ("proofs", "disabled", "alerts")
TREE = "040000"
PACKAGE_ENTRIES = ("__init__.", "index.", "package.json")
PER_FILE = "one test file per process"


def digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


OptionalClosureFields = TypedDict("OptionalClosureFields", {"present": list[str], "runtimes": list[str]}, total=False)
ClosureFields = TypedDict("ClosureFields", {"v": int, "file": str, "reads": list[str], "lists": list[list[str]], "probes": list[list[str]],
                                 "env": list[str], "env_all": bool, "whole_tree": bool, "why": list[str]})
class Closure(ClosureFields, OptionalClosureFields):
    """The closure of one trace, including optional fields from older producers."""


Proof = TypedDict("Proof", {"commit": str, "env_class": str, "closure": Closure, "inputs": str,
                             "env": dict[str, object], "outcome": str, "cases": int, "skips": int, "skip_ids": list[str]})

def file_key(file: object) -> str:
    return digest(file)[:20]


def _clean(path: str) -> str:
    path = posixpath.normpath(path)
    return "" if path == "." else path


def trace_facts(trace_dir: str | Path, why: set[str], runtimes: set[str]) -> Iterable[dict[str, object]]:
    """Read trace files and record missing and malformed trace data."""
    names = sorted(name for name in os.listdir(trace_dir) if name.endswith(".jsonl")) \
        if os.path.isdir(trace_dir) else []
    if not names:
        why.add("no trace of the test process")
    for name in names:
        started = False
        runtimes.update(runtime for suffix, runtime in RUNTIMES if name.endswith(suffix))
        with open(os.path.join(trace_dir, name), encoding="utf-8", errors="replace") as stream:
            for line in stream:
                try:
                    fact = cast(dict[str, object], json.loads(line))
                except ValueError:
                    why.add("a trace line does not parse")
                    continue
                started |= "proc" in fact
                yield fact
        if not started:
            why.add("a trace file without its start line")


def closure(trace_dir: str | Path, file: str) -> Closure:
    """Combine the trace facts into one closure and check for untraced children."""
    reads, present = {_clean(file), *ALWAYS_READ}, set[str]()
    env, runtimes, why = set[str](IMPLICIT_ENV), set[str](), set[str]()
    lists, probes = set[tuple[str, str]](), set[tuple[str, str]]()
    procs, spawns = list[dict[str, object]](), list[dict[str, object]]()
    env_all = False
    for fact in trace_facts(trace_dir, why, runtimes):
        if "proc" in fact:
            procs.append(fact)
        elif "spawn" in fact:
            spawns.append(fact)
        elif "read" in fact:
            path = _clean(cast(str, fact["read"]))
            reads.add(path)
            present.update((path,) if fact.get("exists") else ())
        elif "list" in fact or "probe" in fact:
            target, key, name = (lists, "list", fact.get("glob") or "") if "list" in fact else (probes, "probe", fact["name"])
            target.add((_clean(cast(str, fact[key])), cast(str, name)))
        elif "env" in fact:
            env.add(cast(str, fact["env"]))
        elif "env_all" in fact:
            env_all = True
        elif "whole" in fact:
            why.add(str(fact["whole"])[:200])
        else:
            why.add("an unknown trace line")
    why.update(started_untraced(procs, spawns))
    for runtime in runtimes:
        env.update(RUNTIME_ENV[runtime][0])
    return {"v": VERSION, "file": _clean(file), "reads": sorted(reads), "present": sorted(present),
            "lists": [list(row) for row in sorted(lists)], "probes": [list(row) for row in sorted(probes)], "env": sorted(env),
            "env_all": env_all, "runtimes": sorted(runtimes), "whole_tree": bool(why), "why": sorted(why)}


def group_images(rows: Iterable[dict[str, object]], key: str) -> dict[object, list[dict[str, object]]]:
    groups: dict[object, list[dict[str, object]]] = defaultdict(list)
    for row in rows:
        groups[row[key]].append(row)
    return groups


def started_untraced(procs: Sequence[dict[str, object]], spawns: Sequence[dict[str, object]]) -> list[str]:
    """Why the children of traced processes do not pair one to one with their {"spawn"} lines, or [].

    Start lines are grouped by process. The exec spawns of one process form a chain of images: each image that
    replaced itself needs a later one, so at least one of its images did not exec, and that image ran the program
    of an exec spawn. A process whose first exec image has no start line is a forked copy of its parent (its
    spawn carries the parent's image), so only its own chain accounts for it. Every other spawn claims a distinct
    child process that ran its program ("exe"); a "system" program (the macOS /usr/bin/python3 stub) may hand
    over to another interpreter. A traced child that nothing accounts for could stand in for an untraced one."""
    images = group_images((proc for proc in procs if "image" in proc), "proc")
    execs = group_images((spawn for spawn in spawns if spawn.get("exec")), "pid")

    def runs(spawn: Mapping[str, object], lines: Sequence[dict[str, object]]) -> bool:
        return bool(spawn.get("system")) or any(line.get("exe") == spawn.get("exe") for line in lines)

    forked: set[object] = set()
    for pid, chain in execs.items():
        lines = images.get(pid, [])
        replaced = {spawn["image"] for spawn in chain}
        last = [line for line in lines if line["image"] not in replaced]
        missing = replaced - {line["image"] for line in lines}
        if not last or not any(runs(spawn, last) for spawn in chain) \
                or len(missing) > 1:
            return ["a started child wrote no trace"]
        forked.update((pid,) if missing else ())
    claimed: set[object] = set()
    for spawn in sorted((spawn for spawn in spawns if not spawn.get("exec")), key=lambda spawn: bool(spawn.get("system"))):
        found = next((pid for pid, lines in sorted(images.items(), key=lambda item: cast(int, item[0]))
                      if pid not in claimed | forked and any(line.get("ppid") == spawn["pid"] for line in lines)
                      and runs(spawn, lines)), None)
        if found is None:
            return ["a started child wrote no trace"]
        claimed.add(found)
    children = {pid for pid, lines in images.items()
                if any(line.get("ppid") in images and line.get("ppid") != pid for line in lines)}
    return ["a traced child started without a spawn record"] if children - claimed - forked else []


@final
class Tree:
    """The entries of one Git tree: {path: (mode, object)}, folders included, and the children of each folder."""

    def __init__(self, entries: Mapping[str, tuple[str, str]]) -> None:
        self.entries = entries
        self.children: dict[str, list[tuple[str, str, str]]] = {}
        for path, (mode, oid) in entries.items():
            folder, name = posixpath.split(path)
            self.children.setdefault(folder, []).append((name, mode, oid))
        self.children.setdefault("", [])
        for rows in self.children.values():
            rows.sort()

    def entry(self, path: str) -> str | list[str]:
        """Mode and blob of a file; a folder only as a folder (what is read inside it is keyed by its own path)."""
        found = self.entries.get(path) if path != "" else (TREE,)
        return ([TREE] if found[0] == TREE else list(found)) if found else "absent"

    def listing(self, folder: str, glob: str) -> str | list[list[str | bool]]:
        """Names and modes of a folder; with a unittest pattern, the matching files, the subfolders and whether
        each subfolder is a package (discovery recurses only into packages)."""
        if folder not in self.children:
            return "absent" if folder not in self.entries else []
        return [[name, mode, posixpath.join(folder, name, "__init__.py") in self.entries]
                if glob and mode == TREE else [name, mode] for name, mode, _ in self.children[folder]
                if not glob or mode == TREE or fnmatchcase(name, glob)]

    def probe(self, folder: str, name: str) -> list[list[object]]:
        """The entries of a folder that a search for module `name` could find: NAME, NAME.* and NAME/ (a file with
        its blob, since an extension module is loaded without an open; a folder with the entries that make it a
        package: __init__.*, index.* and package.json, which the import systems stat without a traced call)."""
        rows: list[list[object]] = []
        for child, mode, oid in self.children.get(folder, ()):
            if child == name or child.startswith(name + "."):
                inner = self.children.get(posixpath.join(folder, child), ())
                content = [list(row) for row in inner if row[0].startswith(PACKAGE_ENTRIES)] if mode == TREE else oid
                rows.append([child, mode, content])
        return rows


def git_tree(git_dir: str, commit: str, run: Callable[..., subprocess.CompletedProcess[bytes]] = subprocess.run) -> Tree:
    """The Tree of a commit from one `git ls-tree`: the only command selection runs."""
    raw = run(["git", "--git-dir", os.fspath(git_dir), "ls-tree", "-r", "-t", "-z", "--full-tree", commit],
              capture_output=True, check=True, timeout=300).stdout
    entries: dict[str, tuple[str, str]] = {}
    for row in filter(None, os.fsdecode(raw).split("\0")):
        meta, path = row.split("\t", 1)
        mode, _, oid = meta.split()
        entries[path] = (mode, oid)
    return Tree(entries)


def inputs(found: Closure, tree: Tree) -> str:
    """Digest of a closure's inputs on a tree."""
    rows: list[list[object]] = [["read", path, tree.entry(path)] for path in found["reads"]]
    rows.extend(["list", folder, glob, tree.listing(folder, glob)] for folder, glob in found["lists"])
    rows.extend(["probe", folder, name, tree.probe(folder, name)] for folder, name in found["probes"])
    return digest(rows)


def _job_paths(env: Mapping[str, str], root: str | Path) -> list[tuple[re.Pattern[str], str]]:
    """(pattern, mark) pairs that make a path of one job the same in every job. Each mark replaces only a per-job
    prefix that ends at a path boundary: the job's temporary folder, the repository root and the start of a path under
    HOME, longest first so a folder inside another keeps its own mark, then the macOS per-user temporary folder, the
    job id, and the random name of the nested-heavy relay folder in the temporary folder (router/remote/nested_heavy.py).
    HOME itself, every other folder name and every other part of a value keep their text."""
    end = r"(?=[/:\s]|$)"
    prefixes = [(env.get("TMPDIR", "").rstrip("/"), end, "<tmp>"), (os.path.normpath(root), end, "<root>"),
                (env.get("HOME", "").rstrip("/"), "/", "<home>/")]
    marks = [(re.escape(path) + tail, mark) for path, tail, mark in sorted(prefixes, key=lambda item: -len(item[0]))
             if path]
    marks.append((r"/(?:private/)?var/folders/[^/:\s]+/[^/:\s]+/", "<user-tmp>/"))
    if job := env.get("HEAVY_JOB"):
        marks.append((re.escape(job), "<job>"))
    marks.append((r"<tmp>/nested-heavy-[A-Za-z0-9_]+" + end, "<tmp>/nested-heavy-*"))
    return [(re.compile(pattern), mark) for pattern, mark in marks]


def profile(env: Mapping[str, str], root: str | Path) -> dict[str, str]:
    """The environment of a test process as keyed, each value as a short digest (a profile holds no secret): volatile
    names (a per-job folder, id or port lease) by presence, per-job paths as in _job_paths(), the tracer's own
    loader left out of NODE_OPTIONS."""
    marks = _job_paths(env, root)
    out: dict[str, str] = {}
    for name, value in env.items():
        if name in VOLATILE_ENV:
            value = "<set>"
        else:
            if name == "NODE_OPTIONS":
                value = " ".join(word for word in value.split() if not word.endswith(TRACE_LOADER))
                if not value:
                    continue
            for pattern, mark in marks:
                value = pattern.sub(mark, value)
        out[name] = digest(value)[:16]
    return out


def env_values(found: Closure, env_profile: Mapping[str, object]) -> dict[str, object]:
    """The profile values of the names the closure read, and of every name an interpreter of the closure reads at
    start-up before a tracer runs (RUNTIME_ENV prefixes), so a new PYTHONWARNINGS or NODE_PATH is a change."""
    prefixes = tuple(prefix for runtime in found.get("runtimes", ()) for prefix in RUNTIME_ENV[runtime][1])
    names = set(found["env"]) | {name for name in env_profile if name.startswith(prefixes)}
    values = {name: env_profile.get(name) for name in names if name not in VOLATILE_ENV}
    if found["env_all"]:
        values["*"] = digest(sorted(env_profile.items()))
    return values


def env_class(os_name: str | Sequence[str], toolchain: Mapping[str, object], command: Sequence[str]) -> str:
    if toolchain["runner"] != PER_FILE:
        raise ValueError("proofs need a runner of %s, not the toolchain %r" % (PER_FILE, toolchain))
    return digest({"os": os_name, "toolchain": toolchain, "command": list(command)})


def load_key(path: str | Path) -> bytes:
    """The store key: KEY_BYTES in a file of this user that no group or other user may read, not a link. Only the
    gate, batch and bisect controllers hold it; a test process gets neither the key nor its path."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as stream:
        status = os.fstat(stream.fileno())
        key = stream.read(KEY_BYTES + 1)
    if status.st_uid != os.getuid() or stat.S_IMODE(status.st_mode) & 0o077 or len(key) != KEY_BYTES:
        raise OSError("proof store key %s is not a private %d-byte file of this user" % (path, KEY_BYTES))
    return key


@final
class Store:
    """One JSON file per record: proofs/<file key>/<digest>.json, disabled/<file key>.json, alerts/<digest>.json.
    Each record carries "mac", an HMAC-SHA256 with the store key of the rest of the record. Proofs and alerts without
    a valid mac do not exist for the reader, so a process that can write the folder but lacks the key cannot add a
    proof that select() trusts. A test that runs as the user of the key and the store can still read the key or remove
    records, so before select() has a caller the key, the store and the trace folders must belong to a user that tests
    do not run as. Any disable record disables, signed or not, and so does an unreadable one: it can only make a file
    run."""

    def __init__(self, root: str | Path, key: bytes) -> None:
        self.root, self.key = os.fspath(root), key

    def _mac(self, record: Mapping[str, object]) -> str:
        body = json.dumps({name: value for name, value in record.items() if name != "mac"}, sort_keys=True,
                          separators=(",", ":")).encode()
        return hmac.new(self.key, body, hashlib.sha256).hexdigest()

    def _signed(self, record: dict[str, object]) -> bool:
        mac = record.get("mac")
        return isinstance(mac, str) and mac.isascii() and hmac.compare_digest(mac, self._mac(record))

    def _write(self, relpath: str, record: dict[str, object]) -> str:
        from io_state import sync_folder

        path = os.path.join(self.root, relpath)
        if os.path.exists(path):
            return path
        folder = os.path.dirname(path)
        os.makedirs(folder, exist_ok=True)
        fd, temp = tempfile.mkstemp(dir=folder, prefix=".tmp-")
        try:
            with os.fdopen(fd, "w") as stream:
                json.dump(dict(record, mac=self._mac(record)), stream, sort_keys=True)
                stream.flush()
                os.fsync(stream.fileno())
            os.chmod(temp, 0o644)
            os.replace(temp, path)
        except BaseException:
            os.unlink(temp)
            raise
        for directory in (folder, os.path.dirname(folder)):
            sync_folder(directory)
        return path

    def _read_all(self, folder: str) -> list[dict[str, object]]:
        from io_state import read_object

        folder = os.path.join(self.root, folder)
        names = sorted(os.listdir(folder)) if os.path.isdir(folder) else []
        paths = (os.path.join(folder, name) for name in names if name.endswith(".json"))
        return [record for path in paths if os.path.isfile(path) and self._signed(record := read_object(path))]

    def add_proof(self, proof: dict[str, object]) -> str:
        return self._write(os.path.join("proofs", file_key(proof["file"]), digest(proof)[:32] + ".json"), proof)

    def proofs(self, file: str) -> list[dict[str, object]]:
        return self._read_all(os.path.join("proofs", file_key(file)))

    def disabled(self, file: str) -> dict[str, object] | None:
        path = os.path.join(self.root, "disabled", file_key(file) + ".json")
        if not os.path.lexists(path):
            return None
        unreadable: dict[str, object] = {"kind": "unreadable disable record"}
        if os.path.isfile(path):
            with suppress(OSError, ValueError), open(path, encoding="utf-8") as stream:
                record = cast(object, json.load(stream))
                if isinstance(record, dict):
                    return cast("dict[str, object]", record)
        return unreadable

    def alert(self, alert: dict[str, object]) -> None:
        """Disable reuse first: a crash before the alert is written still leaves the file running."""
        self._write(os.path.join("disabled", file_key(alert["file"]) + ".json"), alert)
        self._write(os.path.join("alerts", digest(alert)[:32] + ".json"), alert)

    def alerts(self) -> list[dict[str, object]]:
        return self._read_all("alerts")


def proof(result: dict[str, object], *, commit: str, ref: str, host: str, job: str | None, klass: str,
          tree: Tree, env_profile: Mapping[str, object]) -> dict[str, object]:
    """The proof of one traced file result {"file", "closure", "outcome", "cases", "skips", "skip_ids"} at
    `commit`, whose Tree is `tree`, from heavy job `job` on `host`: the names and outcomes of the per-file records of
    router/test_results.py, so gate, batch and bisect runs join one store on (file, job)."""
    if result["outcome"] not in test_results.OUTCOMES:
        raise ValueError("outcome %r is not one of %s" % (result["outcome"], ", ".join(test_results.OUTCOMES)))
    found = cast(Closure, result["closure"])
    untracked = [path for path in found.get("present", ()) if tree.entry(path) == "absent"]
    if untracked:
        found = found.copy()
        found["whole_tree"] = True
        found["why"] = sorted(set(found["why"]) | {
            "it read %d paths that are not in the commit, such as %s" % (len(untracked), untracked[0])})
    return {"v": VERSION, "file": found["file"], "commit": commit, "ref": ref, "host": host, "job": job,
            "env_class": klass, "closure": found, "inputs": inputs(found, tree), "env": env_values(found, env_profile),
            "outcome": result["outcome"], "cases": result["cases"], "skips": result["skips"],
            "skip_ids": sorted(cast(Iterable[str], result.get("skip_ids") or ()))}


class Selection(NamedTuple):
    run: tuple[str, ...]
    reused: dict[str, str]
    canaries: tuple[str, ...]
    why: dict[str, str]


def is_canary(merge: str, file: str) -> bool:
    picked = int(hashlib.sha256(("%s\0%s" % (merge, file)).encode()).hexdigest()[:8], 16) % CANARY_SHARE[1]
    return picked < CANARY_SHARE[0]


def matching_inputs(proofs: Iterable[Proof], tree: Tree) -> Iterator[Proof]:
    cache: dict[str, str] = {}
    for one in proofs:
        found = one["closure"]
        key = digest(found)
        if key not in cache:
            cache[key] = inputs(found, tree)
        if cache[key] == one["inputs"]:
            yield one


def decide(file: str, proofs: Iterable[dict[str, object]], tree: Tree, klass: str, env_profile: Mapping[str, object],
           main_commits: Container[object]) -> tuple[dict[str, object] | None, str]:
    """(proof reused, or None, and why the file runs)."""
    trusted = [cast(Proof, cast(object, one)) for one in proofs if one.get("v") == VERSION and one.get("ref") == "main"
               and one.get("commit") in main_commits and one.get("file") == file]
    if not trusted:
        return None, "no proof from a verified main run"
    same_class = [one for one in trusted if one["env_class"] == klass]
    if not same_class:
        return None, "no proof for this operating system, toolchain and command"
    narrow = [one for one in same_class if not one["closure"]["whole_tree"]]
    if not narrow:
        return None, "its closure is the whole tree: " + "; ".join(same_class[0]["closure"]["why"][:3])
    whole_at = {one["commit"] for one in same_class if one["closure"]["whole_tree"]}
    if any(one["commit"] in whole_at for one in narrow):
        return None, "its closure is the whole tree on one host and narrow on another (host-dependent)"
    matching = list(matching_inputs(narrow, tree))
    if not matching:
        return None, "an input changed"
    matching = [one for one in matching if one["env"] == env_values(one["closure"], env_profile)]
    if not matching:
        return None, "an environment value it reads changed"
    if len({(one["outcome"], one["cases"], tuple(one["skip_ids"]), one["skips"]) for one in matching}) > 1:
        return None, "the proofs disagree (host-dependent result)"
    best = matching[0]
    if best["outcome"] != "pass" or not best["cases"]:
        return None, "the proof is %s with %s cases" % (best["outcome"], best["cases"])
    return cast("dict[str, object]", cast(object, best)), ""


def select(store: Store, files: Iterable[str], tree: Tree, *, klass: str, env_profile: Mapping[str, object],
           main_commits: Iterable[str], merge: str) -> Selection:
    """The Selection of candidate test files for the merge tree `tree` (git_tree() of commit `merge`)."""
    verified: frozenset[object] = frozenset(main_commits)
    run, canaries = list[str](), list[str]()
    reused, why = dict[str, str](), dict[str, str]()
    for file in sorted(set(files)):
        best, reason = ((None, "a canary disabled reuse") if store.disabled(file) is not None
                        else decide(file, store.proofs(file), tree, klass, env_profile, verified))
        if best is None:
            run.append(file)
            why[file] = reason
            continue
        reused[file] = digest(best)
        if is_canary(merge, file):
            canaries.append(file)
    return Selection(tuple(run), reused, tuple(canaries), why)


class Alerts(Protocol):
    def alert(self, row: dict[str, object], /) -> None: ...


def canary_result(store: Alerts, file: str, reused_proof: dict[str, object], observed: dict[str, object], *,
                  merge: str, host: str) -> dict[str, object] | None:
    """Compare a canary run {"outcome", "cases", "skips", "skip_ids"} with the reused proof. On a difference,
    disable reuse of the file and return the alert record; else None."""
    expected = {"outcome": reused_proof["outcome"], "cases": reused_proof["cases"], "skips": reused_proof["skips"],
                "skip_ids": sorted(cast(Iterable[str], reused_proof["skip_ids"]))}
    seen = {"outcome": observed["outcome"], "cases": observed.get("cases"), "skips": observed["skips"],
            "skip_ids": sorted(cast(Iterable[str], observed.get("skip_ids") or ()))}
    if seen == expected:
        return None
    alert = {"v": VERSION, "kind": "canary-mismatch", "file": file, "merge": merge, "host": host,
             "proof": digest(reused_proof), "proof_commit": reused_proof["commit"], "expected": expected,
             "observed": seen}
    store.alert(alert)
    return alert
