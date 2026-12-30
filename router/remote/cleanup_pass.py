"""The host cleanup core: the delete of a cleanup pass, the unchanged-entry test, and reap(), the one loop and guard
order of the runner reapers. heavy embeds this file in the installed runner at CLEANUP_PASS_ANCHOR, so it has no
__future__ import. Python 3.9, standard library only."""
import os
import re
import stat
import subprocess
from contextlib import AbstractContextManager, ExitStack, nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from collections.abc import Iterable, Mapping
from typing import Callable, Literal, NoReturn, Optional, Union, cast

CLEANUP_PASS_ANCHOR = 'if "CleanupPass" not in globals():'


def embed_cleanup_pass(source: str) -> str:
    if CLEANUP_PASS_ANCHOR not in source:
        return source
    return source.replace(CLEANUP_PASS_ANCHOR, Path(__file__).read_text() + "\n\n" + CLEANUP_PASS_ANCHOR, 1)


def same_entry(before: os.stat_result, after: os.stat_result) -> bool:
    """True when two lstat results are one unchanged entry: same device, inode and mtime."""
    return (before.st_dev, before.st_ino, before.st_mtime_ns) == (after.st_dev, after.st_ino, after.st_mtime_ns)


DELETE_ERRORS = (OSError, LookupError, ValueError, TypeError, AttributeError, RuntimeError, subprocess.SubprocessError)


@dataclass(frozen=True)
class CleanupTools:
    """The runner helpers a delete uses: mount check, du size in bytes (None when unknown), du size in GB, and
    rm_tree with its copy guards."""
    contains_mount: Callable[[str], bool]
    size_bytes: Callable[[list[str], int], Optional[int]]
    du_gb: Callable[[str], float]
    rm_tree: Callable[..., object]


@dataclass
class CleanupPass:
    """delete() removes a copy, a dependency cache or another tree, and records it as a row in deleted, or the reason
    it stays in errors. A link to a folder goes to rm_tree, which keeps it."""
    deleted: list[dict[str, object]]
    errors: list[str]
    req: Mapping[str, object]
    dry: bool
    claims: set[str]
    now: float
    tools: CleanupTools

    def delete(self, path: str, reason: str, kind: str, extra: Optional[Mapping[str, object]] = None) -> float:
        """-> the GB freed (or that a dry run would free); 0.0 when the path stays."""
        if self.tools.contains_mount(path):
            self.errors.append(f"tree contains a mount: {path}")
            return 0.0
        measured = self.tools.size_bytes([path], 300) if kind == "copy" else None
        if kind == "copy" and measured is None:
            self.errors.append(f"copy size unavailable: {path}")
            return 0.0
        gb = measured / 1e9 if measured is not None else self.tools.du_gb(path)
        row: dict[str, object] = {"kind": kind, "name": os.path.basename(path), "reason": reason, "gb": round(gb, 2)}
        row.update({"bytes": measured} if measured is not None else {}, **(extra or {}))
        if kind == "copy" and not os.path.isdir(path) and not os.path.islink(path):
            self.errors.append(f"copy is no longer a folder: {path}")
            return 0.0
        try:
            if not self.dry:
                self.remove(path, kind)
        except DELETE_ERRORS as error:
            self.errors.append(f"{path}: {error}")
            return 0.0
        self.deleted.append(row)
        return gb

    def mac_bytecode(self, home: str, tmp: str) -> None:
        cache = Path(home) / "Library/Caches/com.apple.python"
        roots = [cache / home.lstrip("/") / "compute-router.noindex"]
        for parent, pattern in ((cache / "tmp", r"cr-[0-9a-f]{8}"),
                                (cache / tmp.lstrip("/"), r"compute-router-job-[0-9]{14}-[0-9a-f]{4}")):
            if parent.is_dir() and parent.resolve() == parent:
                roots.extend(path for path in parent.iterdir() if re.fullmatch(pattern, path.name))
        for root in roots:
            self._mac_files(root, diagnostics=False)

    def mac_runner_logs(self, runner_jobs: Optional[str]) -> None:
        if runner_jobs and Path(runner_jobs).parts[-2:] == ("tmp", "jobs"):
            runner = Path(runner_jobs).parent.parent
            marker = runner / ".runner"
            if (runner.is_dir() and runner.resolve() == runner and runner.stat().st_uid == os.getuid()
                    and marker.is_file() and not marker.is_symlink() and marker.stat().st_uid == os.getuid()):
                self._mac_files(runner / "_diag", diagnostics=True)

    def _mac_files(self, root: Path, *, diagnostics: bool) -> None:
        # Pin each ancestor without following links. Keep personal files even inside a job's cache.
        if not root.is_absolute() or ".." in root.parts:
            return
        try:
            with ExitStack() as stack:
                fd: Optional[int] = None
                for part in root.parts:
                    fd = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
                    _ = stack.callback(os.close, fd)
                assert fd is not None
                self._sweep_mac_folder(root, fd, diagnostics=diagnostics)
        except (FileNotFoundError, NotADirectoryError):
            return
        except OSError as error:
            self.errors.append(f"{root}: {error}")

    def _sweep_mac_folder(self, root: Path, fd: int, *, diagnostics: bool) -> None:
        pattern = re.compile(r"(Runner|Worker)_[0-9]{8}-[0-9]{6}-utc\.log" if diagnostics else r".+\.pyc")
        min_age = (7 if diagnostics else 1) * 86400
        device = os.fstat(fd).st_dev
        size = count = 0
        for _, dirs, files, folder in os.fwalk(".", dir_fd=fd):
            owner = os.fstat(folder)
            if diagnostics:
                dirs.clear()
            if owner.st_uid != os.getuid() or owner.st_dev != device:
                dirs.clear()
                continue
            for name in files:
                if not pattern.fullmatch(name):
                    continue
                info = os.stat(name, dir_fd=folder, follow_symlinks=False)
                if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_nlink != 1
                        or self.now - info.st_mtime <= min_age):
                    continue
                if not self.dry:
                    if not same_entry(info, os.stat(name, dir_fd=folder, follow_symlinks=False)):
                        continue
                    os.unlink(name, dir_fd=folder)
                if diagnostics:
                    self.deleted.append(dict(kind="runner-log", name=name, path=str(root / name), bytes=info.st_size,
                                             reason="GitHub runner log older than seven days"))
                else:
                    size += info.st_size
                    count += 1
        if count:
            self.deleted.append(dict(kind="job-bytecode", name=root.name, path=str(root), bytes=size, count=count,
                                     reason="Router job bytecode older than 24 hours"))

    def remove(self, path: str, kind: str) -> None:
        if os.path.isdir(path):
            self.remove_tree(path, kind)
        elif kind != "copy" or os.path.islink(path):
            os.unlink(path)
        else:
            raise RuntimeError("copy is no longer a folder; kept")

    def remove_tree(self, path: str, kind: str) -> None:
        copy = kind == "copy"
        prerequisites = self.req.get("wt_prerequisites")
        idle = self.req.get("wt_min_idle_s", 0)
        self.tools.rm_tree(path, min_idle_s=float(idle) if copy and isinstance(idle, (int, float)) else 0,
                           claims_snapshot=self.claims if copy else None,
                           prerequisite=cast("dict[str, object]", prerequisites).get(os.path.basename(path))
                           if copy and isinstance(prerequisites, dict) else None,
                           cache_scan_started=self.now if kind == "nmcache" else None)


Refusal = Literal["skip", "busy", "error"]
Verdict = Literal["go", "skip", "busy"]


def assert_never(value: NoReturn) -> NoReturn:
    """router/typed.py's check, here because the installed runner embeds this file alone."""
    raise AssertionError(f"unhandled variant: {value!r}")


class Held(Exception):
    """A guard refused an entry; reap() reports the message as it is."""


@dataclass(frozen=True)
class Found:
    """A scanned entry: its path, report name, the job its name holds ("" for none) and its lstat."""
    path: str
    name: str
    job: str
    info: os.stat_result

    @property
    def identity(self) -> tuple[int, int]:
        return self.info.st_dev, self.info.st_ino


@dataclass(frozen=True)
class Target:
    """The policy row of a reaper target. A mount or process guard skips the entry, reports it busy, or is an error.
    size: lstat size, allocated blocks or du; an unknown du size skips, is an error, or counts as zero."""
    kind: str
    label: str
    shape: Literal["dir", "file"]
    own_only: bool = False
    age: Literal["entry", "tree"] = "entry"
    mount: Union[Refusal, Literal["off"]] = "skip"
    process: Literal["skip", "busy"] = "skip"
    size: Literal["none", "file", "blocks", "tree"] = "none"
    unknown_size: Literal["skip", "error", "zero"] = "skip"


@dataclass(frozen=True)
class Probes:
    contains_mount: Callable[[str], bool]
    size_bytes: Callable[[list[str], int], Optional[int]]
    newest_mtime: Callable[[str], float]


@dataclass(frozen=True)
class Removed:
    found: Found
    size: Optional[int]


@dataclass(frozen=True)
class Rules:
    """One reaper run: keep is the owner check, busy the process check, still the last check before remove, and lock
    is held from the age check to the remove."""
    target: Target
    min_age_s: float
    remove: Callable[[Removed], object]
    keep: Callable[[Found], Verdict] = lambda _: "go"
    busy: Callable[[Found], bool] = lambda _: False
    still: Callable[[Found], Verdict] = lambda _: "go"
    lock: Callable[[Found], AbstractContextManager[object]] = lambda _: nullcontext()
    size_timeout_s: int = 30


@dataclass
class Swept:
    kind: str
    removed: list[Removed] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    kept_busy: list[str] = field(default_factory=list)

    def rows(self, reason: str) -> list[dict[str, object]]:
        """The host cleanup deletion rows: kind, name, reason, and gb and bytes when measured."""
        return [{"kind": self.kind, "name": one.found.name, "reason": reason}
                if one.size is None else {"kind": self.kind, "name": one.found.name, "reason": reason,
                                          "gb": round(one.size / 1e9, 2), "bytes": one.size}
                for one in self.removed]


def scanned(path: str, name: Optional[str] = None, job: str = "") -> list[Found]:
    """[Found] of path as it is now (a link is not followed), or [] when it is gone or cannot be read."""
    try:
        return [Found(path, path if name is None else name, job, os.lstat(path))]
    except OSError:
        return []


def files_open(lsof: list[str], path: str, timeout_s: int) -> bool:
    """True while lsof lists an open file under path; Held when lsof cannot tell."""
    check = subprocess.run([*lsof, path], capture_output=True, text=True, timeout=timeout_s, check=False)
    if check.returncode == 0 or check.stdout.strip():
        return True
    if check.returncode != 1 or check.stderr.strip():
        raise Held(f"open-file check failed: {path}")
    return False


REAP_ERRORS = (OSError, ValueError, TypeError, RuntimeError, subprocess.SubprocessError)


def reap(entries: Iterable[Found], rules: Rules, probes: Probes, *, dry: bool, now: float) -> Swept:
    """Run one reaper over entries: each entry is removed, kept, kept busy, or reported in errors as "<path>: <error>"
    (a Held message as it is). A dry run removes nothing and reports the same."""
    swept = Swept(rules.target.kind)
    for entry in entries:
        try:
            outcome = judge(entry, rules, probes, dry=dry, now=now)
        except Held as held:
            swept.errors.append(str(held))
            continue
        except BlockingIOError:
            outcome = "busy"
        except FileNotFoundError as error:
            if os.path.lexists(entry.path):
                swept.errors.append(f"{entry.path}: {error}")
            continue
        except REAP_ERRORS as error:
            swept.errors.append(f"{entry.path}: {error}")
            continue
        if isinstance(outcome, Removed):
            swept.removed.append(outcome)
        elif outcome == "busy":
            swept.kept_busy.append(entry.path)
    return swept


def judge(entry: Found, rules: Rules, probes: Probes, *, dry: bool, now: float) -> Union[Removed, Verdict]:
    target, info = rules.target, entry.info
    shaped = stat.S_ISDIR(info.st_mode) if target.shape == "dir" else stat.S_ISREG(info.st_mode)
    if not shaped or (target.own_only and info.st_uid != os.getuid()):
        return "skip"
    with rules.lock(entry):
        verdict = admit(entry, rules, probes, now)
        return settle(entry, rules, probes, dry=dry) if verdict == "go" else verdict


def admit(entry: Found, rules: Rules, probes: Probes, now: float) -> Verdict:
    """The age, owner, mount and process guards, in that order."""
    target = rules.target
    newest = entry.info.st_mtime if target.age == "entry" else probes.newest_mtime(entry.path)
    if now - newest < rules.min_age_s:
        return "skip"
    verdict = rules.keep(entry)
    if verdict == "go":
        verdict = guarded(target, entry, probes)
    if verdict == "go" and rules.busy(entry):
        verdict = refuse(target.process, f"{target.label} is busy: {entry.path}")
    return verdict


def settle(entry: Found, rules: Rules, probes: Probes, *, dry: bool) -> Union[Removed, Verdict]:
    """Measure, check that the entry is unchanged, unmounted and still free, then remove it unless dry."""
    target = rules.target
    size = measure(target, entry, probes, rules.size_timeout_s)
    if size is None and target.size == "tree" and target.unknown_size != "zero":
        if target.unknown_size == "error":
            raise RuntimeError("size unavailable")
        return "skip"
    current = os.lstat(entry.path)
    if not same_entry(entry.info, current) or (target.shape == "file" and current.st_size != entry.info.st_size):
        return "skip"
    verdict = guarded(target, entry, probes)
    if verdict == "go":
        verdict = rules.still(entry)
    if verdict != "go":
        return verdict
    removed = Removed(entry, size)
    if not dry:
        rules.remove(removed)
    return removed


def guarded(target: Target, entry: Found, probes: Probes) -> Verdict:
    if target.mount == "off" or not probes.contains_mount(entry.path):
        return "go"
    return refuse(target.mount, f"{target.label} contains a mount: {entry.path}")


def refuse(guard: Refusal, message: str) -> Verdict:
    if guard == "error":
        raise Held(message)
    if guard == "busy" or guard == "skip":
        return guard
    assert_never(guard)


def measure(target: Target, entry: Found, probes: Probes, timeout_s: int) -> Optional[int]:
    size = target.size
    if size == "none":
        return None
    if size == "file":
        return entry.info.st_size
    if size == "blocks":
        return entry.info.st_blocks * 512
    if size == "tree":
        return probes.size_bytes([entry.path], timeout_s)
    assert_never(size)
