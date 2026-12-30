"""Coordinate copy reservations and concurrent seed checkouts on a job host."""
import fcntl
import hashlib
import json
import os
import stat
from collections.abc import Container, Generator, Iterable, Mapping
from contextlib import AbstractContextManager, contextmanager, suppress
from pathlib import Path
import time
from typing import Callable, Optional, TextIO, cast


COPY_STAGE_MARK = "# Copy stage helper embedded by Heavy."


def embed_copy_stage(source: str) -> str:
    if COPY_STAGE_MARK not in source:
        return source
    return source.replace(COPY_STAGE_MARK, Path(__file__).read_text(), 1)


GIT_SEED_CHECKOUT_SLOTS = 4     # at most this many seed checkouts (file hashing) at once on a host
UNACKNOWLEDGED_OUTPUT_RETENTION_S = 7 * 86400


@contextmanager
def git_seed_checkout_slot(base: str, wait_s: float = 600) -> Generator[int, None, None]:
    """One of GIT_SEED_CHECKOUT_SLOTS host-wide checkout slots (flock on mirrors/.checkout-slot-N.lock)."""
    folder = os.path.join(base, "mirrors")
    os.makedirs(folder, exist_ok=True)
    deadline = time.monotonic() + wait_s
    while True:
        for n in range(GIT_SEED_CHECKOUT_SLOTS):
            handle = open(os.path.join(folder, ".checkout-slot-%d.lock" % n), "a")
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                handle.close()
                continue
            try:
                yield n
            finally:
                handle.close()
            return
        if time.monotonic() > deadline:
            raise RuntimeError("seed checkout slots busy")
        time.sleep(0.3)


def flock_until(stream: TextIO, mode: int, wait_s: float, poll_s: float) -> None:
    deadline = time.monotonic() + wait_s
    while True:
        try:
            fcntl.flock(stream, mode | fcntl.LOCK_NB)
            return
        except BlockingIOError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(poll_s)


@contextmanager
def copy_name_lock(owners: str, name: object, shared: bool = False, reserving: bool = False) -> Generator[TextIO, None, None]:
    """Serialize copy readers, reservation, and removal. Keep the lock file across generations."""
    if not isinstance(name, str) or not name or name in (".", "..") or os.path.basename(name) != name or "\0" in name:
        raise ValueError("invalid copy name")
    directory = os.path.join(owners, ".copy-locks")
    os.makedirs(directory, exist_ok=True)
    if os.path.islink(directory):
        raise ValueError("copy lock directory is a symlink")
    key = hashlib.sha256(name.encode("utf-8", "surrogateescape")).hexdigest()
    fd = os.open(os.path.join(directory, key + ".lock"), os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a") as stream:
        try:
            flock_until(stream, fcntl.LOCK_SH if shared else fcntl.LOCK_EX, 0 if reserving else 30, 0.05)
        except BlockingIOError:
            if reserving:
                raise RuntimeError("HEAVY_COPY_BUSY: %s: copy lock held" % name) from None
            raise
        yield stream


def copy_collection_pending(record: Mapping[str, object]) -> object:
    """Older owner records can lack the flag even when the caller requested copy-back."""
    return (record.get("state") == "finished" and not record.get("outputs_saved")
            and record.get("copy_outputs_pending", True))


def pending_copy_blocks_reserve(record: Mapping[str, object], now: float, owner_fd: int, detached_dir: Callable[[str], str]) -> bool:
    """Reusing a shared name can replace the files a late caller expects to recover."""
    if not copy_collection_pending(record):
        return False
    if "finished_at" in record:
        finished_at = record["finished_at"]
    else:
        owner = os.fstat(owner_fd)
        finished_at = owner.st_mtime if stat.S_ISREG(owner.st_mode) else None
    if (type(finished_at) not in (int, float)
            or not 0 < cast(float, finished_at) <= now - UNACKNOWLEDGED_OUTPUT_RETENTION_S):
        return True
    return detached_lease_live(record, now, detached_dir)


def detached_lease_live(record: Mapping[str, object], now: float, detached_dir: Callable[[str], str]) -> bool:
    try:
        lease = os.stat(os.path.join(detached_dir(cast(str, record["job"])), "lease"), follow_symlinks=False)
    except FileNotFoundError:
        return False
    except (OSError, KeyError, TypeError, ValueError):
        return True
    lease_s = record.get("lease_s", 1260)
    return not (stat.S_ISREG(lease.st_mode) and type(lease_s) in (int, float)
                and 0 < cast(float, lease_s) <= now - lease.st_mtime)


def copy_owner_blockers(owners: str, name: str, job: str, now: float, detached_dir: Callable[[str], str], expired: Optional[list[object]]) -> list[object]:
    blockers: list[object] = []
    for entry in os.scandir(owners):
        if not entry.name.endswith(".json") or not entry.is_file(follow_symlinks=False):
            continue
        with suppress(FileNotFoundError), os.fdopen(os.open(entry.path, os.O_RDONLY | os.O_NOFOLLOW)) as source:
            record = cast("dict[str, object]", json.load(source))
            if record.get("job") == job or record.get("wt_name") != name:
                continue
            if record.get("state") in ("reserved", "running") or pending_copy_blocks_reserve(
                    record, now, source.fileno(), detached_dir):
                blockers.append(record["job"])
            elif expired is not None and copy_collection_pending(record):
                expired.append(record["job"])
    return blockers


def index_copy_receipts(owners: Iterable[Mapping[str, object]]) -> tuple[dict[str, Mapping[str, object]], set[str]]:
    receipts, busy = dict[str, Mapping[str, object]](), set[str]()
    for receipt in owners:
        name, job = receipt.get("wt_name"), receipt.get("job")
        if not isinstance(name, str) or not name:
            continue
        if receipt.get("state") in ("reserved", "running") or copy_collection_pending(receipt):
            busy.add(name)
        previous = receipts.get(name)
        if isinstance(job, str) and job and (previous is None or job > cast(str, previous["job"])):
            receipts[name] = receipt
    return receipts, busy


def mac_copy_finished_at(receipt: Mapping[str, object], now: float) -> Optional[float]:
    if (receipt.get("state") in ("finished", "removed")
            and type(finished := receipt.get("finished_at")) in (int, float) and 0 < cast(float, finished) <= now
            and (receipt.get("state") == "removed" or receipt.get("outputs_saved") is True
                 or receipt.get("copy_outputs_pending") is False)):
        return cast(float, finished)
    return None


def renew_command_lease(owner_path: str, lease_path: str, lock: AbstractContextManager[object], allowed_states: Container[object]) -> bool:
    with lock:
        state = None
        with suppress(FileNotFoundError), open(owner_path) as source:
            state = cast("dict[str, object]", json.load(source)).get("state", "")
        if state not in allowed_states:
            return False
        Path(lease_path).touch()
        return True


def write_record(path: str, record: Mapping[str, object]) -> None:
    """Publish a JSON record by rename: a reader sees the old or the new record, never a partial one."""
    stage = "%s.tmp-%d" % (path, os.getpid())
    with open(stage, "w") as stream:
        json.dump(record, stream)
    os.replace(stage, path)


def names_open_file(path: str, stream: TextIO) -> bool:
    """True when path still names the file that stream has open."""
    try:
        named = os.stat(path)
    except FileNotFoundError:
        return False
    held = os.fstat(stream.fileno())
    return (named.st_dev, named.st_ino) == (held.st_dev, held.st_ino)


def process_alive(pid: object, probe: Callable[[int, int], object]) -> bool:
    if type(pid) is not int or pid <= 0:
        return False
    try:
        probe(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:
        return True
    return True


def lease_held(path: str) -> bool:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return False
    except OSError:
        return True
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return True
    finally:
        os.close(fd)
    return False


def job_storage_ended(bases: Iterable[str], job: str) -> bool:
    """True only when an owners record of the job in a router base of this host proves the job ended: a state past
    running, no live runner or process group, and no runner lease. Any running record, live claim or unreadable
    record in any base keeps the job's storage, and so does a job with no record in a known base."""
    proven = False
    for base in bases:
        base = os.path.join(os.path.expanduser("~"), base)
        if os.path.lexists(os.path.join(base, "running", job + ".json")):
            return False
        path = os.path.join(base, "owners", job + ".json")
        try:
            with open(path) as stream:
                record = cast("Mapping[str, object]", json.load(stream))
        except FileNotFoundError:
            continue
        except (OSError, ValueError):
            return False
        if (not isinstance(record, dict) or record.get("job") != job or record.get("state") in ("reserved", "running")
                or process_alive(record.get("runner_pid"), os.kill) or process_alive(record.get("pgid"), os.killpg)
                or lease_held(path + ".lock")):
            return False
        proven = True
    return proven
