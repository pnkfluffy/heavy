#!/usr/bin/python3
# compute-router remote runner. Heavy installs it with its policies in a versioned directory.
# Python 3.9 compatible (macOS /usr/bin/python3). Never prints secrets.
import atexit
import base64
import os, sys, json, time, subprocess, hashlib, fcntl, signal, threading, glob, shutil, re, platform, tempfile, urllib.request, resource, stat, math, shlex, datetime
import ctypes
import select
import errno
import pwd
import gzip
import fnmatch
import traceback
from functools import lru_cache
from statistics import median_low
from contextlib import ExitStack, contextmanager, nullcontext, suppress
from dataclasses import dataclass
from typing import Optional

# Node heap helper embedded by Heavy.
if "default_node_heap" not in globals():
    if __package__:
        from .node_heap import default_node_heap
    else:
        from node_heap import default_node_heap

# Nested Heavy helper embedded by Heavy.
if "nested_shim" not in globals():
    if __package__:
        from .nested_heavy import nested_active, nested_install, nested_remote, nested_shim
    else:
        from nested_heavy import nested_active, nested_install, nested_remote, nested_shim

# Copy stage helper embedded by Heavy.
if "git_seed_checkout_slot" not in globals():
    if __package__:
        from .copy_stage import (UNACKNOWLEDGED_OUTPUT_RETENTION_S, copy_collection_pending, copy_name_lock, copy_owner_blockers,
                                 detached_lease_live, flock_until, git_seed_checkout_slot, index_copy_receipts, lease_held,
                                 mac_copy_finished_at, pending_copy_blocks_reserve, process_alive, renew_command_lease, job_storage_ended, names_open_file, write_record)
    else:
        from copy_stage import (UNACKNOWLEDGED_OUTPUT_RETENTION_S, copy_collection_pending, copy_name_lock, copy_owner_blockers,
                                detached_lease_live, flock_until, git_seed_checkout_slot, index_copy_receipts, lease_held,
                                mac_copy_finished_at, pending_copy_blocks_reserve, process_alive, renew_command_lease, job_storage_ended, names_open_file, write_record)

# Gate admission helper embedded by Heavy.
if "RemoteGateStart" not in globals():
    if __package__:
        from .gate_admission import RemoteGateStart, gate_start_sample, refuse_gate_start, wait_execution_memory
    else:
        from gate_admission import RemoteGateStart, gate_start_sample, refuse_gate_start, wait_execution_memory

# Command timing helper embedded by Heavy.
if "RunnerCommandClock" not in globals():
    if __package__:
        from .command_timing import RunnerCommandClock, command_timing_path, command_timing_sample, write_dependency_timing
    else:
        from command_timing import RunnerCommandClock, command_timing_path, command_timing_sample, write_dependency_timing

# Mirror cache helper embedded by Heavy.
if "disposable_mirror_name" not in globals():
    if __package__:
        from .mirror_cache import disposable_mirror_name, copy_borrows_mirror, mac_mirror_snapshot
    else:
        from mirror_cache import disposable_mirror_name, copy_borrows_mirror, mac_mirror_snapshot

if "heavy_home" not in globals():
    if __package__:
        from .heavy_home import heavy_home
    else:
        from heavy_home import heavy_home

if "JobScope" not in globals():
    if __package__:
        from .job_scope import JobScope, disk_probe_reply, end_facts, held_reply, hold_supervisor, lease_or_cancel, runner_ended, runner_failed, stream_proofs, supervisor_alive
    else:
        from job_scope import JobScope, disk_probe_reply, end_facts, held_reply, hold_supervisor, lease_or_cancel, runner_ended, runner_failed, stream_proofs, supervisor_alive

if "CleanupPass" not in globals():
    if __package__:
        from .cleanup_pass import CleanupPass, CleanupTools, Probes, Rules, Target, files_open, reap, same_entry, scanned
    else:
        from cleanup_pass import CleanupPass, CleanupTools, Probes, Rules, Target, files_open, reap, same_entry, scanned

RUNNER_VERSION = "__VERSION__"
STORAGE_PRESSURE_POLICY = {}  # Per-host safe subset embedded by push_runner.
SITE = {}  # Site values embedded by push_runner.


RUNNER_DIR = os.path.dirname(os.path.realpath(__file__))
RUNNER_HASH = re.compile(r"[0-9a-f]{64}")
BUNDLED = os.path.basename(os.path.dirname(RUNNER_DIR)) == "runners" and bool(
    RUNNER_HASH.fullmatch(os.path.basename(RUNNER_DIR)))
RUNNER_RETENTION_S = 7 * 24 * 60 * 60


def hold_runner_bundle():
    fd = os.open(RUNNER_DIR, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_SH)
        if not os.path.samestat(os.fstat(fd), os.stat(RUNNER_DIR, follow_symlinks=False)):
            raise RuntimeError("runner bundle was retired during startup")
        os.utime(fd)
    except BaseException:
        os.close(fd)
        raise

    @atexit.register
    def release():
        try:
            os.utime(fd)
        finally:
            os.close(fd)


def reap_runner_bundles(parent, dry):
    try:
        names = os.listdir(parent)
    except FileNotFoundError:
        return {"removed": [], "errors": []}
    opened = {}

    @contextmanager
    def locked(entry):
        fd = os.open(entry.path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            opened[entry.path] = os.fstat(fd)
            yield
        finally:
            os.close(fd)

    def remove(one):
        with tempfile.TemporaryDirectory(prefix=".expired-", dir=parent) as staging:
            os.rename(one.found.path, os.path.join(staging, one.found.name))

    entries = [one for name in names if RUNNER_HASH.fullmatch(name) for one in scanned(os.path.join(parent, name), name)]
    swept = reap(entries, Rules(RUNNER_BUNDLE, RUNNER_RETENTION_S, remove, lock=locked,
                                still=lambda entry: "go" if same_entry(opened[entry.path], entry.info) else "skip"),
                 reap_probes(), dry=dry, now=time.time())
    return {"removed": [one.found.name for one in swept.removed], "errors": swept.errors}


if BUNDLED:
    hold_runner_bundle()


def local_site_values():
    """The runner's site values when it runs from a router tree (imported by heavy, or a local copy): the remote subset
    of router/site_config.py. An installed runner has them embedded (heavy.runner_body)."""
    path = os.path.join(os.path.dirname(os.path.dirname(os.path.realpath(__file__))), "site_config.py")
    if not os.path.isfile(path):
        return {}
    import importlib.util
    spec = importlib.util.spec_from_file_location("cr_remote_site_config", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.remote_subset()


SITE = SITE or local_site_values()


def policy_path(base, name):
    return os.path.join(RUNNER_DIR if BUNDLED else os.path.join(base, "tmp"), name)


def read_copy_hygiene_policy(base):
    try:
        fd = os.open(policy_path(base, "copy-policy.json"), os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(fd) as source:
            policy = json.load(source)
    except FileNotFoundError:
        if BUNDLED:
            raise
        return None
    if (not isinstance(policy, dict) or policy.get("mode") not in ("off", "shadow", "enforce")
            or policy.get("ignored", "shadow") not in ("shadow", "keep", "remove")
            or policy.get("git_state", "off") not in ("off", "required")
            or policy.get("mode") == "enforce" and policy.get("git_state") != "required"):
        raise RuntimeError("invalid host copy hygiene policy")
    copy_runtime_names({"copy_hygiene": policy})
    return policy


def apply_copy_hygiene_policy(header):
    """Apply the copy policy paired with this runner."""
    policy = read_copy_hygiene_policy(BASE)
    if policy is None:
        return  # Standalone fixtures, before any managed runner push.
    if policy.get("git_state") == "required" and (header.get("copy_policy_protocol") != 1 or
            not header.get("commit_git") and (header.get("copy_hygiene") or {}).get("git_state") != "required"):
        raise RuntimeError("copy policy requires a fresh caller Git descriptor; command not started, retry current heavy")
    if (policy.get("git_state") == "off" and header.get("commit_git")
            and not pinned_copy_git(header) and not isinstance(header["commit_git"].get("job_history"), dict)):
        raise RuntimeError("copy Git policy changed before execution; command not started, retry current heavy")
    if policy.get("mode") == "enforce" and header.get("owned_storage"):
        with copy_reservation_lock(header["wt_name"]), storage_lock(header["job_id"], wait_s=5):
            try:
                with open(storage_path(header["job_id"])) as source:
                    owner = json.load(source)
            except FileNotFoundError:
                owner = {}
            if not owner.get("isolated_copy") or copy_reservation_blockers(header["wt_name"], header["job_id"]):
                raise RuntimeError("HEAVY_COPY_RETRY: exclusive copy reservation changed; command not started")
    header["copy_hygiene"] = policy


def read_pressure_policy(base):
    try:
        fd = os.open(policy_path(base, "pressure-policy.json"), os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(fd) as source:
            policy = json.load(source)
        if not isinstance(policy, dict):
            raise ValueError("invalid host pressure policy")
        return policy
    except (OSError, ValueError, TypeError):
        if BUNDLED:
            raise
        return {}


BASE = os.path.abspath(os.path.expanduser(os.environ["CR_REMOTE_BASE"])) if os.environ.get("CR_REMOTE_BASE") else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STORAGE_PRESSURE_POLICY = STORAGE_PRESSURE_POLICY or read_pressure_policy(BASE)
PEAK_SAMPLE_S = 5
SYS_PATH = "/opt/homebrew/bin:/opt/homebrew/sbin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
SHORT_TMP_BASE = "/tmp"
# Chromium binds its SingletonSocket at $TMPDIR/<caller folders>/org.chromium.Chromium.XXXXXX/SingletonSocket. A Unix
# socket path has at most 107 bytes on Linux (sun_path is 108 with the NUL).
# Reserve CALLER_TEMP_NEST_BYTES for folders that a caller creates in TMPDIR.
UNIX_SOCKET_PATH_MAX = 107
CHROMIUM_SOCKET_TAIL = "/org.chromium.Chromium.XXXXXX/SingletonSocket"
CALLER_TEMP_NEST_BYTES = 38
JOB_TMPDIR_MAX = UNIX_SOCKET_PATH_MAX - len(CHROMIUM_SOCKET_TAIL) - CALLER_TEMP_NEST_BYTES


HOSTLABEL = platform.node().split(".")[0]


# ---------------- platform (a Linux job host) ----------------
# The minis are macOS. A Linux host gives the same facts from /proc.
LINUX = sys.platform.startswith("linux")
RM_TREE = ["/bin/rm", "-rf"] + (["--one-file-system"] if LINUX else ["-x"])
# On Linux the job roots (TMPDIR and private caches) live on the disk, not in /tmp. /tmp can be a small tmpfs with a
# fixed inode count; ended jobs' roots can fill its inodes, and a test then fails with ENOSPC.
# Use a short, real path for Chromium's Unix sockets and Wrangler's relative paths. CR_JOB_ROOT_BASE overrides.
# Small-file writes on an NVMe ext4 job root can be slow (one storage test: 19.8 s there, 2.2 s on tmpfs, 2.8 s on a
# Mac), and timing-sensitive tests then fail. A Linux host
# with <base>/job-root-base naming a tmpfs MOUNT POINT (the router's own tmpfs, with its own size and inode limits)
# puts the job roots there; when the file is absent or the path is not a mounted tmpfs, /var/tmp as before.
JOB_ROOT_CONF = os.path.join(BASE, "job-root-base")


def tmpfs_mount(path):
    """True when path is the mount point of a tmpfs (from /proc/mounts)."""
    try:
        with open("/proc/mounts") as stream:
            for line in stream:
                fields = line.split()
                if len(fields) >= 3 and fields[1] == path and fields[2] == "tmpfs":
                    return True
    except OSError:
        pass
    return False


JOB_ROOT_MIN_FREE_GB = 20.0       # a configured job-root folder with less free space is not used (the old place is)
JOB_ROOT_FSYNC_FACTOR = 3.0       # ... nor one whose small fsync writes are slower than 3x the internal disk
JOB_ROOT_FSYNC_FILE = "job-root-fsync.json"
JOB_ROOT_FSYNC_MAX_AGE_S = 3600


def job_root_fsync_view():
    """The cached fsync check of a configured job-root folder for the host sample (never measures here), or None."""
    try:
        with open(os.path.join(BASE, JOB_ROOT_FSYNC_FILE)) as stream:
            got = json.load(stream)
        return {k: got.get(k) for k in ("path", "ms", "internal_ms", "ok", "t")}
    except (OSError, ValueError, TypeError, AttributeError):
        return None


def fsync_ms(folder, n=40):
    """Milliseconds for n small writes with fsync in a fresh folder under `folder` (removed after), or None."""
    try:
        work = tempfile.mkdtemp(prefix=".cr-fsync-", dir=folder)
    except OSError:
        return None
    try:
        t0 = time.monotonic()
        for i in range(n):
            fd = os.open(os.path.join(work, "f%d" % i), os.O_WRONLY | os.O_CREAT, 0o600)
            try:
                os.write(fd, b"x" * 4096)
                os.fsync(fd)
            finally:
                os.close(fd)
        return round((time.monotonic() - t0) * 1000.0, 1)
    except OSError:
        return None
    finally:
        shutil.rmtree(work, ignore_errors=True)


def job_root_fsync(path, now=None, measure=fsync_ms, internal=None):
    """{path, ms, internal_ms, ok, t} for a candidate job-root folder, measured at most once an hour (cached in
    <base>/job-root-fsync.json). Slow writes here can cause gate timeouts."""
    now = time.time() if now is None else now
    cache = os.path.join(BASE, JOB_ROOT_FSYNC_FILE)
    try:
        with open(cache) as stream:
            got = json.load(stream)
        if got.get("path") == path and now - float(got.get("t") or 0) < JOB_ROOT_FSYNC_MAX_AGE_S:
            return got
    except (OSError, ValueError, TypeError, AttributeError):
        pass
    ms, base_ms = measure(path), measure(internal or tempfile.gettempdir())
    ok = ms is not None and base_ms is not None and ms <= max(JOB_ROOT_FSYNC_FACTOR * base_ms, base_ms + 20.0)
    got = {"path": path, "ms": ms, "internal_ms": base_ms, "ok": bool(ok), "t": now}
    try:
        tmp = "%s.%d.tmp" % (cache, os.getpid())
        with open(tmp, "w") as stream:
            json.dump(got, stream)
        os.replace(tmp, cache)
    except OSError:
        pass
    return got


def configured_job_root_base():
    if os.environ.get("CR_JOB_ROOT_BASE"):
        return os.environ["CR_JOB_ROOT_BASE"]
    if not LINUX:
        # A writable job volume with JOB_ROOT_MIN_FREE_GB free can keep file churn off the system volume.
        try:
            with open(JOB_ROOT_CONF) as stream:
                path = stream.read().strip()
        except OSError:
            return None
        try:
            if path and os.path.isabs(path) and os.path.isdir(path) and os.access(path, os.W_OK | os.X_OK):
                st = os.statvfs(path)
                if st.f_bavail * st.f_frsize / 1e9 >= JOB_ROOT_MIN_FREE_GB and job_root_fsync(path).get("ok"):
                    return path
        except OSError:
            pass
        return None
    try:
        with open(JOB_ROOT_CONF) as stream:
            path = stream.read().strip()
    except OSError:
        path = ""
    # A configured folder is used only when the job TMPDIR there stays short enough for Chromium's socket.
    if (path and os.path.isabs(path) and len(os.fsencode(os.path.join(path, "cj-00000000", "tmp"))) <= JOB_TMPDIR_MAX
            and tmpfs_mount(path) and os.access(path, os.W_OK | os.X_OK)):
        return path
    return "/var/tmp"


JOB_ROOT_BASE = configured_job_root_base()


def job_root_state():
    """The job-root folder's space and inodes for heavy's admission: {path, tmpfs, free_gb,
    size_gb, inode_free_pct}, or None on macOS."""
    if not LINUX:
        return None
    path = JOB_ROOT_BASE or "/var/tmp"
    try:
        st = os.statvfs(path)
    except OSError:
        return {"path": path, "tmpfs": tmpfs_mount(path), "free_gb": None, "size_gb": None, "inode_free_pct": None}
    return {"path": path, "tmpfs": tmpfs_mount(path), "free_gb": round(st.f_bavail * st.f_frsize / 1e9, 2),
            "size_gb": round(st.f_blocks * st.f_frsize / 1e9, 2),
            "inode_free_pct": round(100.0 * st.f_favail / st.f_files, 1) if st.f_files else None}


def pool_large_cpus():
    """POOL_LARGE_CPUS (2-8) of the runner pool on this host (site runner_pool.state_dir), or None (no pool.conf)."""
    state_dir = SITE["runner_pool"]["state_dir"]
    if not state_dir:
        return None
    try:
        with open(os.path.join(os.path.expanduser("~"), state_dir, "pool.conf")) as stream:
            for line in stream:
                m = re.match(r"^POOL_LARGE_CPUS=([2-8])\s*$", line)
                if m:
                    return int(m.group(1))
    except OSError:
        pass
    return None


def granted_cpus(job):
    """The CPUs a running job takes: its granted cpus; a pool runner of the large label (site runner_pool.large_label)
    takes its container's POOL_LARGE_CPUS (heavy grants 2 to each runner while a large container has 4)."""
    try:
        cpus = int(job.get("cpus", 2))
    except (TypeError, ValueError):
        cpus = 2
    cmd = " ".join(job.get("argv") or []) if isinstance(job.get("argv"), list) else str(job.get("cmd") or "")
    if not re.search(r"(?:^|\s|/)runner\.sh\b", cmd):
        return cpus
    large = SITE["runner_pool"]["large_label"]
    if large and large in cmd:
        cpus = max(cpus, pool_large_cpus() or cpus)
    # A held runner's label comes later (`./runner.sh browser <project> <nonce>`),
    # so the label test above misses a large runner; heavy admitted it at its peak reservation (the agent's
    # HEAVY_RESERVE_CPUS=8). It counts at that size for its whole life, as it was admitted.
    try:
        peak = float(job.get("peak_reservation_cpus") or 0)
    except (TypeError, ValueError):
        peak = 0.0
    return int(math.ceil(peak)) if peak > cpus else cpus


LEGACY_JOB_ROOT_PREFIX = "compute-router-job-"
LINUX_JOB_ROOT_PREFIX = "crj-"          # Linux roots of older releases: crj-<job id>
SHORT_JOB_ROOT_PREFIX = "cj-"           # Linux roots now: cj-<8 hex of the job id's SHA-256>
JOB_ROOT_OWNER = ".heavy-job"           # in a cj- root: the job id (the name does not hold it)


def short_job_root_name(job):
    return SHORT_JOB_ROOT_PREFIX + hashlib.sha256(str(job).encode()).hexdigest()[:8]


def job_root(job):
    if LINUX:
        return os.path.join(job_root_base(), short_job_root_name(job))
    return os.path.join(job_root_base(), LEGACY_JOB_ROOT_PREFIX + job)


def job_roots(job):
    """The job's root now and where older releases put it (on Linux first /tmp, then /var/tmp, then crj-<job>)."""
    roots = {job_root(job), os.path.join(tempfile.gettempdir(), LEGACY_JOB_ROOT_PREFIX + job)}
    if LINUX:
        roots.update(os.path.join(base, name)
                     for base in {job_root_base(), "/var/tmp", "/var/tmp/crj"}
                     for name in (LINUX_JOB_ROOT_PREFIX + job, LEGACY_JOB_ROOT_PREFIX + job, short_job_root_name(job)))
    return sorted(roots)


def job_root_base():
    return JOB_ROOT_BASE or tempfile.gettempdir()


LSOF = "/usr/sbin/lsof" if os.path.exists("/usr/sbin/lsof") else "/usr/bin/lsof"


def clone_tree_cmd(preserve=False):
    """argv prefix that copies a tree: an APFS clone on macOS (cp -c), a reflink where the Linux file system has one."""
    if sys.platform == "darwin":
        return ["/bin/cp", "-cRp" if preserve else "-cR"]
    return ["/bin/cp", "-a", "--reflink=auto"]


def read_text(path):
    try:
        with open(path) as stream:
            return stream.read()
    except OSError:
        return None


def host_cores():
    return os.cpu_count() or 1


def proc_meminfo():
    out = {}
    for line in (read_text("/proc/meminfo") or "").splitlines():
        fields = line.replace(":", " ").split()
        if len(fields) >= 2 and fields[1].isdigit():
            out[fields[0]] = int(fields[1]) * 1024
    return out


def proc_vmstat(*names):
    values = {}
    for line in (read_text("/proc/vmstat") or "").splitlines():
        fields = line.split()
        if len(fields) == 2 and fields[0] in names:
            values[fields[0]] = int(fields[1])
    return values


def psi_some_avg10(path):
    match = re.search(r"^some .*?avg10=([0-9.]+)", read_text(path) or "", re.M)
    return float(match.group(1)) if match else None


def psi_values(path):
    """Read the avg10 and avg60 values from each PSI line."""
    text = read_text(path) or ""
    out = {}
    for kind, key in (("some", "avg10"), ("some", "avg60"), ("full", "avg10"), ("full", "avg60")):
        match = re.search(r"^%s .*?%s=([0-9.]+)" % (kind, key), text, re.M)
        out["%s_%s" % (kind, key)] = float(match.group(1)) if match else None
    return out


def mem_available_gb():
    """Linux: the host's MemAvailable in GiB; None elsewhere."""
    if not LINUX:
        return None
    value = proc_meminfo().get("MemAvailable")
    return round(value / 1073741824.0, 2) if value is not None else None


def linux_memory():
    """-> (pressure level 1/2/4 as kern.memorystatus_vm_pressure_level, free %, memory bytes) on Linux, from
    MemAvailable and the host's PSI: some avg10 >= 10 % warn, >= 30 % critical."""
    info = proc_meminfo()
    total, available = info.get("MemTotal"), info.get("MemAvailable")
    if not total or available is None:
        return None, None, None
    free_pct = 100.0 * available / total
    some = psi_some_avg10("/proc/pressure/memory")
    level = 1 if some is None or some < 10 else (2 if some < 30 else 4)
    if free_pct < 5:
        level = 4
    return level, int(free_pct), total


def linux_proc_cpu_ticks():
    """Cumulative [user, system, idle, nice] ticks of all CPUs from /proc/stat (irq and softirq count as system,
    iowait as idle, steal is left out), in the order of macOS HOST_CPU_LOAD_INFO."""
    line = (read_text("/proc/stat") or "").split("\n", 1)[0].split()
    if len(line) < 8 or line[0] != "cpu":
        return None
    user, nice, system, idle, iowait, irq, softirq = [int(x) for x in line[1:8]]
    return [user, system + irq + softirq, idle + iowait, nice]


class LinuxCounters:
    """HostCounters for Linux: the same readers from /proc."""
    def cpu_ticks(self):
        return linux_proc_cpu_ticks()

    def swapouts(self):
        return proc_vmstat("pswpout").get("pswpout")

    def sysctl(self, name):
        if name == "kern.memorystatus_level":
            return linux_memory()[1]
        if name == "kern.memorystatus_vm_pressure_level":
            return linux_memory()[0]
        return linux_memory()[2] if name == "hw.memsize" else None


class LinuxProcPaths:
    """ProcPaths for Linux: /proc/<pid>/cwd and /proc/<pid>/exe + cmdline (each part followed by NUL)."""
    def cwd(self, pid):
        try:
            return os.readlink("/proc/%d/cwd" % pid) or None
        except OSError:
            return None

    def args(self, pid):
        try:
            with open("/proc/%d/cmdline" % pid, "rb") as stream:
                raw = stream.read()
            try:
                exe = os.readlink("/proc/%d/exe" % pid)
            except OSError:
                exe = ""
            return (exe.encode() + b"\0" + raw).decode("utf-8", "replace") if raw or exe else None
        except OSError:
            return None


def job_containment_rule(source=None):
    """routing.json job_containment {enabled}, as heavy sends it in the header and the cleanup request. Off unless the
    caller sends enabled true (the new behaviour stays behind a switch; an older caller sends nothing and keeps the old
    behaviour)."""
    given = (source or {}).get("job_containment") if isinstance(source, dict) else None
    return {"enabled": isinstance(given, dict) and given.get("enabled") is True}


JOB_PIDS_DIR = os.path.join(BASE, "job-pids")
CONTAIN_LOG = os.path.join(BASE, "job-containment.jsonl")


def job_pids_path(job):
    return os.path.join(JOB_PIDS_DIR, re.sub(r"[^A-Za-z0-9_.-]", "_", str(job)))


def read_job_pids(job=None, path=None):
    """The recorded (pid, start time) pairs of a job (job-pids/<job>: one "pid start" line each)."""
    out = set()
    try:
        with open(path or job_pids_path(job)) as stream:
            for line in stream:
                parts = line.split()
                if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
                    out.add((int(parts[0]), int(parts[1])))
    except OSError:
        pass
    return out


def same_process(pid, start):
    """True when pid still is the process that started at `start` (a reused pid is another process)."""
    current = process_footprint(pid)
    return bool(current) and current[0] == (pid, start)


def tree_of(roots, rows, stop=()):
    """roots and every process below them in rows ({pid: (ppid, ...)}), not going into a pid in stop."""
    kids = {}
    for pid, row in rows.items():
        kids.setdefault(row[0], []).append(pid)
    found, stack = set(), list(roots)
    while stack:
        pid = stack.pop()
        if pid not in found and pid not in stop:
            found.add(pid)
            stack.extend(kids.get(pid, ()))
    return found


PRE_COPY_HOLDER_MARGIN_S = 60.0


def _holder_entries(items):
    """Normalize copy_holders entries ([(fd, path)]) or legacy test inputs ([path]) to [(fd, path)]."""
    out = []
    for item in items:
        if isinstance(item, tuple) and len(item) == 2:
            out.append(item)
        else:
            out.append(("<argv>" if item == "<argv>" else None, item))
    return out


def _valid_stamp(value):
    if isinstance(value, tuple) and len(value) == 2:
        wall, mono = value
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        wall, mono = float(value), None
    else:
        return (None, None)
    wall = float(wall) if isinstance(wall, (int, float)) and not isinstance(wall, bool) and math.isfinite(wall) and wall > 0 else None
    mono = float(mono) if isinstance(mono, (int, float)) and not isinstance(mono, bool) and math.isfinite(mono) else None
    return (wall, mono)


def record_copy_taken(wt):
    """Record when this runner took copy wt (after acquire_copy_lock, before setup). -> (wall, mono) for in-process
    use; writes only wall time to .heavy/taken_at since time.monotonic() is only comparable within one process."""
    stamp = (time.time(), time.monotonic())
    tmp = None
    try:
        target = copy_meta(wt, "taken_at")
        fd, tmp = tempfile.mkstemp(prefix="taken-at-", dir=os.path.join(wt, ".heavy"))
        with os.fdopen(fd, "w") as stream:
            json.dump({"wall": stamp[0]}, stream)
        os.replace(tmp, target)
        tmp = None
    except (OSError, ValueError):
        if tmp:
            with suppress(OSError):
                os.unlink(tmp)
    return stamp


def copy_taken_at(wt):
    """(wall, None) when the latest runner took copy wt (before setup), or fallback lock/copy creation time.
    Never creates files or follows symlinks."""
    try:
        fd = os.open(copy_meta(wt, "taken_at"), os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(fd) as stream:
            data = json.load(stream)
        if isinstance(data, dict):
            stamp = _valid_stamp(data.get("wall"))
            if stamp[0] is not None:
                return stamp
    except (OSError, ValueError, TypeError):
        pass
    try:
        st = os.lstat(copy_meta(wt, "lock"))
        birth = getattr(st, "st_birthtime", None)
        wall = min(birth, st.st_mtime) if birth is not None else min(st.st_mtime, st.st_ctime)
        return _valid_stamp(wall)
    except (OSError, ValueError):
        pass
    try:
        return _valid_stamp(getattr(os.lstat(wt), "st_birthtime", None))
    except OSError:
        return (None, None)


def spared_copy_holder_reason(wt, age_s, entries, cmd="", taken_at=None, now=None, mono_now=None):
    """Shared exception to the live copy-holder rule (used by stale_copy_holders, job_contain, and reapers).
    Returns a reason string to spare the holder ONLY when both are true:
      1. It holds only open file descriptor(s) in copy wt (numeric lsof fds only; not cwd, binary/txt/mem, or argv).
      2. It started more than PRE_COPY_HOLDER_MARGIN_S (60 s) before the runner took copy wt (before setup).
    When the start time is missing or unclear, returns None so the live rule decides."""
    if not entries or not all(isinstance(fd, str) and fd.isdigit() for fd, _ in entries):
        return None
    if cmd:
        roots = {os.path.abspath(wt), os.path.realpath(wt)}
        if re.search(r"(" + "|".join(re.escape(p) for p in sorted(roots)) + r")(?:/|\s|[\"']|$)", cmd):
            return None
    if not (isinstance(age_s, (int, float)) and not isinstance(age_s, bool) and math.isfinite(age_s)):
        return None
    wall, mono = copy_taken_at(wt) if taken_at is None else _valid_stamp(taken_at)
    if wall is None:
        return None
    now = time.time() if now is None else now
    elapsed_wall = now - wall
    if mono is not None:
        mono_now = time.monotonic() if mono_now is None else mono_now
        elapsed_mono = mono_now - mono
        if elapsed_mono < -PRE_COPY_HOLDER_MARGIN_S and elapsed_wall < -PRE_COPY_HOLDER_MARGIN_S:
            return None
        elapsed = max(0.0, elapsed_wall, elapsed_mono)
    else:
        if elapsed_wall < -PRE_COPY_HOLDER_MARGIN_S:
            return None
        elapsed = max(0.0, elapsed_wall)
    if age_s > elapsed + PRE_COPY_HOLDER_MARGIN_S:
        return "started before copy was taken (%d s, open fd only)" % int(age_s)
    return None


def spared_pids(job, rows):
    """What containment never ends: this process and its parents, every other sshd and runner (cr_remote.py), every
    other live job's command and process group (running/*.json), and all their descendants."""
    mine, pid = set(), os.getpid()
    while pid and pid not in mine:
        mine.add(pid)
        pid = rows.get(pid, (0,))[0]
    others = {int(j["pid"]) for j in running_jobs(prune=False) if j["job"] != job}
    return mine | tree_of([pid for pid, (_, group, _, cmd) in rows.items() if "cr_remote.py" in cmd
                           or cmd.startswith("sshd") or pid in others or group in others], rows, mine)


def job_contain(job, wt=None, roots=(), why="job end", recorded=(), rule=None, dry=False, pgid=None, since=None,
                copy_taken=None):
    """End what a process scan shows of an ended job. A kernel proof that nothing is left comes only from JobScope.
    Victims: the processes the sampler recorded that are still the same process (pid and start time) and the groups
    they lead; the job's group (pgid) while its holder is this runner's child or gone, or, for a caller in another
    process (since: when pgid was recorded), while its holder is as old; processes inside the job's root or, under the
    copy's flock, its copy (stale_copy_holders); and all their descendants. A recorded pid that is gone names no group:
    macOS reuses pids. spared_pids are never ended, and a group holding one is never killpg'd. Each round STOPs, then
    KILLs, so a respawning tree cannot outrun it; rounds repeat until a scan finds nothing."""
    ids, groups = set(recorded) | read_job_pids(job), None
    ended, left, spared_copy = [], [], {}
    for _ in range(6):
        rows = process_rows()
        if rows is None:
            return {"error": "process scan failed", "ended": ended}
        spared = spared_pids(job, rows)
        victims = {pid: "recorded" for pid, start in sorted(ids)
                   if pid in rows and pid not in spared and same_process(pid, start)}
        if groups is None:
            leader, row = int(pgid or 0), rows.get(int(pgid or 0))
            if since is not None:
                ours = row is not None and row[2] >= time.time() - since - 2
            else:
                ours = leader and (row[0] == os.getpid() if row else not pid_alive(leader))
            groups = set(victims) | ({leader} if ours else set())
        for pid, row in rows.items():
            if pid not in spared and pid not in victims and row[1] in groups:
                victims[pid] = "job process group %d" % row[1]
        for root in roots:
            if not root or not os.path.isdir(root):
                continue
            for pid, raw_paths in (copy_holders(root) or {}).items():
                if pid in rows and pid not in spared and not re.match(r"(\S*/)?rsync\b", rows[pid][3]):
                    entries = _holder_entries(raw_paths)
                    victims.setdefault(pid, "in job root (%s)" % entries[0][1])
        if wt and os.path.isdir(wt):
            held = stale_copy_holders(wt, dict(rule or copy_busy_rule({"copy_busy": {"enabled": True}}), min_age_s=0),
                                      rows=rows, job=job, copy_taken=copy_taken)
            for pid, reason in (held["stale"] if held else {}).items():
                if pid not in spared:
                    victims.setdefault(pid, reason)
            for pid, reason in (held.get("spared") if held else {}).items():
                if pid not in spared and pid not in victims:
                    spared_copy.setdefault(pid, {"pid": pid, "age_s": rows[pid][2], "why": reason,
                                                 "cmd": rows[pid][3][:140]})
        for pid in tree_of(victims, rows, spared):
            victims.setdefault(pid, "descendant")
        if not victims:
            break
        ended.extend({"pid": pid, "why": why_, "cmd": rows[pid][3][:140]} for pid, why_ in sorted(victims.items()))
        if dry:
            break
        hit_groups = groups & {rows[pid][1] for pid in victims} - {rows[pid][1] for pid in spared if pid in rows}
        for sig in (signal.SIGSTOP, signal.SIGKILL):
            for group in hit_groups:                # a whole group at once: a member forked meanwhile is in it too
                try:
                    os.killpg(group, sig)
                except OSError:
                    pass
            for pid in victims:
                try:
                    os.kill(pid, sig)
                except OSError:
                    pass
        deadline = time.time() + 2.0
        while time.time() < deadline and any(pid_alive(pid) for pid in victims):
            time.sleep(0.05)
        left = [pid for pid in victims if pid_alive(pid)]
    spared_list = [spared_copy[pid] for pid in sorted(spared_copy)]
    if not ended and not spared_list:
        return {"ended": []}
    row = {"job": job, "where": why, "dry": dry, "ended": len(ended), "how": "stop+kill" if ended else "spared",
           "processes": ended[:40], "left": left}
    if spared_list:
        row["spared"] = spared_list[:40]
        if wt:
            row["copy"] = os.path.basename(wt)
    contain_record(row)
    if ended:
        log("%s: %s %d process(es) the job left: %s%s" % (why, "would end" if dry else "ended", len(ended),
            ", ".join("%d (%s)" % (e["pid"], e["cmd"][:60]) for e in ended[:8]), "; still alive: %s" % left if left else ""))
    if spared_list:
        log("%s: spared %d pre-copy open-fd holder(s) of copy %s: %s" % (
            why, len(spared_list), os.path.basename(wt) if wt else "",
            ", ".join("%d (%s)" % (e["pid"], e["cmd"][:60]) for e in spared_list[:8])))
    out = {"ended": ended, "left": left}
    if spared_list:
        out["spared"] = spared_list
    return out


def contain_record(row):
    try:
        os.makedirs(BASE, exist_ok=True)
        with router_log_stream(CONTAIN_LOG) as stream:
            stream.write(json.dumps(dict(row, ts=time.time(), host=HOSTLABEL)) + "\n")
    except OSError:
        pass


def finish_job_pids(job):
    try:
        os.unlink(job_pids_path(job))
    except OSError:
        pass


def job_ended(job):
    """True when the job has ended: its runner wrote results/<job> (the exit code) and no runner record of it lives
    now. The reaper acts only on such jobs: a job that started during a cleanup pass is not in the pass's first list
    of running jobs (without this check such jobs were ended, exit 137)."""
    if not os.path.exists(os.path.join(BASE, "results", re.sub(r"[^A-Za-z0-9_.-]", "_", str(job)))):
        return False
    return str(job) not in {j.get("job") for j in running_jobs(prune=False)}


def reap_job_pids(live, dry=False):
    """cleanup (macOS): the recorded processes of a job that has ended are ended (same start time only),
    then its record is removed."""
    out = []
    try:
        names = sorted(os.listdir(JOB_PIDS_DIR))
    except OSError:
        return out
    for name in names:
        if name in live or not job_ended(name):
            continue
        result = job_contain(name, why="reaper", dry=dry)
        if result.get("ended"):
            out.append({"job": name, "ended": len(result["ended"]), "dry": dry})
        if not dry and not result.get("left") and "error" not in result:
            finish_job_pids(name)
    return out


class RusageInfoV4(ctypes.Structure):
    _fields_ = [("ri_uuid", ctypes.c_uint8 * 16)] + [(name, ctypes.c_uint64) for name in (
        "ri_user_time", "ri_system_time", "ri_pkg_idle_wkups", "ri_interrupt_wkups",
        "ri_pageins", "ri_wired_size", "ri_resident_size", "ri_phys_footprint",
        "ri_proc_start_abstime", "ri_proc_exit_abstime", "ri_child_user_time",
        "ri_child_system_time", "ri_child_pkg_idle_wkups", "ri_child_interrupt_wkups",
        "ri_child_pageins", "ri_child_elapsed_abstime", "ri_diskio_bytesread",
        "ri_diskio_byteswritten", "ri_cpu_time_qos_default", "ri_cpu_time_qos_maintenance",
        "ri_cpu_time_qos_background", "ri_cpu_time_qos_utility", "ri_cpu_time_qos_legacy",
        "ri_cpu_time_qos_user_initiated", "ri_cpu_time_qos_user_interactive",
        "ri_billed_system_time", "ri_serviced_system_time", "ri_logical_writes",
        "ri_lifetime_max_phys_footprint", "ri_instructions", "ri_cycles",
        "ri_billed_energy", "ri_serviced_energy", "ri_interval_max_phys_footprint",
        "ri_runnable_time")]


def load_pid_rusage():
    if sys.platform != "darwin":
        return None
    try:
        function = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True).proc_pid_rusage
        function.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_void_p]
        function.restype = ctypes.c_int
        return function
    except (OSError, AttributeError):
        return None


PID_RUSAGE = load_pid_rusage()


def process_footprint(pid):
    if PID_RUSAGE is None:
        return None
    data = RusageInfoV4()
    if PID_RUSAGE(pid, 4, ctypes.byref(data)) != 0:
        return None
    return ((pid, data.ri_proc_start_abstime),
            (data.ri_phys_footprint / 1024**3, data.ri_lifetime_max_phys_footprint / 1024**3))


class MemoryPeak:
    """Bound observed interval cohorts, without adding all retired job processes."""
    def __init__(self):
        self.previous = {}
        self.peak_gb = 0
        self.current_peak_gb = 0
        self.samples = 0

    def sample(self, footprints):
        cohort = dict(self.previous)
        for identity, (current, lifetime) in footprints.items():
            cohort[identity] = (current, max(lifetime, cohort.get(identity, (0, 0))[1]))
        self.current_peak_gb = max(self.current_peak_gb, sum(row[0] for row in footprints.values()))
        self.peak_gb = max(self.peak_gb, sum(max(row) for row in cohort.values()))
        self.previous = footprints
        self.samples += bool(footprints)


class JobPeaks:
    def __init__(self, pid, started_monotonic=None, started_at=None):
        self.pid = pid
        self.started_at = time.time() if started_at is None else started_at
        self.started_monotonic = time.monotonic() if started_monotonic is None else started_monotonic
        self.observed_peak_gb = 0
        self.observed_peak_age_s = None
        self.trajectory = []
        self.trajectory_interval_s = 10
        self.latest_sample = None
        self.cpu = self.rss = None
        self.memory = MemoryPeak()
        self.descendants = {}
        self.lock = threading.Lock()
        self.exited_unreaped = False
        self.current_cpu = None
        self.early_cpu = None
        self.members = set()
        self.pids_file = None        # macOS job containment records (pid, start) of every member
        self.recorded = set()
        self.holding = False

    def sample(self):
        with self.lock:
            current_rss = None
            try:
                table = subprocess.run(["/bin/ps", "-A", "-o", "pid=,ppid=,pgid=,%cpu=,rss="],
                                       capture_output=True, text=True, timeout=5, check=True).stdout
                processes = ps_table(table)
                members = job_tree(processes, self.pid)
                for pid, identity in list(self.descendants.items()):
                    current = process_footprint(pid)
                    if current and current[0] == identity:
                        members.update(job_tree(processes, pid, by_group=False))
                    else:
                        self.descendants.pop(pid, None)
                self.cpu = max(self.cpu or 0, sum(processes[x][2] for x in members if x in processes))
                self.current_cpu = sum(processes[x][2] for x in members if x in processes)
                self.members = members
                current_rss = sum(processes[x][3] for x in members if x in processes)
                self.rss = max(self.rss or 0, current_rss)
            except (OSError, ValueError, subprocess.SubprocessError):
                members = {self.pid}
                self.current_cpu = None
                self.members = set()
            footprints = {}
            known = {identity[0]: identity for identity in self.memory.previous}
            for pid in set(members) | set(known):
                row = process_footprint(pid)
                if row and (pid in members or row[0] == known[pid]):
                    footprints[row[0]] = row[1]
            for identity in footprints:
                if identity[0] != self.pid and identity[0] in members:
                    self.descendants[identity[0]] = identity
            held = False
            with suppress(KeyError, OSError, TypeError, ValueError):  # this host's call signal: one lstat, never opened
                info = os.lstat(SITE["hold_file"][HOSTLABEL])
                held = stat.S_ISREG(info.st_mode) and abs(time.time() - info.st_mtime) < 30
            self.holding |= held  # from a hold until a restore with a good scan, each sample sets every job process
            for pid, _ in footprints if self.holding else ():
                ctypes.CDLL(None).setpriority(4, pid, 0x1000 * held)  # PRIO_DARWIN_PROCESS, PRIO_DARWIN_BG; children inherit it
            self.holding &= held or not self.members  # after a failed scan (no members) the restore is still owed
            if self.pids_file:
                fresh = [identity for identity in footprints if identity[0] in members and identity not in self.recorded]
                if fresh:
                    try:
                        os.makedirs(os.path.dirname(self.pids_file), exist_ok=True)
                        with open(self.pids_file, "a") as stream:
                            stream.write("".join("%d %d\n" % identity for identity in fresh))
                        self.recorded.update(fresh)
                    except OSError:
                        pass
            self.memory.sample(footprints)
            age = max(0, time.monotonic() - self.started_monotonic)
            if age <= 10 and self.current_cpu is not None:
                self.early_cpu = max(self.early_cpu or 0, self.current_cpu)
            observed = max(self.memory.peak_gb, self.rss or 0)
            if observed > self.observed_peak_gb:
                self.observed_peak_gb = observed
                self.observed_peak_age_s = round(age, 3)
            self.latest_sample = dict(
                elapsed_s=round(age, 3),
                rss_gb=round(current_rss, 3) if current_rss is not None else None,
                phys_footprint_gb=round(sum(row[0] for row in footprints.values()), 3) if footprints else None,
                phys_footprint_bound_gb=round(self.memory.peak_gb, 3) if self.memory.samples else None)
            if not self.trajectory or age - self.trajectory[-1]["elapsed_s"] >= self.trajectory_interval_s:
                self.trajectory.append(self.latest_sample)
                if len(self.trajectory) >= 120:
                    self.trajectory = self.trajectory[::2]
                    self.trajectory_interval_s *= 2

    def stop_descendants(self):
        for pid, identity in self.descendants.items():
            current = process_footprint(pid)
            if current and current[0] == identity:
                with suppress(ProcessLookupError):
                    os.kill(pid, signal.SIGKILL)

    def wait(self, process):
        # NOTE_EXIT observes a zombie without reaping it, so its final ledger remains readable.
        if sys.platform == "darwin":
            queue = None
            try:
                queue = select.kqueue()
                event = select.kevent(process.pid, filter=select.KQ_FILTER_PROC,
                                      flags=select.KQ_EV_ADD | select.KQ_EV_ONESHOT,
                                      fflags=select.KQ_NOTE_EXIT)
                queue.control([event], 0, 0)
                queue.control([], 1, None)
                self.exited_unreaped = True
            except OSError as error:
                if error.errno == 3:  # Already exited; proc_pid_rusage also accepts zombies.
                    self.exited_unreaped = True
            finally:
                if queue is not None:
                    queue.close()
        self.sample()
        _, status, usage = os.wait4(process.pid, 0)
        process.returncode = os.waitstatus_to_exitcode(status)
        return usage

    def resources(self, usage):
        fallback = max(0, usage.ru_maxrss) * (1 if sys.platform == "darwin" else 1024) / 1024**3
        out = dict(memory_peak_gb=round(max(self.memory.peak_gb, self.rss or 0, fallback), 3),
                   memory_peak_source=("phys-footprint-cohort-lifetime+wait4-rss" if self.memory.samples
                                       else "sampled-rss+wait4-rss"),
                   phys_footprint_peak_gb=round(self.memory.current_peak_gb, 3),
                   phys_footprint_bound_gb=round(self.memory.peak_gb, 3),
                   memory_peak_samples=self.memory.samples, wait4_maxrss_gb=round(fallback, 3),
                   memory_exit_rusage=self.exited_unreaped, peak_sample_s=PEAK_SAMPLE_S)
        observed_age = self.observed_peak_age_s
        observation_source = "sampled-upper-bound" if observed_age is not None else "unavailable"
        if fallback > self.observed_peak_gb:
            observed_age = None
            observation_source = "wait4-unobserved"
        points = list(self.trajectory)
        if self.latest_sample is not None and (not points or points[-1] != self.latest_sample):
            points.append(self.latest_sample)
        out.update(memory_peak_observed_after_start_s=observed_age,
                   memory_peak_observation_source=observation_source,
                   memory_trajectory=dict(started_at=self.started_at, initial_interval_s=10,
                                          interval_s=self.trajectory_interval_s,
                                          max_points=120, points=points))
        if self.rss is not None:
            out.update(cpu_peak=round(self.cpu or 0, 3), rss_peak_gb=round(self.rss, 3))
        if self.early_cpu is not None:
            out["cpu_early_cores"] = round(self.early_cpu, 3)
        return out


def log(msg):
    sys.stderr.write("[heavy@%s] %s\n" % (HOSTLABEL, msg))
    sys.stderr.flush()


def ensure_dirs():
    for d in ("bin", "wt", "nmcache", "node", "running", "results", "pw-browsers", "tmp", "jobs", "owners", "cache-leases", "job-caches"):
        os.makedirs(os.path.join(BASE, d), exist_ok=True)


def storage_path(job):
    if not re.fullmatch(r"[A-Za-z0-9_-]+", job):
        raise ValueError("invalid job id")
    base_real = os.path.realpath(BASE)
    if os.path.commonpath((base_real, os.path.realpath(os.path.join(BASE, "owners")))) != base_real:
        raise ValueError("owner storage parent escapes router")
    return os.path.join(BASE, "owners", job + ".json")


def passwd_expanduser(path):
    if path == "~":
        return heavy_home()
    if path.startswith("~/"):
        return os.path.join(heavy_home(), path[2:])
    return path


def save_storage(record):
    path = storage_path(record["job"])
    fd, stage = tempfile.mkstemp(prefix=".owner-", dir=os.path.dirname(path))
    with os.fdopen(fd, "w") as stream:
        json.dump(record, stream)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(stage, path)


@contextmanager
def storage_lock(job, shared=False, wait_s=0):
    path = storage_path(job) + ".lock"
    with open(path, "a") as stream:
        flock_until(stream, fcntl.LOCK_SH if shared else fcntl.LOCK_EX, wait_s, 0.1)
        yield stream


def copy_reservation_lock(name, shared=False, reserving=False):
    return copy_name_lock(os.path.dirname(storage_path("copy-lock-validation")), name, shared, reserving)


def begin_storage(header):
    with storage_lock(header["job_id"], wait_s=5):
        return _begin_storage_locked(header)


def _begin_storage_locked(header):
    job = header["job_id"]
    path = storage_path(job)
    root = job_root(job)
    link = os.path.join(BASE, "jobs", job)
    if any(os.path.lexists(candidate) for candidate in job_roots(job)) or os.path.lexists(link):
        raise RuntimeError("job storage already exists")
    prior = {}
    if os.path.exists(path):
        with open(path) as stream:
            prior = json.load(stream)
        if prior.get("state") != "reserved" or prior.get("wt_name") != header["wt_name"]:
            raise RuntimeError("job ownership already exists")
    record = dict(job=job, worktree=header.get("worktree"), wt_name=header["wt_name"], task=header.get("task"),
                  dependency_project=header.get("dependency_project"),
                  root=root, state="running", runner_pid=os.getpid(), pgid=None,
                  router_trees=prior.get("router_trees", []), lease_s=header.get("lease_s", 1260),
                  isolated_copy=prior.get("isolated_copy", False),
                  copy_outputs_pending=bool(header.get("proof_pulls") or header.get("pull_changed") or header.get("env_output_pulls")))
    if "disk_free_at_reserve_bytes" in prior:
        record["disk_free_at_reserve_bytes"] = prior["disk_free_at_reserve_bytes"]
    save_storage(record)
    with ExitStack() as rollback:
        rollback.callback(cancel_unbegun_storage, record)
        prepare_job_folders(record, link, rollback)
        rollback.pop_all()
    return record


def cancel_unbegun_storage(record):
    record["state"] = "cancelled"
    save_storage(record)
    overlay_release_for_record(record, "the runner could not begin the job")


def remove_unbegun_path(remove, path):
    with suppress(OSError):
        remove(path)


def prepare_job_folders(record, link, rollback):
    """Only undo paths this attempt created. A pre-existing path may be another job's."""
    root = record["root"]
    os.mkdir(root, 0o700)
    rollback.callback(remove_unbegun_path, os.rmdir, root)
    os.chmod(root, 0o700)               # private to the CI user whatever the umask; it is the job's TMPDIR
    os.mkdir(os.path.join(root, "tmp"), 0o700)
    rollback.callback(remove_unbegun_path, os.rmdir, os.path.join(root, "tmp"))
    if os.path.basename(root).startswith(SHORT_JOB_ROOT_PREFIX):
        with open(os.path.join(root, JOB_ROOT_OWNER), "x") as stream:
            rollback.callback(remove_unbegun_path, os.unlink, stream.name)
            stream.write(record["job"] + "\n")
    os.mkdir(link)
    rollback.callback(remove_unbegun_path, os.rmdir, link)
    record["outputs"] = link
    output_st = os.lstat(link)
    record["outputs_identity"] = [output_st.st_dev, output_st.st_ino]
    st = os.lstat(root)
    record.update(device=st.st_dev, inode=st.st_ino)
    save_storage(record)
    if LINUX:
        return
    while True:
        short = os.path.join(SHORT_TMP_BASE, "cr-" + os.urandom(4).hex())
        record["short_tmp"] = dict(path=short, target=os.path.join(root, "tmp"))
        save_storage(record)
        try:
            os.symlink(record["short_tmp"]["target"], short)
            rollback.callback(remove_unbegun_path, os.unlink, short)
            break
        except FileExistsError:
            continue
    st = os.lstat(short)
    record["short_tmp"].update(device=st.st_dev, inode=st.st_ino)
    save_storage(record)


def job_tmpdir(storage):
    """Use a real short path on Linux and a short symlink on macOS."""
    if LINUX and storage.get("root"):
        return os.path.join(storage["root"], "tmp")
    entry = storage["short_tmp"]
    return entry["target"] if LINUX else entry["path"]


def set_job_temp(env, storage, temporary=None):
    path = job_tmpdir(storage) if storage else temporary.name
    env.update(TMPDIR=path, TMP=path, TEMP=path)


def begin_job_temp(job):
    """A fallback job temp that maintenance can identify after a killed runner."""
    if not re.fullmatch(r"[A-Za-z0-9_-]+", job):
        raise ValueError("invalid temp job identity")
    temporary = tempfile.TemporaryDirectory(prefix="heavy-job-tmp-" + job + "-", dir=SHORT_TMP_BASE)
    with open(os.path.join(temporary.name, ".heavy-temp-owner.json"), "w") as stream:
        json.dump(dict(schema=1, job=job), stream)
    return temporary


NATIVE_FIXTURE_MARKERS = {
    "save-errors": (("worker.json", stat.S_ISREG), ("home", stat.S_ISDIR), ("out/entry.js", stat.S_ISREG)),
    "ci-evidence": (("verify-local", stat.S_ISDIR), ("pairing-ui/reproduction.json", stat.S_ISREG)),
    "ci-kit-compound": (("repo/.git", stat.S_ISDIR), ("repo/src/a.ts", stat.S_ISREG), ("remote.git/HEAD", stat.S_ISREG)),
    "heavy-fixture": ((".git", stat.S_ISDIR), ("test/example.test.ts", stat.S_ISREG), ("state", stat.S_ISREG)),
    "publish-git": (("origin/.git", stat.S_ISDIR), ("checkout/.git", stat.S_ISDIR)),
    "publish-step": (("run.sh", stat.S_ISREG), ("output", stat.S_ISREG)),
    "feature-switches": (("scripts/feature-switches-legacy.txt", stat.S_ISREG), ("src/example.ts", stat.S_ISREG)),
    "tooling-timeout-step": (("scenario.json", stat.S_ISREG), ("npm", stat.S_ISREG)),
    "tooling-timeout-classifier": (("result.json", stat.S_ISREG),),
}
NATIVE_FIXTURE_NAME = re.compile(r"(" + "|".join((*NATIVE_FIXTURE_MARKERS, "journeys-head")) + r")-[A-Za-z0-9]{6}")
NATIVE_FIXTURE_CHECKS_PER_SWEEP = 16


def native_fixture_owner(path):
    """Recognize scratch from the listed App tests by name and structure."""
    match = NATIVE_FIXTURE_NAME.fullmatch(os.path.basename(path))
    if not match:
        return None
    fixture = match[1]

    def marker(relative, check):
        target = os.path.join(path, relative)
        try:
            info = os.lstat(target)
        except FileNotFoundError:
            return False
        return os.path.realpath(target) == target and info.st_uid == os.getuid() and check(info.st_mode)

    if fixture == "journeys-head":
        with os.scandir(path) as entries:
            names = [entry.name for entry in entries if entry.is_dir(follow_symlinks=False)]
        git = [name for name in names if re.fullmatch(r"git-[A-Za-z0-9]{6}", name)]
        archive = [name for name in names if re.fullmatch(r"archive-[A-Za-z0-9]{6}", name)]
        if (len(git) != 1 or len(archive) != 1 or not marker(git[0] + "/.git", stat.S_ISDIR)
                or os.path.lexists(os.path.join(path, git[0], ".git", "index.lock"))
                or not marker(archive[0], stat.S_ISDIR)):
            return None
    else:
        markers = NATIVE_FIXTURE_MARKERS[fixture]
        if not all(marker(relative, check) for relative, check in markers):
            return None
        if any(relative.endswith(".git") and os.path.lexists(os.path.join(path, relative, "index.lock"))
               for relative, _ in markers):
            return None
    return dict(kind="native-test-fixture", fixture=fixture)


def job_temp_owner(path, native_jobs=None):
    """Recognize marked Heavy temp, native job or fixture scratch, and the legacy Web guard transport."""
    st = os.lstat(path)
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid():
        return None
    name = os.path.basename(path)
    if native_jobs and os.path.dirname(path) == os.path.dirname(native_jobs) and NATIVE_FIXTURE_NAME.fullmatch(name):
        return native_fixture_owner(path)
    match = re.fullmatch(r"heavy-job-tmp-([0-9]{14}-[0-9a-f]{4})-[A-Za-z0-9_]+", name)
    if match:
        marker = os.path.join(path, ".heavy-temp-owner.json")
        fd = os.open(marker, os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(fd) as stream:
            owner = json.load(stream)
        return dict(kind="heavy-job-temp", job=match.group(1)) if owner == dict(schema=1, job=match.group(1)) else None
    if os.path.dirname(path) == native_jobs:
        match = re.fullmatch(r"ovl-(\d{14}-[0-9a-f]{4})-\d{1,6}-([1-9]\d{0,8})", name)
        if match and not pid_alive(int(match[2])):
            return dict(kind="native-job-temp", job=match[1])
        return None
    # Old guard wrappers used mktemp -d, then moved .fix-guard to $work/job.
    if name != "job" or not re.fullmatch(r"tmp\.[A-Za-z0-9]{10}", os.path.basename(os.path.dirname(path))):
        return None
    if os.path.islink(os.path.dirname(path)):
        return None
    for relative in ("input.json", "package.json", "scripts/check-fix-guard.mjs", ".fix-objects", ".proof-trees"):
        entry = os.path.join(path, relative)
        if os.path.islink(entry) or not os.path.exists(entry):
            return None
    def read_json(name):
        fd = os.open(os.path.join(path, name), os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(fd) as stream:
            return json.load(stream)
    package, inputs = read_json("package.json"), read_json("input.json")
    if (not isinstance(package, dict) or not isinstance(inputs, dict)
            or package.get("name") != SITE["fix_guard"]["package"] or not re.fullmatch(r"[0-9a-f]{40}", inputs.get("base", ""))
            or not all(isinstance(inputs.get(key), dict) for key in ("parents", "candidates"))
            or not isinstance(inputs.get("commits"), list) or not isinstance(inputs.get("pack"), str)):
        return None
    return dict(kind=SITE["fix_guard"]["kind"], project=SITE["fix_guard"]["project"], base=inputs["base"])


def native_job_temp_root(host):
    if not LINUX and host in SITE["batch_runner_hosts"]:
        return SITE["batch_runner_jobs"] % host
    return None


JOB_TEMP = Target("job-temp", "job temp", "dir", own_only=True, age="tree", mount="busy", process="busy", size="tree",
                  unknown_size="error")
WT_JOB_SCRATCH = Target("wt-job-scratch", "wt job scratch", "dir", own_only=True, age="tree", mount="busy",
                        process="busy", size="tree", unknown_size="error")
JOB_FOLDER = Target("job-folder", "job folder", "dir", age="tree", mount="error", size="tree", unknown_size="error")
JOB_ROOT = Target("job-root", "job root", "dir", own_only=True, age="tree", size="tree", unknown_size="zero")
INCOMING = Target("incoming", "incoming", "file", mount="off", size="file")
ROUTER_TRASH = Target("router-trash", "router Trash", "dir")
RUNNER_BUNDLE = Target("runner-bundle", "runner bundle", "dir")
TOOL_STAGE = Target("tool-stage", "tool stage", "dir", own_only=True, size="tree")
MAC_RESULT_SUFFIXES = (
    ".resources.json", ".hygiene.json", ".hygiene-paths.json.gz",
    ".git-state.json", ".hygiene-error.json", ".command-timing.json",
)
MAC_ARTIFACTS = (
    (r"(\d{14}-[0-9a-f]{4})", "cache_h", Target("job-caches", "job cache", "dir", own_only=True, size="tree")),
    (r"(\d{14}-[0-9a-f]{4})(?:" + "|".join(map(re.escape, MAC_RESULT_SUFFIXES)) + ")", "results_h",
     Target("results", "job result", "file", own_only=True, mount="off", size="blocks")),
    (r"(\d{14}-[0-9a-f]{4})\.json", None, Target("owners", "owner record", "file", own_only=True, mount="off", size="blocks")),
)
ENDED_STATES = ("finished", "removed", "retired", "purged", "cancelled")


def reap_probes():
    return Probes(contains_mount, size_bytes, newest_mtime)


def idle_owner(job, now, ended, hold_copy=False):
    """The ended job's owner record ({} for none), or None while the record is not this job's, a state ended() refuses,
    a live runner, group or lease, or with hold_copy uncollected outputs hold it."""
    try:
        fd = os.open(storage_path(job), os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(fd) as stream:
            owner = json.load(stream)
            if not isinstance(owner, dict) or hold_copy and pending_copy_blocks_reserve(owner, now, stream.fileno(),
                                                                                       detached_dir):
                return None
    except FileNotFoundError:
        return None if detached_lease_live({"job": job}, now, detached_dir) else {}
    if owner.get("job") != job or not ended(owner.get("state")):
        return None
    if owner.get("runner_pid") and pid_alive(owner["runner_pid"]) or group_alive(owner.get("pgid")):
        return None
    return None if detached_lease_live(owner, now, detached_dir) else owner


def group_alive(pgid):
    """True while the process group lives or the record's group is not a positive number (fail closed)."""
    return bool(pgid) and (type(pgid) is not int or pgid < 0 or process_alive(pgid, os.killpg))


def cwd_inside(path, cwds):
    return any(cwd == path or cwd.startswith(path + "/") for cwd in cwds)


def reap_job_temp(live, dry=False, now=None, bases=None, native_host=None):
    """Sweep recognized job temp after 24 h and legacy test fixtures after 48 h."""
    now = time.time() if now is None else now
    out = dict(deleted=[], errors=[], kept_busy=[])
    if bases is None:
        bases = {SHORT_TMP_BASE, tempfile.gettempdir()}
        if not LINUX:
            try:
                bases.add(subprocess.check_output(["/usr/bin/getconf", "DARWIN_USER_TEMP_DIR"], text=True, timeout=5).strip())
            except (OSError, subprocess.SubprocessError) as error:
                out["errors"].append("Darwin user temp: %s" % error)
    candidates = set()
    native_jobs = native_job_temp_root(native_host)
    if native_jobs:
        try:
            if (os.path.realpath(native_jobs) == native_jobs and os.path.isdir(native_jobs)
                    and not contains_mount(native_jobs)):
                candidates.update(glob.glob(os.path.join(native_jobs, "ovl-*")))
            native_tmp = os.path.dirname(native_jobs)
            if os.path.realpath(native_tmp) == native_tmp and os.path.isdir(native_tmp) and not contains_mount(native_tmp):
                with os.scandir(native_tmp) as entries:
                    candidates.update(entry.path for entry in entries if NATIVE_FIXTURE_NAME.fullmatch(entry.name))
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            out["errors"].append("native job temp discovery: %s" % error)
    for base in bases:
        if not os.path.isabs(base):
            continue
        candidates.update(glob.glob(os.path.join(base, "heavy-job-tmp-*")))
        candidates.update(glob.glob(os.path.join(base, "tmp.*", "job")))
    owners = {}
    for path in sorted(candidates):
        try:
            if now - os.lstat(path).st_mtime >= 86400:
                owners[path] = job_temp_owner(path, native_jobs)
        except FileNotFoundError:
            continue
        except (OSError, ValueError, TypeError, RuntimeError, subprocess.SubprocessError) as error:
            out["errors"].append("%s: %s" % (path, error))
    fixture_checks = [NATIVE_FIXTURE_CHECKS_PER_SWEEP]

    def min_age_s(entry):
        return (48 if owners[entry.path]["kind"] == "native-test-fixture" else 24) * 3600

    def keep(entry):
        kind = owners[entry.path]["kind"]
        if entry.job in live or now - newest_mtime(entry.path) < min_age_s(entry):
            return "skip"
        if kind == "native-test-fixture":
            if not fixture_checks[0]:
                return "skip"
            fixture_checks[0] -= 1
        if kind == "native-job-temp" and (idle_owner(entry.job, now, ENDED_STATES.__contains__) is None
                                         or copy_claimed("ovl-" + entry.job)):
            return "busy"
        return "go"

    def still(entry):
        return "busy" if (job_temp_owner(entry.path, native_jobs) != owners[entry.path] or copy_has_process(entry.path)
                          or now - newest_mtime(entry.path) < min_age_s(entry)) else "go"

    def lock(entry):
        return storage_lock(entry.job) if owners[entry.path]["kind"] == "native-job-temp" and not dry else nullcontext()

    entries = [one for path, owner in owners.items() if owner for one in scanned(path, job=owner.get("job", ""))]
    swept = reap(entries, Rules(JOB_TEMP, 24 * 3600, lambda one: shutil.rmtree(one.found.path), keep=keep, still=still,
                                busy=lambda entry: copy_has_process(entry.path), lock=lock, size_timeout_s=60),
                 reap_probes(), dry=dry, now=now)
    out["deleted"].extend(dict(owners[one.found.path], path=one.found.path, bytes=one.size,
                               reason="job temp idle >=%dh; no live process" % (min_age_s(one.found) // 3600))
                          for one in swept.removed)
    out["errors"].extend(swept.errors)
    out["kept_busy"].extend(swept.kept_busy)
    return out


def wt_job_scratch_owner(path, projects=()):
    """Recognize sibling job scratch folders created beside a job copy in BASE/wt without .heavy markers."""
    wt_root = os.path.join(BASE, "wt")
    if (os.path.islink(wt_root) or os.path.dirname(path) != wt_root
            or os.path.islink(path) or os.path.lexists(os.path.join(path, ".heavy"))):
        return None
    st = os.lstat(path)
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid() or st.st_dev != os.stat(BASE).st_dev:
        return None
    name = os.path.basename(path)
    if re.fullmatch(r"unit-batch-static-[a-z0-9_]{8}", name):
        pkg = os.path.join(path, "package.json")
        if os.path.isfile(pkg) and not os.path.islink(pkg):
            return dict(kind="unit-batch-static")
        return None
    for project in projects:
        if not isinstance(project, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", project):
            continue
        if re.fullmatch(re.escape(project) + r"-journeys\.[A-Za-z0-9_]{6}", name):
            if os.path.lexists(os.path.join(path, ".git")):
                return None
            children = os.listdir(path)
            if ("home" not in children or "tmp" not in children
                    or not all(re.fullmatch(r"home|tmp|shots|results(?:-collision-\d+)?", child) for child in children)):
                return None
            for required in ("home", "tmp"):
                sub = os.path.join(path, required)
                if os.path.islink(sub) or not os.path.isdir(sub):
                    return None
            return dict(kind="journeys-scratch", project=project)
    return None


def wt_job_scratch_active(owner, jobs, unit_batch_prefix=None):
    """True while a running job of the matching family could still own this sibling scratch directory."""
    if owner["kind"] == "unit-batch-static":
        prefix = unit_batch_prefix if isinstance(unit_batch_prefix, str) and unit_batch_prefix else "unit-batch-"
        return any(str(job.get("task") or "").startswith(prefix) for job in jobs)
    if owner["kind"] == "journeys-scratch":
        prefix = owner["project"] + "-journeys"
        return any(str(job.get("task") or "").startswith(prefix) for job in jobs)
    return True


def reap_wt_job_scratch(dry=False, now=None, min_idle_s=1800, projects=(), unit_batch_prefix=None):
    """Sweep idle unit-batch-static-* and <project>-journeys.* sibling scratch folders in BASE/wt."""
    now = time.time() if now is None else now
    min_idle_s = max(1800.0, float(min_idle_s))
    out = dict(deleted=[], errors=[], kept_busy=[])
    wt_root = os.path.join(BASE, "wt")
    if os.path.islink(wt_root) or not os.path.isdir(wt_root):
        return out
    owners = {}
    for entry in sorted(os.scandir(wt_root), key=lambda item: item.name):
        try:
            owner = wt_job_scratch_owner(entry.path, projects)
        except FileNotFoundError:
            continue
        except OSError as error:
            out["errors"].append("%s: %s" % (entry.path, error))
            continue
        if owner:
            owners[entry.path] = owner

    def keep(entry):
        owner = owners[entry.path]
        if wt_job_scratch_active(owner, running_jobs(prune=False), unit_batch_prefix):
            return "busy"
        return "go"

    def still(entry):
        owner = owners[entry.path]
        if (wt_job_scratch_owner(entry.path, projects) != owner
                or wt_job_scratch_active(owner, running_jobs(prune=False), unit_batch_prefix)
                or copy_has_process(entry.path)
                or now - newest_mtime(entry.path) < min_idle_s):
            return "busy"
        return "go"

    entries = [one for path in owners for one in scanned(path, name=os.path.basename(path))]
    swept = reap(entries, Rules(WT_JOB_SCRATCH, min_idle_s, lambda one: remove_runner_directory(one.found.path),
                                keep=keep, still=still, busy=lambda entry: copy_has_process(entry.path),
                                size_timeout_s=60),
                 reap_probes(), dry=dry, now=now)
    out["deleted"].extend(dict(owners[one.found.path], name=one.found.name, path=one.found.path, bytes=one.size,
                               gb=round(one.size / 1e9, 2),
                               reason="wt job scratch idle >=%gm; no live job" % (min_idle_s / 60))
                          for one in swept.removed)
    out["errors"].extend(swept.errors)
    out["kept_busy"].extend(os.path.basename(path) for path in swept.kept_busy)
    return out


def retire_short_tmp(record, dry=False):
    entry = record.get("short_tmp")
    if not entry:
        return
    path = entry["path"]
    if (os.path.dirname(path) != SHORT_TMP_BASE or not re.fullmatch(r"cr-[0-9a-f]{8}", os.path.basename(path))
            or entry["target"] != os.path.join(record["root"], "tmp")):
        raise ValueError("short TMPDIR path mismatch")
    for target in (path, entry.get("trash")):
        if not target or not os.path.lexists(target):
            continue
        if target != path and (os.path.dirname(target) != os.path.join(os.path.expanduser("~"), ".Trash")
                or not re.fullmatch(re.escape(os.path.basename(path)) + r"(?:-\d+)?", os.path.basename(target))):
            raise ValueError("short TMPDIR Trash mismatch")
        st = os.lstat(target)
        if (not stat.S_ISLNK(st.st_mode) or os.readlink(target) != entry["target"]
                or (st.st_dev, st.st_ino) != (entry.get("device"), entry.get("inode"))):
            raise ValueError("short TMPDIR identity changed")
        if not dry:
            os.unlink(target)


def register_tree(storage, kind, path):
    tree = dict(kind=kind, path=path)
    if tree not in storage.setdefault("router_trees", []):
        storage["router_trees"].append(tree)
        save_storage(storage)


def size_bytes(paths, timeout_s=30):
    paths = [path for path in paths if os.path.lexists(path)]
    if not paths:
        return 0
    try:
        result = subprocess.run(["/usr/bin/du", "-sk"] + paths, capture_output=True,
                                text=True, check=True, timeout=timeout_s)
        rows = result.stdout.splitlines()
        if len(rows) != len(paths):
            raise ValueError("incomplete size")
        return sum(int(row.split()[0]) * 1024 for row in rows)
    except (OSError, ValueError, IndexError, subprocess.SubprocessError):
        return None


def finish_storage(record):
    """Record the finish and empty scratch before the next maintenance pass."""
    record.update(state="finished", finished_at=time.time())
    save_storage(record)
    with suppress(OSError, ValueError, subprocess.SubprocessError):
        empty_scratch(record)


def remove_private_mac_npm(record):
    """The npm download cache is private to the completed job. nmcache remains shared."""
    path = os.path.join(BASE, "job-caches", record["job"])
    identity = record["private_npm"]
    if (os.path.realpath(path) != os.path.join(os.path.realpath(BASE), "job-caches", record["job"])
            or identity.get("path") != path or group_alive(record.get("pgid"))):
        return False
    if contains_mount(path) or copy_has_process(path, process_copy_paths([path], max_age_s=LSOF_CACHE_S)):
        return False
    return remove_owned_tree(path, (identity.get("device"), identity.get("inode")))


def empty_scratch(record):
    """When a Linux job ends, empty its TMPDIR (<root>/tmp) and private caches (<root>/caches)
    at once. They are scratch only (outputs are in BASE/jobs/<id>); before, they stayed until the outputs were
    acknowledged or 24 h passed. The folders themselves stay, so the root keeps its
    identity for retire_storage. Not while the job's process group lives. Symlinks are removed, never followed."""
    root = record.get("root")
    if not root or root not in job_roots(record.get("job") or "") or not os.path.isdir(root) or os.path.islink(root):
        return []
    pgid = record.get("pgid")
    if pgid:
        try:
            os.killpg(int(pgid), 0)
            return []
        except (ProcessLookupError, PermissionError, ValueError, TypeError, OSError):
            pass
    emptied = []
    for name in ("tmp", "caches"):
        folder = os.path.join(root, name)
        if not os.path.isdir(folder) or os.path.islink(folder) or contains_mount(folder):
            continue
        for entry in os.scandir(folder):
            try:
                if entry.is_dir(follow_symlinks=False):
                    shutil.rmtree(entry.path, ignore_errors=True)
                else:
                    os.unlink(entry.path)
            except OSError:
                continue
        emptied.append(folder)
    return emptied


def same_identity(st, device, inode, path):
    """The recorded (device, inode) still names this directory. A volume that was unmounted and mounted again
    (such as a USB SSD) gets a new st_dev while every inode stays the same; finished jobs on it
    were then held forever as "identity changed". The device is accepted when it equals the device of the
    directory's parent, i.e. the directory still sits on the volume it is expected to be on."""
    if st.st_ino != inode:
        return False
    if st.st_dev == device:
        return True
    try:
        return st.st_dev == os.lstat(os.path.dirname(path.rstrip("/")) or "/").st_dev
    except OSError:
        return False


def remove_owned_tree(path, identity=None):
    if not os.path.lexists(path):
        return False
    if contains_mount(path):
        raise ValueError("refusing to remove a tree containing a mount")
    st = os.lstat(path)
    if not stat.S_ISDIR(st.st_mode) or (identity and not same_identity(st, identity[0], identity[1], path)):
        raise ValueError("job storage identity changed")
    def retry_readonly(function, failed, error):
        if not isinstance(error[1], PermissionError):
            raise error[1]
        parent = os.path.dirname(failed)
        if os.path.commonpath((path, parent)) != path:
            raise error[1]
        os.chmod(parent, stat.S_IMODE(os.stat(parent, follow_symlinks=False).st_mode) | stat.S_IWUSR)
        function(failed)
    shutil.rmtree(path, onerror=retry_readonly)
    return True


def retire_storage(job, dry=False, grace_s=24 * 3600, pressure=False, evict=False, disks=None):
    path = storage_path(job)
    try:
        with storage_lock(job):
            with open(path) as stream:
                record = json.load(stream)
            if record.get("job") != job:
                raise ValueError("job identity changed")
            state = record.get("state")
            if evict and state != "finished":
                return dict(job=job, action="held", reason="not finished")
            if state == "removed":
                return dict(job=job, action="already-removed")
            if state not in ("running", "finished", "retiring", "retired", "purging", "purged"):
                return dict(job=job, action="held", reason="outputs not ready")
            runner = record.get("runner_pid")
            if (state == "running" and (not isinstance(runner, int) or runner <= 0)) or (isinstance(runner, int) and runner > 0 and pid_alive(runner)):
                return dict(job=job, action="held", reason="live or unknown runner")
            if any(row.get("job") == job for row in running_jobs()):
                return dict(job=job, action="held", reason="running job")
            if record.get("pgid"):
                table = subprocess.run(["/bin/ps", "-A", "-o", "pgid="],
                                       capture_output=True, text=True, check=True, timeout=10).stdout
                if str(record["pgid"]) in table.split():
                    return dict(job=job, action="held", reason="live process group")
            if state == "running":
                if not dry:
                    record.update(state="finished", finished_at=time.time(), finish_reason="dead-runner")
                    save_storage(record)
                return dict(job=job, action="held", reason="dead runner detected")
            base_real = os.path.realpath(BASE)
            for directory in ("jobs", "job-caches", "results"):
                if os.path.commonpath((base_real, os.path.realpath(os.path.join(BASE, directory)))) != base_real:
                    raise ValueError("job storage parent escapes router")
            root = record.get("root") if record.get("root") in job_roots(job) else job_root(job)
            if record.get("root") != root:
                raise ValueError("job root mismatch")
            trash = record.get("trash")
            if trash and (os.path.dirname(trash) != os.path.join(os.path.expanduser("~"), ".Trash")
                    or not re.fullmatch(re.escape(LEGACY_JOB_ROOT_PREFIX + job) + r"(?:-\d+)?", os.path.basename(trash))):
                raise ValueError("invalid Trash destination")
            if state == "purged":
                pending = record.get("deleting_root")
                if any(target and os.path.lexists(target) for target in (root, trash, pending)):
                    return dict(job=job, action="held", reason="purged scratch reappeared")
                retire_short_tmp(record, dry=dry)
                if not dry:
                    record.update(state="finished", scratch_removed=True,
                                  finished_at=record.get("finished_at") or os.path.getmtime(path))
                    record.pop("trash_receipt", None)
                    record.pop("unacked_alert", None)
                    save_storage(record)
                return dict(job=job, action="migrated")
            now = time.time()
            finished = record.get("finished_at", os.path.getmtime(path))
            if type(finished) not in (float, int) or not 0 < finished <= now:
                return dict(job=job, action="held", reason="invalid finish time")
            legacy_fields = ("trash_receipt", "unacked_alert")
            if not dry and any(field in record for field in legacy_fields):
                record.setdefault("finished_at", finished)
                for field in legacy_fields:
                    record.pop(field, None)
                save_storage(record)
            age = now - finished
            ack = record.get("outputs_saved") is True
            if detached_lease_live(record, now, detached_dir):
                return dict(job=job, action="held", reason="live detached lease")
            pending_copy = copy_collection_pending(record)
            retention = 24 * 3600 if pressure and not pending_copy else UNACKNOWLEDGED_OUTPUT_RETENTION_S
            internal, civol = (disks is None or disk in disks for disk in ("internal", "civol"))
            scratch_due = (internal or civol) and not record.get("scratch_removed") and (ack or age >= 24 * 3600)
            outputs_due = civol and (ack or age >= retention)
            if not scratch_due and not outputs_due:
                if LINUX and not dry and not record.get("scratch_removed"):
                    empty_scratch(record)
                return dict(job=job, action="held", reason="TTL not reached")
            pending = record.get("deleting_root")
            if pending and (os.path.dirname(pending) != os.path.dirname(root) or not re.fullmatch(
                    re.escape(os.path.basename(root)) + r"\.rm-\d+", os.path.basename(pending))):
                raise ValueError("invalid pending removal path")
            roots = [target for target in (root, pending, trash) if target and os.path.lexists(target)]
            if len(roots) > 1:
                raise ValueError("multiple job roots")
            root_target = roots[0] if roots else None
            if record.get("scratch_removed") and root_target:
                return dict(job=job, action="held", reason="removed scratch reappeared")
            if root_target and os.path.lexists(root_target):
                st = os.lstat(root_target)
                if not stat.S_ISDIR(st.st_mode) or not same_identity(st, record.get("device"), record.get("inode"), root_target):
                    raise ValueError("job storage identity changed")
            cache = os.path.join(BASE, "job-caches", job)
            npm = record.get("private_npm")
            if os.path.lexists(cache):
                st = os.lstat(cache)
                if (not npm or npm.get("path") != cache or not stat.S_ISDIR(st.st_mode)
                        or not same_identity(st, npm.get("device"), npm.get("inode"), cache)):
                    raise ValueError("private npm cache identity changed")
            output = os.path.join(BASE, "jobs", job)
            if record.get("outputs", output) != output:
                raise ValueError("outputs path mismatch")
            if os.path.lexists(output):
                output_st = os.lstat(output)
                identity = record.get("outputs_identity")
                if (not stat.S_ISDIR(output_st.st_mode) or
                        (identity is not None and not same_identity(output_st, identity[0], identity[1], output))):
                    raise ValueError("outputs identity changed")
            retire_short_tmp(record, dry=True)
            reason = "outputs-saved" if ack else "disk-pressure" if evict or pressure else "ttl-expired"
            if dry:
                return dict(job=job, action="would-remove", reason=reason)
            record.setdefault("finished_at", finished)
            removed = []
            if scratch_due:
                if internal and root_target == root:
                    pending = root + ".rm-%d" % os.getpid()
                    if os.path.lexists(pending):
                        raise ValueError("pending removal path occupied")
                    record["deleting_root"] = pending
                    save_storage(record)
                    os.rename(root, pending)
                    root_target = pending
                for target in ((root_target if internal else None), (os.path.join(cache, "npm") if civol else None)):
                    if target and remove_owned_tree(target):
                        removed.append(target)
                if internal:
                    retire_short_tmp(record)
            if outputs_due or (scratch_due and civol and not pending_copy):
                detached = detached_dir(job)
                if remove_owned_tree(detached):
                    removed.append(detached)
                for suffix in ("", ".changed"):
                    target = os.path.join(BASE, "results", job + suffix)
                    if os.path.isfile(target) and not os.path.islink(target):
                        os.unlink(target)
                        removed.append(target)
            if outputs_due:
                if remove_owned_tree(output):
                    removed.append(output)
                record["copy_outputs_pending"] = False
            with router_log_stream(os.path.join(BASE, "removed.log")) as log_file:
                for target in removed:
                    kind = "outputs" if target == output else "cache" if target == os.path.join(cache, "npm") else "root" if target == root_target else None
                    logged_path = root if kind == "root" and target == pending else target
                    log_file.write(json.dumps(dict(time=now, job=job, task=record.get("task"), path=logged_path,
                                                   bytes=record.get("sizes", {}).get(kind), reason=reason)) + "\n")
            scratch_gone = not any(target and os.path.lexists(target) for target in (root, pending, trash, os.path.join(cache, "npm")))
            record.update(state="finished", scratch_removed=scratch_gone)
            if outputs_due and scratch_gone:
                record.update(state="removed", removed_at=now)
            save_storage(record)
            return dict(job=job, action="removed", paths=removed, reason=reason)
    except FileNotFoundError:
        return dict(job=job, action="held", reason="no ownership proof")
    except BlockingIOError:
        return dict(job=job, action="held", reason="live storage lease")


def maintain_storage(dry=False, grace_s=24 * 3600, floor_frac=0.10, internal_need_gb=0, civol_need_gb=0, internal_budget_gb=40, civol_budget_gb=40):
    out = []
    storage_path("maintenance")
    with open(os.path.join(BASE, "owners", ".maintenance.lock"), "a") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return dict(action="held", reason="maintenance already running")
        deadline = time.monotonic() + 45
        if not dry:
            for name in (".retire-cursor", ".purge-cursor", ".alert-size-cursor"):
                try:
                    os.unlink(os.path.join(BASE, "owners", name))
                except FileNotFoundError:
                    pass
        st = os.statvfs(BASE)
        pressure = st.f_bavail < st.f_blocks * floor_frac
        candidates = []
        for path in glob.glob(os.path.join(BASE, "owners", "*.json")):
            try:
                with open(path) as stream:
                    record = json.load(stream)
                job = record["job"]
                if path != storage_path(job):
                    continue
                state = record.get("state")
                age = time.time() - os.path.getmtime(path)
                if state in ("removed", "cancelled", "reserved") and age >= (2 * 3600 if state in ("reserved", "cancelled") else 86400):
                    if state in ("reserved", "cancelled") and (any(os.path.lexists(target) for target in job_roots(job))
                            or os.path.lexists(os.path.join(BASE, "jobs", job))):
                        continue
                    if not dry:
                        with storage_lock(job):
                            with open(path) as stream:
                                current = json.load(stream)
                            if current.get("state") != state or time.time() - os.path.getmtime(path) < (2 * 3600 if state in ("reserved", "cancelled") else 86400):
                                continue
                            owned_paths = [*job_roots(job),
                                           os.path.join(BASE, "jobs", job), os.path.join(BASE, "job-caches", job),
                                           current.get("trash"), current.get("deleting_root"),
                                           (current.get("short_tmp") or {}).get("path"),
                                           (current.get("short_tmp") or {}).get("trash")]
                            if any(target and os.path.lexists(target) for target in owned_paths):
                                continue
                            os.unlink(path)
                    continue
                if state == "removed":
                    # Skip removed roots so they do not consume the retirement budget.
                    continue
                candidates.append((0 if record.get("outputs_saved") is True else 1, record.get("finished_at") or os.path.getmtime(path), job, state))
            except (OSError, ValueError, KeyError, TypeError):
                continue
        def available(path):
            info = os.statvfs(path)
            return info.f_bavail * info.f_frsize / 1073741824.0
        initial_internal = available(job_root_base())
        initial_civol = available(BASE)
        if internal_need_gb > 0 or civol_need_gb > 0:
            for _, _, job, state in sorted(candidates):
                enough_internal = internal_need_gb <= 0 or available(job_root_base()) - initial_internal >= internal_need_gb
                enough_civol = civol_need_gb <= 0 or available(BASE) - initial_civol >= civol_need_gb
                if time.monotonic() >= deadline or (not dry and enough_internal and enough_civol):
                    break
                if state != "finished":
                    continue
                try:
                    out.append(retire_storage(job, dry, grace_s, pressure, evict=True, disks={disk for disk, needed in (("internal", not enough_internal), ("civol", not enough_civol)) if needed}))
                except (OSError, ValueError, subprocess.SubprocessError) as error:
                    out.append(dict(job=job, action="held", reason=str(error)))
        usage = [0, 0]
        unknown_sizes = []
        for _, _, job, _state in candidates:
            try:
                with open(storage_path(job)) as stream:
                    current = json.load(stream)
                if current.get("state") in ("removed", "purged", "cancelled", "reserved"):
                    continue
                sizes = current.get("sizes") or {}
                if current.get("state") == "finished" and any(sizes.get(key) is None for key in ("root", "cache", "outputs")):
                    with storage_lock(job):
                        with open(storage_path(job)) as stream:
                            current = json.load(stream)
                        if current.get("state") != "finished":
                            continue
                        current.setdefault("finished_at", os.path.getmtime(storage_path(job)))
                        sizes = current.setdefault("sizes", {})
                        paths = {"root": current.get("root") if current.get("root") in job_roots(job) else job_root(job),
                                 "cache": os.path.join(BASE, "job-caches", job),
                                 "outputs": os.path.join(BASE, "jobs", job)}
                        for key, target in paths.items():
                            remaining = deadline - time.monotonic()
                            if sizes.get(key) is None and remaining > 0:
                                sizes[key] = size_bytes([target], timeout_s=min(30, remaining))
                        save_storage(current)
                if any(sizes.get(key) is None for key in ("root", "cache", "outputs")):
                    unknown_sizes.append(job)
                if not current.get("scratch_removed"):
                    usage[0] += sizes.get("root") or 0
                    usage[1] += sizes.get("cache") or 0
                usage[1] += sizes.get("outputs") or 0
            except (OSError, ValueError, TypeError):
                continue
        if internal_need_gb > 0 or civol_need_gb > 0 or usage[0] > internal_budget_gb * 1073741824 or usage[1] > civol_budget_gb * 1073741824:
            for _, _, job, state in sorted(candidates):
                if state != "finished":
                    continue
                enough_internal = internal_need_gb <= 0 or available(job_root_base()) - initial_internal >= internal_need_gb
                enough_civol = civol_need_gb <= 0 or available(BASE) - initial_civol >= civol_need_gb
                if time.monotonic() >= deadline or (not dry and enough_internal and enough_civol and usage[0] <= internal_budget_gb * 1073741824 and usage[1] <= civol_budget_gb * 1073741824):
                    break
                try:
                    with open(storage_path(job)) as stream:
                        current = json.load(stream)
                    if current.get("state") != "finished":
                        continue
                    result = retire_storage(job, dry, grace_s, pressure, evict=True, disks={disk for disk, needed in (("internal", not enough_internal or usage[0] > internal_budget_gb * 1073741824), ("civol", not enough_civol or usage[1] > civol_budget_gb * 1073741824)) if needed})
                    out.append(result)
                    if result.get("action") == "removed":
                        sizes = current.get("sizes") or {}
                        removed = result.get("paths", [])
                        root = current.get("root", "")
                        if any(path == root or path.startswith(root + ".rm-") for path in removed):
                            usage[0] -= sizes.get("root") or 0
                        if os.path.join(BASE, "job-caches", job, "npm") in removed:
                            usage[1] -= sizes.get("cache") or 0
                        if os.path.join(BASE, "jobs", job) in removed:
                            usage[1] -= sizes.get("outputs") or 0
                except (OSError, ValueError, subprocess.SubprocessError) as error:
                    out.append(dict(job=job, action="held", reason=str(error)))
        for _, _, job, _state in sorted(candidates):
            if time.monotonic() >= deadline:
                break
            try:
                out.append(retire_storage(job, dry, grace_s, pressure))
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                out.append(dict(job=job, action="held", reason=str(error)))
        caches = cache_maintenance(dry) if time.monotonic() < deadline else []
    return dict(action="maintenance", retirements=out, pressure=pressure, caches=caches, unknown_sizes=unknown_sizes)


RESERVE_REPLACEABLE_STATES = ("cancelled", "removed", "purged", "expired", "released")


def copy_reservation_blockers(name, job, expired=None):
    blockers = copy_owner_blockers(os.path.join(BASE, "owners"), name, job, time.time(), detached_dir, expired)
    blockers += [record["job"] for record in running_jobs(prune=False)
                 if record.get("wt_name") == name and record.get("job") != job]
    return sorted(set(blockers))


def expire_copy_reservation(job, name):
    """Close an aged output claim under the copy reservation lock."""
    try:
        with storage_lock(job), open(storage_path(job)) as source:
            record = json.load(source)
            if record.get("job") != job or record.get("wt_name") != name:
                raise BlockingIOError
            if record.get("state") in ("reserved", "running") or pending_copy_blocks_reserve(
                    record, time.time(), source.fileno(), detached_dir):
                raise BlockingIOError
            if copy_collection_pending(record):
                record.setdefault("finished_at", os.fstat(source.fileno()).st_mtime)
                record["copy_outputs_pending"] = False
                save_storage(record)
    except FileNotFoundError:
        pass
    except BlockingIOError:
        raise RuntimeError("HEAVY_COPY_BUSY: %s: another reserved/running/uncollected job" % name) from None


def reserve_copy_holders(wt, rule, job=None):
    """At reservation: when no runner holds the copy's flock, end the processes ended jobs left in it, then
    -> a reason when the copy is still used by a process (the caller takes a sibling copy), else None. A held flock
    (a runner prepares or runs a job there) and a failed scan keep the old behaviour (None)."""
    if not os.path.isdir(wt) or os.path.islink(wt) or not known_router_copy(wt):
        return None
    lock = open_copy_lock_readonly(wt)      # never create a file in the copy at reservation
    if lock is None:
        return None
    with lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return None
        end_stale_copy_holders(wt, rule, job, where="copy reserve")
        held = stale_copy_holders(wt, rule, job=job)
        if not held or not (held["stale"] or held["kept"]):
            return None
        return "a process still uses the copy: %s" % ", ".join(
            "%d %s" % (pid, why) for pid, why in sorted(list(held["stale"].items()) + list(held["kept"].items())))


def open_copy_lock_readonly(wt):
    """The copy's existing lock file, opened read-only (flock works on it) and never created or followed; None when
    there is none (no runner ever took this copy) or it cannot be opened."""
    try:
        fd = os.open(copy_meta(wt, "lock"), os.O_RDONLY | os.O_NOFOLLOW)
    except (OSError, ValueError):
        return None
    return os.fdopen(fd)


def reap_copy_holders(wt, rule, dry=False):
    """Cleanup reaper: with the copy's flock free (non-blocking), end what ended jobs left in the copy.
    -> the ended (or, dry, the would-be-ended) processes; [] when a runner holds the flock."""
    lock = open_copy_lock_readonly(wt)
    if lock is None:
        return []
    with lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return []
        return end_stale_copy_holders(wt, rule, None, where="cleanup reaper", dry=dry)


def reserve_copy_storage(req):
    """Use the existing per-copy reservation lock, not a second lease scheme.

    A caller-side sibling claim cannot see the other caller or an orphaned
    remote runner. The host atomically rejects a conflicting name before sync.
    """
    with copy_reservation_lock(req["wt_name"], reserving=True), storage_lock(req["job"], wait_s=60):
        disk_free = None
        if not LINUX and STORAGE_PRESSURE_POLICY.get("storage_budget") and "mac_disk_need_gib" in req:
            need = float(req["mac_disk_need_gib"])
            legacy = float(STORAGE_PRESSURE_POLICY["storage_budget"].get("job_write_gib") or 5)
            allowance = positive_mac_disk_allowance(req)
            reserve_bytes = (max(need, legacy) if allowance is None else allowance) * 2**30
            if not math.isfinite(need) or need < 0 or (allowance is not None and allowance != need):
                raise RuntimeError("HEAVY_GATE_STORAGE_FLOOR")
            disk_free = available_storage_bytes()
            if disk_free < STORAGE_PRESSURE_POLICY["floor_gb"] * 1e9 + reserve_bytes:
                raise RuntimeError("HEAVY_GATE_STORAGE_FLOOR")
        if req.get("gate_min_free_gib") is not None:
            floor = float(req["gate_min_free_gib"])
            home = os.path.expanduser("~")
            if (BASE != os.path.join(home, "compute-router.noindex") or os.path.islink(BASE)
                    or not os.path.isdir(BASE) or os.stat(BASE).st_dev != os.stat(home).st_dev):
                raise RuntimeError("HEAVY_GATE_STORAGE_FLOOR")
            st = os.statvfs(BASE)
            if not math.isfinite(floor) or floor < 30 or st.f_bavail * st.f_frsize / 1073741824 < floor:
                raise RuntimeError("HEAVY_GATE_STORAGE_FLOOR")
        elif req.get("gate_min_free_gb") is not None:
            floor = float(req["gate_min_free_gb"])
            st = os.statvfs(BASE)
            if not math.isfinite(floor) or floor < 30 or st.f_bavail * st.f_frsize / 1e9 < floor:
                raise RuntimeError("HEAVY_GATE_STORAGE_FLOOR")
        policy = read_copy_hygiene_policy(BASE) or req.get("copy_hygiene") or {"mode": "off"}
        enforce = policy.get("mode") == "enforce"
        if enforce and req.get("copy_policy_protocol") != 1:
            raise RuntimeError("fresh caller copy reservation protocol required; no copy input was written")
        record = dict(job=req["job"], wt_name=req["wt_name"], worktree=req["worktree"], state="reserved")
        owner_host = req.get("owner_host")
        if isinstance(owner_host, str) and owner_host.strip():
            record["owner_host"] = owner_host.strip()
        prior = None
        if os.path.exists(storage_path(req["job"])):
            with open(storage_path(req["job"])) as source:
                prior = json.load(source)
            if prior.get("state") not in RESERVE_REPLACEABLE_STATES:
                if any(prior.get(key) != record[key] for key in ("job", "wt_name", "worktree", "state")):
                    raise RuntimeError("job ownership already exists (state %s)" % prior.get("state"))
        expired = []
        blockers = copy_reservation_blockers(req["wt_name"], req["job"], expired)
        wt = os.path.join(BASE, "wt", req["wt_name"])
        reason = "another reserved/running/uncollected job" if blockers else None
        rule = copy_busy_rule(req)
        if not reason and rule["enabled"]:
            held = reserve_copy_holders(wt, rule, req["job"])
            if held:
                log("copy-reserve collision copy=%s reason=%s" % (req["wt_name"], held))
                raise RuntimeError("HEAVY_COPY_BUSY: %s: %s" % (req["wt_name"], held))
        if not reason:
            if any(item.get("job") == req["job"] for item in running_jobs(prune=False)):
                raise RuntimeError("the same job already has a remote runner; refusing another sync")
            if os.path.lexists(wt) and not known_router_copy(wt):
                reason = "unknown or linked copy metadata"
            elif enforce and req.get("git_source_known") is False and os.path.lexists(os.path.join(wt, ".git")):
                reason = "unknown source commit needs a fresh copy without old Git state"
            elif copy_in_use(wt):
                reason = "copy lock held"
            else:
                paths = process_copy_paths([wt], exclude_pids=(os.getpid(),), max_age_s=LSOF_CACHE_S)
                if paths is None:
                    raise RuntimeError("copy process guard unavailable; no copy input was written")
                if copy_has_process(wt, paths):
                    reason = "live process still uses copy"
        if reason:
            log("copy-reserve collision copy=%s reason=%s blockers=%d" % (req["wt_name"], reason, len(blockers)))
            raise RuntimeError("HEAVY_COPY_BUSY: %s: %s" % (req["wt_name"], reason))
        if enforce:
            record["isolated_copy"] = True
        if disk_free is not None:
            if prior and prior.get("state") == "reserved":
                disk_free = prior.get("disk_free_at_reserve_bytes", disk_free)
            record["disk_free_at_reserve_bytes"] = disk_free
        for job in expired:
            expire_copy_reservation(job, req["wt_name"])
        if prior is None or prior.get("state") in RESERVE_REPLACEABLE_STATES or enforce:
            save_storage(record)
    return dict(job=req["job"], action="reserved")


def save_outputs(items):
    acknowledgments = []
    with open(os.path.join(BASE, "owners", ".acknowledgments.lock"), "a") as batch_lock:
        fcntl.flock(batch_lock, fcntl.LOCK_EX)
        for item in items:
            job = item.get("job")
            try:
                with storage_lock(job):
                    with open(storage_path(job)) as stream:
                        record = json.load(stream)
                    if record.get("job") != job:
                        raise ValueError("job identity changed")
                    record.update(outputs_saved=True, copy_outputs_pending=False)
                    record["collection"] = {key: item[key] for key in ("copied_bytes", "pulls") if key in item}
                    save_storage(record)
                overlay_release_for_record(record, "outputs saved")   # the per-job layer goes now
                acknowledgments.append(dict(job=job, action="outputs-saved"))
            except FileNotFoundError:
                acknowledgments.append(dict(job=job, action="already-removed"))
            except (OSError, ValueError, TypeError, KeyError):
                acknowledgments.append(dict(job=job, action="held", reason="acknowledgment unavailable"))
    return acknowledgments


def cmd_storage():
    req = json.load(sys.stdin)
    ensure_dirs()
    if req.get("action") == "reserve":
        print(json.dumps(dict({"acknowledgments": save_outputs(req["acknowledgments"])} if req.get("acknowledgments") else {}, **reserve_copy_storage(req), **disk_probe_reply(req))))
    elif req.get("action") == "cancel-reserve":
        cancelled = None
        with storage_lock(req["job"], wait_s=60):
            path = storage_path(req["job"])
            if os.path.exists(path):
                with open(path) as stream:
                    record = json.load(stream)
                if record.get("state") == "reserved" and record.get("wt_name") == req.get("wt_name") and record.get("worktree") == req.get("worktree"):
                    record["state"] = "cancelled"
                    save_storage(record)
                    cancelled = record
                elif record.get("state") != "cancelled":
                    raise RuntimeError("reservation ownership changed")
        if cancelled:
            overlay_release_for_record(cancelled, "reservation cancelled")
        print(json.dumps(dict(job=req["job"], action="cancelled")))
    elif req.get("action") == "maintain":
        print(json.dumps(maintain_storage(req.get("dry", False), floor_frac=float(req.get("civol_floor_frac", 0.10)),
                                          internal_need_gb=max(0, float(req.get("internal_need_gb", 0))),
                                          civol_need_gb=max(0, float(req.get("civol_need_gb", 0))),
                                          internal_budget_gb=max(0, float(req.get("internal_scratch_gb", 40))),
                                          civol_budget_gb=max(0, float(req.get("civol_jobs_gb", 40))))))
    elif req.get("action") == "outputs-saved-batch":
        print(json.dumps(dict(acknowledgments=save_outputs(req.get("acknowledgments", [])))))
    else:
        with storage_lock(req["job"]):
            with open(storage_path(req["job"])) as stream:
                record = json.load(stream)
            if not req.get("dry"):
                record.update(outputs_saved=True, copy_outputs_pending=False)
                record["collection"] = {key: req[key] for key in ("copied_bytes", "pulls") if key in req}
                save_storage(record)
        if not req.get("dry"):
            overlay_release_for_record(record, "outputs saved")   # the per-job layer goes now
        print(json.dumps(dict(job=req["job"], action="outputs-saved")))


CACHE_BUDGETS = {"npm": 1, "pnpm": 2, "playwright": 4, "node": 0.5}
CACHE_CHECK_INTERVAL_S = 15 * 60


def cache_maintenance(dry=False):
    stamp = os.path.join(BASE, "cache-leases", ".budget-check")
    if os.path.exists(stamp) and time.time() - os.path.getmtime(stamp) < CACHE_CHECK_INTERVAL_S:
        return dict(action="deferred", reason="budget check interval")
    if not dry:
        touch(stamp)  # back off even if a scan times out; called under the maintenance lease
    return dict(action="checked", caches=prune_caches(dry))


def shared_caches():
    home = os.path.expanduser("~")
    # The CI-volume npm root only counts while the router base itself is on that volume; with the base moved to the
    # internal disk (a wedged USB drive), a du/walk of the volume's npm-cache blocked cleanup for over an hour.
    roots = {"npm": [os.path.join(home, ".npm")]
                    + ([os.path.join(BASE, "npm-cache")] if LINUX else []),
             "pnpm": [os.path.join(home, "Library", "pnpm", "store"),
                                  os.path.join(home, ".local", "share", "pnpm", "store")],
             "playwright": [playwright_cache()],
             "node": [os.path.join(tempfile.gettempdir(), "node-compile-cache")]}
    return sorted({(kind, os.path.realpath(root)) for kind, paths in roots.items() for root in paths})


def cache_lock_path(root):
    return os.path.join(BASE, "cache-leases", hashlib.sha256(root.encode()).hexdigest() + ".lock")


def lease_caches(storage, env):
    private = os.path.join(storage["root"], "caches")
    npm = os.path.join(BASE, "job-caches", storage["job"])
    storage["private_npm"] = dict(path=npm)
    save_storage(storage)
    os.mkdir(npm)
    st = os.lstat(npm)
    storage["private_npm"].update(device=st.st_dev, inode=st.st_ino)
    env["npm_config_cache"] = os.path.join(npm, "npm")
    env["NODE_COMPILE_CACHE"] = os.path.join(private, "node")
    for key in ("npm_config_cache", "NODE_COMPILE_CACHE"):
        os.makedirs(env[key], exist_ok=True)
    env["NPM_CONFIG_CACHE"] = env["npm_config_cache"]
    leases = []
    storage["cache_leases"] = []
    for kind, root in shared_caches():
        if kind not in ("pnpm", "playwright"):
            continue
        stream = open(cache_lock_path(root), "a")
        fcntl.flock(stream, fcntl.LOCK_SH)
        leases.append(stream)
        storage["cache_leases"].append(root)
    save_storage(storage)
    return leases


def browser_pins(cache):
    metadata = set()
    for directory, dirs, files in os.walk(os.path.join(BASE, "wt")):
        if "node_modules" in dirs:
            path = os.path.join(directory, "node_modules", "playwright-core", "browsers.json")
            if os.path.isfile(path):
                metadata.add(path)
        dirs[:] = [d for d in dirs if d not in ("node_modules", ".git", ".heavy", "dist", ".next", ".wrangler")]
    for link in glob.glob(os.path.join(cache, ".links", "*")):
        try:
            with open(link) as stream:
                package = stream.read().strip()
            if os.path.isdir(package):
                metadata.add(os.path.join(package, "browsers.json"))
        except OSError:
            return None
    pins = set()
    for path in metadata:
        try:
            with open(path) as stream:
                browsers = json.load(stream)["browsers"]
            for browser in browsers:
                revisions = {str(browser["revision"])} | {str(v) for v in browser.get("revisionOverrides", {}).values()}
                pins.update(browser["name"].replace("-", "_") + "-" + revision for revision in revisions)
        except (OSError, ValueError, KeyError, TypeError):
            return None
    return pins


def cache_entries(kind, root):
    if kind == "npm":
        paths = [os.path.join(root, "_cacache")]  # _npx packages can pin Playwright builds or serve long-lived tools
    else:
        patterns = {"pnpm": r"v\d+", "node": r"v\d+\..+",
                    "playwright": r"(?:chromium|chromium_headless_shell|chromium_tip_of_tree|chromium_tip_of_tree_headless_shell|firefox|webkit|ffmpeg)-\d+"}
        paths = [os.path.join(root, name) for name in os.listdir(root) if re.fullmatch(patterns[kind], name)]
    return [p for p in paths if os.path.isdir(p) and not os.path.islink(p)]


def nonrouter_node_users(jobs):
    """No argv/env inspection. Unknown process ownership holds all shared npm eviction."""
    try:
        table = subprocess.run(["/bin/ps", "-A", "-o", "pid=,ppid=,comm="],
                               capture_output=True, text=True, check=True, timeout=5)
        if table.returncode or not table.stdout.strip():
            return True
        processes = {}
        for line in table.stdout.splitlines():
            pid, parent, command = line.strip().split(None, 2)
            processes[int(pid)] = (int(parent), os.path.basename(command).lower())
        owned = {int(j["pid"]) for j in jobs if j.get("cache_policy") and j.get("pid")}
        while True:
            expanded = owned | {pid for pid, (parent, _) in processes.items() if parent in owned}
            if expanded == owned:
                break
            owned = expanded
        return any(pid not in owned and re.fullmatch(r"(?:node(?:js)?|npm|npx)(?:-cli\.js)?(?:\s.*)?", name)
                   for pid, (_, name) in processes.items())
    except (OSError, ValueError, subprocess.SubprocessError):
        return True


def prune_caches(dry=False):
    out = []
    roots = [(kind, root) for kind, root in shared_caches() if os.path.isdir(root)]
    jobs = running_jobs()
    if any(not j.get("cache_policy") for j in jobs):
        return [dict(kind=kind, root=root, budget_gib=CACHE_BUDGETS[kind], removed=[],
                     held="running job without cache leases") for kind, root in roots]
    # Snapshot every browser pin before npm can change any package metadata.
    pins_by_root = {root: browser_pins(root) for kind, root in roots if kind == "playwright"}
    npm_held = nonrouter_node_users(jobs)
    roots.sort(key=lambda item: item[0] == "npm")
    totals = {kind: sum(du_gb(root) for k, root in roots if k == kind) for kind in CACHE_BUDGETS}
    for kind, root in roots:
        row = dict(kind=kind, root=root, budget_gib=CACHE_BUDGETS[kind], removed=[])
        out.append(row)
        if kind == "npm" and npm_held:
            row.update(held="non-router npm/npx/node users or unknown process ownership")
            continue
        with open(cache_lock_path(root), "a") as lease:
            try:
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                row.update(held="live cache lease")
                continue
            pins = pins_by_root[root] if kind == "playwright" else set()
            if pins is None:
                row.update(held="unreadable browser pins")
                continue
            total = du_gb(root)
            row["before_gib"] = total
            if totals[kind] <= CACHE_BUDGETS[kind]:
                row["after_gib"] = total
                continue
            opened = subprocess.run([LSOF, "-nP", "-t", "+D", root],
                                    capture_output=True, text=True, timeout=5)
            if opened.returncode != 1 or opened.stderr.strip():
                row.update(held="open cache files or unknown users")
                continue
            candidates = sorted(cache_entries(kind, root), key=os.path.getmtime)
            for path in candidates:
                if totals[kind] <= CACHE_BUDGETS[kind]:
                    break
                if os.path.basename(path) in pins:
                    continue
                size = du_gb(path)
                if not dry:
                    shutil.rmtree(path)
                total -= size
                totals[kind] -= size
                row["removed"].append(os.path.basename(path))
            row["after_gib"] = max(0, total) if dry else du_gb(root)
            if totals[kind] > CACHE_BUDGETS[kind]:
                row["held"] = "pinned builds or unowned entries exceed budget"
    for row in out:
        row["kind_total_after_gib"] = round(max(0, totals[row["kind"]]), 6)
    return out



def touch(p):
    with open(p, "a"):
        pass
    os.utime(p, None)


def pid_alive(pid):
    try:
        os.kill(pid, 0)  # signal 0: existence check only
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def running_jobs(prune=True):
    """Job records of live jobs. prune: remove the record of a dead job (the sampler only reads: prune=False)."""
    out = []
    for f in glob.glob(os.path.join(BASE, "running", "*.json")):
        try:
            with open(f) as stream:
                j = json.load(stream)
        except Exception:
            continue
        if pid_alive(int(j.get("pid", 0))):
            out.append(j)
        elif prune:
            try:
                os.unlink(f)
            except OSError:
                pass
    return out


def preland_renice(exclude=None):
    """Lower routed work while a preland job runs, then restore its original nice."""
    directory = os.path.join(BASE, "running")
    state_path = os.path.join(BASE, "preland-renice-state.json")
    lock_path = os.path.join(BASE, "preland-renice.lock")
    os.makedirs(directory, exist_ok=True)
    with open(lock_path, "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if exclude:
            try:
                os.unlink(os.path.join(directory, exclude + ".json"))
            except FileNotFoundError:
                pass
        try:
            with open(state_path) as stream:
                state = json.load(stream)
        except (OSError, ValueError):
            state = {}
        def save_state():
            fd, temporary = tempfile.mkstemp(prefix=".preland-renice-", dir=BASE)
            with os.fdopen(fd, "w") as stream:
                json.dump(state, stream)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, state_path)
        jobs = [row for row in running_jobs() if row.get("job") != exclude]
        active = any(row.get("preland") and row.get("phase") == "run" for row in jobs)
        if active:
            try:
                table = subprocess.run(["/bin/ps", "-A", "-o", "pid=,ppid=,pgid=,%cpu=,rss="],
                                       capture_output=True, text=True, timeout=5, check=True).stdout
                processes = ps_table(table)
                for job in jobs:
                    if (job.get("preland") or str(job.get("task") or "").startswith(SITE["thin_task_prefix"])
                            or job.get("phase") != "run"):
                        continue
                    root = int(job["pid"])
                    for pid in sorted(job_tree(processes, root)):
                        identity = process_footprint(pid)
                        if not identity:
                            continue
                        key = str(pid)
                        if key in state and state[key]["identity"] == list(identity[0]):
                            continue
                        uid = subprocess.run(["/bin/ps", "-p", key, "-o", "uid="], capture_output=True,
                                             text=True, timeout=3, check=True).stdout.strip()
                        if uid != str(os.getuid()):
                            continue
                        old = os.getpriority(os.PRIO_PROCESS, pid)
                        parent = str(processes.get(pid, (0,))[0])
                        parent_state = state.get(parent)
                        if parent_state and old == parent_state["raised"]:
                            original = parent_state["original"]
                            raised = old
                        else:
                            original, raised = old, min(20, old + 5)
                        if raised != old and not can_restore_priority():
                            continue        # never lower a priority that this host cannot give back
                        state[key] = {"identity": list(identity[0]), "original": original, "raised": raised}
                        save_state()
                        try:
                            os.setpriority(os.PRIO_PROCESS, pid, raised)     # a higher nice value needs no sudo
                        except OSError:
                            state.pop(key, None)
            except (OSError, ValueError, subprocess.SubprocessError):
                pass
        else:
            for key, row in list(state.items()):
                try:
                    pid = int(key)
                    identity = process_footprint(pid)
                    if not identity or list(identity[0]) != row["identity"]:
                        state.pop(key, None)
                        continue
                    if os.getpriority(os.PRIO_PROCESS, pid) != row["raised"]:
                        state.pop(key, None)
                        continue
                    if restore_priority(int(row["original"]), pid) == 0:
                        state.pop(key, None)
                except (OSError, ValueError, subprocess.SubprocessError):
                    continue
        save_state()
        return active or bool(state)


def restore_priority_argv(value, pid):
    """The root helper (only the caller's own processes, values 0..20); else sudo renice where sudoers allows it."""
    if root_helper_ready():
        return ["/usr/bin/sudo", "-n", ROOT_HELPER, "renice", str(value), str(pid)]
    return ["/usr/bin/sudo", "-n", "/usr/bin/renice", str(value), "-p", str(pid)]


def restore_priority(value, pid):
    return subprocess.run(restore_priority_argv(value, pid), stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, timeout=5).returncode


_RESTORE_PRIORITY = []


def can_restore_priority():
    """A lower nice value needs root: the root helper, or a sudoers rule for /usr/bin/renice. Checked once."""
    if not _RESTORE_PRIORITY:
        ok = root_helper_ready()
        if not ok:
            try:
                ok = subprocess.run(["/usr/bin/sudo", "-n", "-l", "/usr/bin/renice"], stdin=subprocess.DEVNULL,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=5).returncode == 0
            except (OSError, subprocess.SubprocessError):
                ok = False
        _RESTORE_PRIORITY.append(ok)
    return _RESTORE_PRIORITY[0]


def cmd_preland_guard():
    owner = int(sys.argv[2])
    started = int(sys.argv[3])
    while True:
        identity = process_footprint(owner)
        if not identity or identity[0] != (owner, started):
            break
        time.sleep(3)
    # One guard at a time does this duty. Before, each guard of each ended pre-land job looped here while any
    # pre-land job ran, which on a busy mini is always: 35 to 110 guards per mini, 12 to 39 % of a core, each one a
    # `ps` and a lock each 3 s. A guard that finds another
    # guard on duty ends; the one on duty goes on until no pre-land job runs and each priority is restored.
    with open(os.path.join(BASE, "preland-guard.lock"), "a") as duty:
        try:
            fcntl.flock(duty, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return
        while preland_renice():
            time.sleep(3)


def warning_swap_sample():
    """Read swap counters and usage for a fresh warning-pressure execution check."""
    if LINUX:
        counts, info = proc_vmstat("pswpin", "pswpout"), proc_meminfo()
        if "pswpin" not in counts or "SwapTotal" not in info:
            raise ValueError("missing swap counters")
        return {"at": time.monotonic(), "in": counts["pswpin"], "out": counts["pswpout"],
                "used": (info["SwapTotal"] - info.get("SwapFree", 0)) / 2 ** 30, "free": info.get("SwapFree", 0) / 2 ** 30}
    vm = subprocess.run(["/usr/bin/vm_stat"], capture_output=True, text=True, timeout=5, check=True).stdout
    swap = subprocess.run(["/usr/sbin/sysctl", "-n", "vm.swapusage"], capture_output=True, text=True, timeout=5, check=True).stdout
    def counter(name):
        match = re.search(r"^" + name + r":\s*(\d+)\.?\s*$", vm, re.M)
        if not match:
            raise ValueError("missing " + name)
        return int(match.group(1))
    def gib(name):
        match = re.search(r"\b" + name + r"\s*=\s*([0-9.]+)([KMG])", swap, re.I)
        if not match:
            raise ValueError("missing swap " + name)
        return float(match.group(1)) * {"K": 1/1048576, "M": 1/1024, "G": 1}[match.group(2).upper()]
    return {"at": time.monotonic(), "in": counter("Swapins"), "out": counter("Swapouts"),
            "used": gib("used"), "free": gib("free")}


def warning_swap_ok(previous, sample, policy):
    """Apply the same swap thresholds to two fresh samples; unknown counters fail closed."""
    if previous is None:
        return False
    try:
        elapsed = sample["at"] - previous["at"]
        ins, outs = sample["in"] - previous["in"], sample["out"] - previous["out"]
        if not all(math.isfinite(v) and v >= 0 for v in (elapsed, ins, outs, sample["used"], sample["free"])) or elapsed == 0:
            return False
        out_rate, swap_rate = outs * 60 / elapsed, (ins + outs) * 60 / elapsed
        for value, limit in ((out_rate, policy.get("max_swapout_pages_per_min", 3000)),
                             (swap_rate, policy.get("max_swap_pages_per_min", 12000)),
                             (sample["used"], policy.get("max_swap_used_gb", 16))):
            if limit is not None and (not math.isfinite(float(limit)) or float(limit) < 0 or value > float(limit)):
                return False
        minimum = policy.get("min_swap_free_gb")
        if minimum is not None and (not math.isfinite(float(minimum)) or float(minimum) < 0):
            return False
        return not (minimum is not None and sample["free"] < float(minimum) and out_rate > 0)
    except (KeyError, TypeError, ValueError, OverflowError, ZeroDivisionError):
        return False


def execution_memory_ready(level, free, floor, policy, previous, sample_swap=warning_swap_sample):
    """Keep the legacy gate unless a warning policy is present and fresh swap data is safe."""
    if level == 1 and free >= floor:
        return True, None
    if level != 2 or not isinstance(policy, dict):
        return False, None
    warning_floor = float(policy.get("warning_block_free_pct", 30))
    if not math.isfinite(warning_floor) or not 0 <= warning_floor <= 100 or free < max(floor, warning_floor):
        return False, None
    sample = sample_swap()
    return warning_swap_ok(previous, sample, policy), sample


def mac_ram_pct(vm_text=None, memsize=None):
    """Physical app, wired and occupied compressor pages as a share of installed RAM."""
    if vm_text is None:
        vm_text = subprocess.run(["/usr/bin/vm_stat"], capture_output=True, text=True, timeout=5).stdout
    if memsize is None:
        memsize = int(subprocess.run(["/usr/sbin/sysctl", "-n", "hw.memsize"],
                                    capture_output=True, text=True, timeout=5).stdout.strip())
    page_size = int(re.search(r"page size of (\d+) bytes", vm_text).group(1))
    if page_size <= 0 or memsize <= 0:
        raise ValueError("invalid macOS RAM or page size")

    def pages(label):
        return int(re.search(r"^" + re.escape(label) + r":\s*(\d+)", vm_text, re.M).group(1))

    app = max(0, pages("Anonymous pages") - pages("Pages purgeable"))
    used = app + pages("Pages wired down") + pages("Pages occupied by compressor")
    return round(min(100.0, 100.0 * used * page_size / memsize), 1)


def mem_used_pct(vm_text=None, memsize=None):
    """Mac physical RAM use or Linux RAM and swap demand, in percent."""
    try:
        if LINUX and vm_text is None:
            info = proc_meminfo()
            swap = info.get("SwapTotal", 0) - info.get("SwapFree", 0)
            return round(100.0 * (info["MemTotal"] - info["MemAvailable"] + swap) / info["MemTotal"], 1)
        return mac_ram_pct(vm_text, memsize)
    except Exception:
        return None


MEM_SWAP_STATE = os.path.join(SHORT_TMP_BASE, "cr-probe-swap-%d.json" % os.getuid())
MEM_TOP_FROM_PCT = 70.0


def mem_parts(vm_text=None, memsize=None, swap_text=None, now=None, state_path=None):
    """Report physical RAM use, swap use and recent swap-outs separately."""
    try:
        if LINUX and vm_text is None:
            info = proc_meminfo()
            ram = 100.0 * (info["MemTotal"] - info["MemAvailable"]) / info["MemTotal"]
            swap_bytes = float(info.get("SwapTotal", 0) - info.get("SwapFree", 0))
            outs = proc_vmstat("pswpout").get("pswpout")
        else:
            if vm_text is None:
                vm_text = subprocess.run(["/usr/bin/vm_stat"], capture_output=True, text=True, timeout=5).stdout
            if memsize is None:
                memsize = int(subprocess.run(["/usr/sbin/sysctl", "-n", "hw.memsize"],
                                            capture_output=True, text=True, timeout=5).stdout.strip())
            ram = mac_ram_pct(vm_text, memsize)
            page = re.search(r"page size of (\d+) bytes", vm_text)
            free = re.search(r"^Pages free:\s*(\d+)", vm_text, re.M)
            compressed = re.search(r"^Pages occupied by compressor:\s*(\d+)", vm_text, re.M)
            if swap_text is None:
                swap_text = subprocess.run(["/usr/sbin/sysctl", "-n", "vm.swapusage"], capture_output=True, text=True, timeout=5).stdout
            swap = re.search(r"\bused\s*=\s*([0-9.]+)([KMG])", swap_text or "", re.I)
            swap_bytes = float(swap.group(1)) * {"K": 1024, "M": 1048576, "G": 1073741824}[swap.group(2).upper()] if swap else 0.0
            found = re.search(r"^Swapouts:\s*(\d+)", vm_text, re.M)
            outs = int(found.group(1)) if found else None
        out = {"ram_pct": round(ram, 1), "swap_gb": round(swap_bytes / 1073741824.0, 2), "swapout_rate": None}
        if vm_text is not None and page and free and compressed:
            scale = 100 * int(page.group(1)) / memsize
            out.update(physical_free_pct=int(free.group(1)) * scale, compressor_pct=int(compressed.group(1)) * scale)
        now = time.time() if now is None else now
        path = state_path or MEM_SWAP_STATE
        try:
            with open(path) as stream:
                prev = json.load(stream)
        except (OSError, ValueError):
            prev = {}
        if outs is not None:
            age = now - float(prev.get("t") or 0)
            if isinstance(prev.get("out"), int) and 5 <= age <= 600 and outs >= prev["out"]:
                out["swapout_rate"] = round((outs - prev["out"]) * 60.0 / age)
                prev = {"t": now, "out": outs, "rate": out["swapout_rate"]}
            elif 0 <= age < 5 and prev.get("rate") is not None:
                out["swapout_rate"] = prev["rate"]          # a second caller probed a moment ago: keep its rate
            else:
                prev = {"t": now, "out": outs, "rate": None}
            if not (0 <= age < 5):
                try:
                    tmp = path + ".%d" % os.getpid()
                    with open(tmp, "w") as stream:
                        json.dump(prev, stream)
                    os.replace(tmp, path)
                except OSError:
                    pass
        return out
    except Exception:
        return {}


def mem_group(command):
    """A process name for the memory holders list: one name per kind of process."""
    name = os.path.basename(str(command or "").strip()) or "?"
    low = name.lower()
    if low.startswith("com.apple.virtua") or low.startswith("qemu") or low in ("vfkit", "krunkit"):
        return "Colima VM" if os.path.isdir(os.path.expanduser("~/.colima")) else "VM"
    if "chrome" in low or "chromium" in low:
        return "Chrome"
    return name


def mem_top(limit=3, top_text=None):
    """The biggest memory holders, grouped by kind -> [{"name", "gb", "n"}], largest first. macOS: `top`'s
    MEM column (the physical footprint: a Virtualization VM's guest memory is in it, `ps` RSS misses it); Linux: RSS.
    Never raises; [] on failure."""
    try:
        groups = {}
        if LINUX and top_text is None:
            text = subprocess.run(["ps", "-eo", "rss=,comm="], capture_output=True, text=True, timeout=5).stdout
            for line in text.splitlines():
                parts = line.split(None, 1)
                if len(parts) == 2 and parts[0].isdigit():
                    row = groups.setdefault(mem_group(parts[1]), [0.0, 0])
                    row[0] += int(parts[0]) * 1024.0
                    row[1] += 1
        else:
            if top_text is None:
                top_text = subprocess.run(["/usr/bin/top", "-l", "1", "-o", "mem", "-n", "40", "-stats", "command,mem"],
                                          capture_output=True, text=True, timeout=8).stdout
            units = {"B": 1.0, "K": 1024.0, "M": 1048576.0, "G": 1073741824.0, "T": 1099511627776.0}
            seen = False
            for line in top_text.splitlines():
                if line.split()[:2] == ["COMMAND", "MEM"]:
                    seen = True
                    continue
                found = re.match(r"^(.*?)\s+([0-9.]+)([BKMGT])[+-]?\s*$", line) if seen else None
                if found:
                    row = groups.setdefault(mem_group(found.group(1)), [0.0, 0])
                    row[0] += float(found.group(2)) * units[found.group(3)]
                    row[1] += 1
        rows = sorted(groups.items(), key=lambda kv: -kv[1][0])[:limit]
        return [{"name": name, "gb": round(size / 1073741824.0, 1), "n": n} for name, (size, n) in rows]
    except Exception:
        return []


def mem_free_pct():
    if LINUX:
        free = linux_memory()[1]
        return -1 if free is None else free
    try:
        o = subprocess.run(["/usr/bin/memory_pressure", "-Q"], capture_output=True, text=True, timeout=5).stdout
        m = re.search(r"free percentage:\s*(\d+)%", o)
        if m:
            return int(m.group(1))
    except Exception:
        pass
    return -1


TOOLS = ("magick", "ffmpeg", "python3", "uv", "docker", "git", "cargo", "go", "make", "git-lfs", "java")
DOCKER_LIVE_CACHE = os.path.join(SHORT_TMP_BASE, "cr-probe-docker-live-%d.json" % os.getuid())
DOCKER_LIVE_TTL_S = 45
CAP_TTL_S = 600
MAX_PROBE_TIMEOUTS = 3


def keep_probe_success(previous, code, now, docker):
    """Keep the successful timestamp. Only a real answer breaks a timeout streak."""
    if code in (126, 127):
        return None
    if (docker or code == 124) and not 0 <= now - previous.get("t", 0) < CAP_TTL_S:
        return None
    if code == 124:
        count = previous.get("timeouts", 0) + 1
        return dict(previous, timeouts=count) if count < MAX_PROBE_TIMEOUTS else None
    if not previous.get("miss") and (docker or code < 0 or code >= 128):
        return dict(previous, miss=True, timeouts=0)
    return None


def cached_docker_live(now):
    cached = read_cap_cache(DOCKER_LIVE_CACHE)
    if not isinstance(cached, dict) or type(cached.get("live")) is not bool:
        return None, True, {}
    stamp = cached.get("t")
    if not isinstance(stamp, (int, float)) or not 0 <= now - stamp < CAP_TTL_S:
        return None, True, {}
    checked = cached.get("checked", stamp)
    stale = not isinstance(checked, (int, float)) or not 0 <= now - checked < DOCKER_LIVE_TTL_S
    return cached["live"], stale, cached


def docker_live():
    """Refresh in the background. A failed check never advances the last success."""
    live, stale, previous = cached_docker_live(time.time())
    if not stale:
        return live
    try:
        r = subprocess.run(["docker", "info", "--format", "{{.ServerVersion}}"], env=dict(os.environ, PATH=SYS_PATH),
                           capture_output=True, text=True, timeout=5)
        code = r.returncode or (0 if r.stdout.strip() else 1)
    except subprocess.TimeoutExpired:
        code = 124
    except (OSError, subprocess.SubprocessError):
        code = 127
    now = time.time()
    cached = {"t": now, "live": code == 0}
    if live and code:
        kept = keep_probe_success(previous, code, now, docker=True)
        if kept:
            cached = dict(kept, checked=now)
    try:
        tmp = DOCKER_LIVE_CACHE + ".%d" % os.getpid()
        with open(tmp, "w") as stream:
            json.dump(cached, stream)
        os.replace(tmp, DOCKER_LIVE_CACHE)
    except OSError:
        pass
    return cached["live"]


DOCKER_START_STAMP = os.path.join(SHORT_TMP_BASE, "cr-docker-start-%d.stamp" % os.getuid())
DOCKER_START_MIN_INTERVAL_S = 300


def revive_docker():
    """heavy passes CR_DOCKER_START (machines.<x>.docker_start, e.g. 'colima start') with the probe. When
    the CLI is present but the daemon is down, start it detached, at most once per DOCKER_START_MIN_INTERVAL_S;
    the host keeps reporting no docker until docker info answers."""
    cmd = os.environ.get("CR_DOCKER_START")
    if not cmd:
        return
    try:
        if time.time() - os.path.getmtime(DOCKER_START_STAMP) < DOCKER_START_MIN_INTERVAL_S:
            return
    except OSError:
        pass
    try:
        touch(DOCKER_START_STAMP)
        os.makedirs(os.path.join(BASE, "jobs"), exist_ok=True)
        with open(os.path.join(BASE, "jobs", "docker-start.log"), "ab") as log_stream:
            log_stream.write(("\n[%s] %s\n" % (time.strftime("%Y-%m-%dT%H:%M:%S"), cmd)).encode())
            subprocess.Popen(shlex.split(cmd), env=dict(os.environ, PATH=SYS_PATH), stdin=subprocess.DEVNULL,
                             stdout=log_stream, stderr=subprocess.STDOUT, start_new_session=True)
    except (OSError, ValueError):
        pass


CAP_CACHE = os.path.join(SHORT_TMP_BASE, "cr-probe-caps-%d.json" % os.getuid())


def cap_probe_key(name, cmd):
    return hashlib.sha1(("%s\0%s" % (name, cmd)).encode()).hexdigest()


def cap_write_path(scope):
    if scope == "live":
        return CAP_CACHE
    return CAP_CACHE + "." + scope if re.fullmatch(r"[0-9a-f]{24}", scope) else None


def read_cap_cache(path):
    try:
        with open(path) as stream:
            return json.load(stream)
    except (OSError, ValueError):
        return {}


def capability_ttl(name):
    # Gate verdicts and headed browser availability get a short refresh interval.
    return 30 if name.startswith("gate_") or name in ("headed-session", "gui_session") else CAP_TTL_S


def capability_due(name, hit, now):
    # Leave room for the 120 s Docker check and a retry before the success expires.
    if name == "tool_docker" and hit["v"]["ok"]:
        return not 0 <= now - hit.get("t", 0) < CAP_TTL_S / 2
    return now - hit.get("t", 0) >= capability_ttl(name)


def probe_capabilities():
    """Heavy sends a cache scope and a map of capability names to shell commands in CR_CAP_PROBES.
    Verdicts come from a cache (CAP_TTL_S). Stale or missing ones are refreshed
    by a detached `cap-refresh` run so the probe itself never waits. -> {name: {"ok", "s", "error", "age_s"}}"""
    raw = os.environ.get("CR_CAP_PROBES")
    if not raw:
        return {}
    try:
        request = json.loads(raw)
    except ValueError:
        return {}
    path = cap_write_path(request.get("scope", ""))
    probes = request.get("probes", {})
    cache = read_cap_cache(path or CAP_CACHE)
    shared = read_cap_cache(CAP_CACHE) if path and path != CAP_CACHE else {}
    out, now, stale = {}, time.time(), {}
    for name, cmd in sorted(probes.items()):
        key = cap_probe_key(name, cmd)
        hit = cache.get(key) or shared.get(key)
        if hit:
            age = now - hit.get("t", 0)
            out[name] = dict(hit["v"], age_s=int(age))
            if hit["v"]["ok"] and (name == "tool_docker" or hit.get("timeouts")) and not 0 <= age < CAP_TTL_S:
                out[name].update(ok=False, error="probe pending")
        if not hit or capability_due(name, hit, now):
            stale[name] = cmd
    if stale and path:
        lock_path = path + ".lock"
        try:
            lock = open(lock_path, "a")
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            env = dict(os.environ, CR_CAP_PROBES=json.dumps(dict(request, probes=stale)))
            subprocess.Popen([sys.executable, os.path.abspath(__file__), "cap-refresh"], env=env,
                             stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
            fcntl.flock(lock, fcntl.LOCK_UN)
            lock.close()
        except (OSError, BlockingIOError):
            pass
    return out


def cmd_cap_refresh():
    request = json.loads(os.environ.get("CR_CAP_PROBES") or "{}")
    path = cap_write_path(request.get("scope", ""))
    if path is None:
        return
    with open(path + ".refresh", "a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        refresh_capabilities(path, request["probes"])


def refresh_capabilities(path, probes):
    cache = read_cap_cache(path)
    shared = read_cap_cache(CAP_CACHE) if path != CAP_CACHE else {}
    now = time.time()
    for name, cmd in sorted(probes.items()):
        hit = cache.get(key := cap_probe_key(name, cmd))
        if hit and not capability_due(name, hit, now):
            continue
        t0 = time.time()
        try:
            r = subprocess.run(["/bin/sh", "-c", cmd], capture_output=True, text=True, timeout=120,
                               env=dict(os.environ, BASE=BASE, PATH=SYS_PATH + ":" + os.environ.get("PATH", "")))
            code = r.returncode
            error = None if not code else (" ".join((r.stderr or r.stdout).split())[-160:] or "exit %d" % code)
        except subprocess.TimeoutExpired as exc:
            code, error = 124, f"probe timed out after {exc.timeout:g}s"
        except (OSError, subprocess.SubprocessError) as exc:
            code, error = 127, str(exc)[:160]
        finished = time.time()
        previous = hit or shared.get(key)
        if code and name.startswith("tool_") and previous and previous["v"]["ok"]:
            kept = keep_probe_success(previous, code, finished, docker=name == "tool_docker")
            if kept:
                cache[key] = kept
                continue
        verdict = {"ok": code == 0, "s": round(finished - t0, 1), "error": error}
        cache[key] = {"t": finished, "v": verdict, "name": name}
    try:
        tmp = path + ".%d" % os.getpid()
        with open(tmp, "w") as stream:
            json.dump({k: v for k, v in cache.items() if now - v.get("t", 0) < 4 * CAP_TTL_S}, stream)
        os.replace(tmp, path)
    except OSError:
        pass


MEM_TOP_CACHE = os.path.join(SHORT_TMP_BASE, "cr-probe-mem-top-%d.json" % os.getuid())
PROBE_DETAILS_TTL_S = 45


def cached_mem_top(now):
    try:
        with open(MEM_TOP_CACHE) as stream:
            reading = json.load(stream)
        if now - reading["t"] < PROBE_DETAILS_TTL_S:
            return reading["rows"]
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return None


def start_probe_details(docker, memory):
    # Use the same lock for starts and refreshes, and throttle starts while the child gets the lock.
    lock_path = MEM_TOP_CACHE + ".refresh"
    try:
        with open(lock_path, "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            previous = os.fstat(lock.fileno())
            if previous.st_size and 0 <= time.time() - previous.st_mtime < 2:
                return
            if not previous.st_size:
                lock.write("\n")
                lock.flush()
            os.utime(lock_path, None)
            subprocess.Popen([sys.executable, os.path.abspath(__file__), "probe-details",
                              str(int(docker)), str(int(memory))],
                             stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                             stderr=subprocess.DEVNULL, start_new_session=True)
    except OSError:
        pass


def cmd_probe_details():
    try:
        with open(MEM_TOP_CACHE + ".refresh", "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if sys.argv[2] == "1" and not docker_live():
                revive_docker()
            if sys.argv[3] == "1" and cached_mem_top(time.time()) is None:
                tmp = MEM_TOP_CACHE + ".%d" % os.getpid()
                with open(tmp, "w") as stream:
                    json.dump({"t": time.time(), "rows": mem_top()}, stream)
                os.replace(tmp, MEM_TOP_CACHE)
    except OSError:
        pass


def probe_details(memory_used):
    """Report cached diagnostics so optional subprocesses cannot eat the SSH probe deadline."""
    tools = [t for t in TOOLS if any(os.access(os.path.join(d, t), os.X_OK) for d in SYS_PATH.split(":"))]
    if os.access("/opt/homebrew/opt/node@22/bin/node", os.X_OK):
        tools.append("node@22")
    now = time.time()
    refresh_docker = False
    if "docker" in tools:
        live, stale, _ = cached_docker_live(now)
        if not live:
            tools.remove("docker")
        refresh_docker = stale or (live is False and bool(os.environ.get("CR_DOCKER_START")))
    high_memory = isinstance(memory_used, (int, float)) and memory_used >= MEM_TOP_FROM_PCT
    top = cached_mem_top(now) if high_memory else None
    if refresh_docker or (high_memory and top is None):
        start_probe_details(refresh_docker, high_memory and top is None)
    return tools, top


def cpu_busy():
    try:
        o = subprocess.run(["/bin/ps", "-A", "-o", "%cpu="], capture_output=True, text=True, timeout=5).stdout
        return round(sum(float(x) for x in o.split()) / 100.0, 2)
    except Exception:
        return -1


def cpu_tick_sample():
    """The host's cumulative CPU counters and a timestamp shared by runner processes."""
    try:
        ticks = (LinuxCounters() if LINUX else HostCounters()).cpu_ticks()
    except OSError:
        return None
    return [time.time(), ticks] if ticks else None


def cpu_now():
    """CPUs busy over the last second (iostat us+sy), or None. ps %cpu is a lifetime-decayed average per process, so
    it misses short-lived test workers: measured 2.0 (ps sum) against 4.9-5.8 (iostat) on a mini at load1 11."""
    if LINUX:
        first = linux_proc_cpu_ticks()
        time.sleep(1)
        return busy_cores(first, linux_proc_cpu_ticks(), os.cpu_count() or 1)
    try:
        o = subprocess.run(["/usr/sbin/iostat", "-c", "2", "-w", "1"], capture_output=True, text=True, timeout=6).stdout
        lines = [l for l in o.splitlines() if l.strip()]
        header = next(l for l in lines if l.split()[-6:-3] == ["us", "sy", "id"])
        idle = float(lines[-1].split()[header.split().index("id")])
        return round((os.cpu_count() or 1) * (100.0 - idle) / 100.0, 2)
    except Exception:
        return None


def ps_table(table):
    """pid -> (ppid, pgid, cpus, rss GiB) from `ps -o pid=,ppid=,pgid=,%cpu=[,rss=]` (rss in KiB; absent = 0)."""
    processes = {}
    for line in table.splitlines():
        fields = line.split()
        if len(fields) in (4, 5):
            pid, parent, group = map(int, fields[:3])
            processes[pid] = (parent, group, float(fields[3]) / 100, int(fields[4]) / 1048576.0 if len(fields) == 5 else 0.0)
    return processes


def job_tree(processes, root, by_group=True):
    members = {root}
    while True:
        expanded = members | {pid for pid, (parent, group, _, _) in processes.items()
                              if parent in members or (by_group and group == root)}
        if expanded == members:
            return members
        members = expanded


def measured_reservations(run, table):
    rows = [line.rsplit(None, 1) for line in table.splitlines() if line.strip()]
    states = {int(fields.split(None, 1)[0]): state[0] for fields, state in rows}
    processes = ps_table("\n".join(fields for fields, _ in rows))
    for job in run:
        root = int(job["pid"])
        if root not in processes:
            job["reservation_cpus"] = float(job.get("reservation_cpus") or job.get("cpus", 2))
            continue
        members = job_tree(processes, root, job.get("phase") == "run")
        active = {states.get(pid) for pid in members} - {"Z"}
        job["stopped"] = active == {"T"}
        job["cpu_measured"] = round(sum(processes[pid][2] for pid in members if pid in processes), 3)
        job["rss_measured_gb"] = round(sum(processes[pid][3] for pid in members if pid in processes), 3)
        floor = float(job.get("reservation_floor_cpus", 0.5))
        estimate = job.get("reservation_cpus")
        if estimate is None:
            estimate = job.get("cpus", 2) if job.get("phase") == "prepare" else floor
        job["reservation_cpus"] = max(floor, float(estimate), job["cpu_measured"])
    return sum(job["reservation_cpus"] for job in run), sum(value[2] for value in processes.values())


PROBE_DISK_BUDGET_S = 3.0          # each disk step of the probe is bounded; a slow or wedged volume
RECEIPTS_CACHE = os.path.join(SHORT_TMP_BASE, "cr-probe-receipts-%d.json" % os.getuid())   # last good receipts list


def bounded(seconds, fn, *args):
    """Run fn in the main thread with a SIGALRM bound. -> (value, None) or (None, reason). EINTR counts as slow."""
    def alarm(signum, frame):
        raise TimeoutError("%.1fs" % seconds)
    previous = signal.signal(signal.SIGALRM, alarm)
    started = time.monotonic()
    try:
        signal.setitimer(signal.ITIMER_REAL, seconds)
        try:
            return fn(*args), None
        except TimeoutError:
            return None, "timeout after %.1fs" % (time.monotonic() - started)
        except InterruptedError:
            return None, "EINTR after %.1fs" % (time.monotonic() - started)
        except OSError as error:
            return None, "%s after %.1fs" % (error.strerror or error, time.monotonic() - started)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


NOT_WRITABLE_ERRNOS = (errno.EACCES, errno.EPERM, errno.EROFS, errno.ENOENT, errno.ENOTDIR, errno.ENOSPC, errno.EDQUOT)


def writable_jobs(folder):
    """True when a file can be made in the job folder, False only for an error that says it cannot be (no permission,
    read-only, missing, full). TimeoutError (bounded's SIGALRM) and InterruptedError are OSError subclasses, so a
    write that was only SLOW (a busy USB volume) returned False here, heavy read "job directory is not writable" and drained a healthy host. Now a slow or
    interrupted test and any other error go up to bounded(), which reports them as disk_slow ("unavailable, retry")."""
    try:
        with tempfile.TemporaryFile(dir=folder) as check:
            check.write(b"probe")
            check.flush()
        return True
    except (TimeoutError, InterruptedError):
        raise
    except OSError as error:
        if error.errno in NOT_WRITABLE_ERRNOS:
            return False
        raise


def probe_receipts(results):
    completed = {}
    names = sorted(name for name in os.listdir(results) if re.fullmatch(r"\d{14}-[0-9a-f]{4}", name))[-256:]
    for name in names:
        path = os.path.join(results, name)
        try:
            with open(path) as stream:
                rc = int(stream.read())
            if 0 <= rc < 128:
                completed[name] = os.path.getmtime(path)
        except (OSError, ValueError):
            pass
    return completed


STANDARD_BASE_DIRS = {"bin", "wt", "mirrors", "nmcache", "node", "running", "results", "pw-browsers", "tmp", "jobs", "owners",
                      "cache-leases", "job-caches", "trees", "ovl", "job-pids", "ports", "trash", "svc", "pgshim", "env",
                      "removed.log", ".migrated-to-civol", ".DS_Store"}
BASE_USAGE_CACHE = os.path.join(SHORT_TMP_BASE, "cr-probe-base-usage-%d.json" % os.getuid())
BASE_USAGE_TTL_S = 600


BASE_USAGE_REFRESH_MIN_S = 120


def base_usage():
    """Cache disk use by top-level folder, including unrecognized folders. Return the last sample
    while a detached refresh runs so a slow disk scan cannot block host probes."""
    usage, fresh = {"trees": {}, "foreign": {}, "partial": True}, False
    try:
        with open(BASE_USAGE_CACHE) as stream:
            cached = json.load(stream)
        if cached.get("base") == BASE:
            usage = cached["usage"]
            fresh = time.time() - cached.get("t", 0) < BASE_USAGE_TTL_S
    except (OSError, ValueError, KeyError, TypeError):
        pass
    if not fresh:
        start_base_usage_refresh()
    return usage


def start_base_usage_refresh():
    """Start one detached refresh. No start while a refresh runs or when the last one started < 120 s ago."""
    lock_path = BASE_USAGE_CACHE + ".refresh"
    try:
        if time.time() - os.path.getmtime(lock_path) < BASE_USAGE_REFRESH_MIN_S:
            return False
    except OSError:
        pass
    try:
        with open(lock_path, "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)        # a running refresh holds this lock
            os.utime(lock_path, None)
            fcntl.flock(lock, fcntl.LOCK_UN)
        subprocess.Popen([sys.executable, os.path.abspath(__file__), "base-usage-refresh"], stdin=subprocess.DEVNULL,
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
        return True
    except (OSError, BlockingIOError, ValueError):
        return False


def cmd_base_usage_refresh():
    lock = open(BASE_USAGE_CACHE + ".refresh", "a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return
    os.utime(BASE_USAGE_CACHE + ".refresh", None)
    try:
        os.nice(19)                      # du of the job trees must not take CPU from the jobs
    except OSError:
        pass
    measure_base_usage()
    if not LINUX and STORAGE_PRESSURE_POLICY.get("storage_budget"):
        refresh_mac_copy_size()


def measure_base_usage():
    usage = {"trees": {}, "foreign": {}, "partial": False}
    try:
        names = sorted(os.listdir(BASE))
    except OSError:
        return usage
    for name in names:
        if STORAGE_PRESSURE_POLICY.get("storage_budget") and name in {"wt", "trees", "nmcache", "mirrors"}:
            reading = verified_mac_storage() or {}
            allocation = reading.get("allocated_bytes") or {}
            kinds = {"wt": ("held-copy", "copy"), "trees": ("tree", "tree-stage"),
                     "nmcache": ("nmcache",), "mirrors": ("mirror",)}[name]
            size = sum(allocation.get(kind, 0) for kind in kinds) if allocation else None
            if size is not None:
                usage["trees"][name] = round(size / 1e9, 1)
            continue
        path = os.path.join(BASE, name)
        if os.path.islink(path) or not os.path.isdir(path):
            continue
        if name in ("tmp", "running", "results", "owners", "cache-leases", "svc", "pgshim", "env", "bin", "pw-browsers"):
            continue
        try:
            out = subprocess.run(background_disk_command(["/usr/bin/du", "-sk", path]),
                                 capture_output=True, text=True, timeout=20).stdout.split()
            gb = round(int(out[0]) / 1e6, 1) if out else 0.0
        except Exception:
            usage["partial"] = True
            continue
        (usage["trees"] if name in STANDARD_BASE_DIRS else usage["foreign"])[name] = gb
    try:
        tmp = BASE_USAGE_CACHE + ".%d" % os.getpid()
        with open(tmp, "w") as stream:
            json.dump({"base": BASE, "t": time.time(), "usage": usage}, stream)
        os.replace(tmp, BASE_USAGE_CACHE)
    except OSError:
        pass
    return usage


def cmd_probe():
    # A hung USB volume under BASE (readdir blocked for minutes) made this probe die
    # with InterruptedError at the receipts listing, so heavy marked the whole host UNREACHABLE. Every disk step is
    # now bounded (PROBE_DISK_BUDGET_S); a slow step is reported as "disk_slow" {step: reason} and the receipts come
    # from the last good list in RECEIPTS_CACHE. heavy treats disk_slow as "not admitting", not as "down".
    disk_slow = {}
    _, slow = bounded(PROBE_DISK_BUDGET_S, ensure_dirs)
    if slow:
        disk_slow["ensure_dirs"] = slow
    writable, writable_slow = bounded(PROBE_DISK_BUDGET_S, writable_jobs, os.path.join(BASE, "jobs"))
    if writable_slow:
        disk_slow["writable_jobs"] = writable_slow
    st, slow = bounded(PROBE_DISK_BUDGET_S, os.statvfs, BASE)
    if slow:
        disk_slow["statvfs"] = slow
    run = running_jobs()
    for row in run:
        row["granted_cpus"] = granted_cpus(row)
    requested = sum(row["granted_cpus"] for row in run)
    reserved, cpu = requested, -1
    try:
        table = subprocess.run(["/bin/ps", "-A", "-o", "pid=,ppid=,pgid=,%cpu=,rss=,state="],
                               capture_output=True, text=True, timeout=5, check=True).stdout
        reserved, cpu = measured_reservations(run, table)
    except (OSError, ValueError, subprocess.SubprocessError):
        cpu = cpu_busy()
    results = os.path.join(BASE, "results")
    completed, slow = bounded(PROBE_DISK_BUDGET_S, probe_receipts, results)
    if slow:
        disk_slow["results"] = slow
        try:
            with open(RECEIPTS_CACHE) as stream:
                cached = json.load(stream)
            completed = cached["completed"] if cached.get("base") == BASE else {}
        except (OSError, ValueError, KeyError, TypeError):
            completed = {}
    else:
        try:
            tmp = RECEIPTS_CACHE + ".%d" % os.getpid()
            with open(tmp, "w") as stream:
                json.dump({"base": BASE, "t": time.time(), "completed": completed}, stream)
            os.replace(tmp, RECEIPTS_CACHE)
        except OSError:
            pass
    nodes, slow = bounded(PROBE_DISK_BUDGET_S, installed_node_versions,
                          os.path.join(BASE, "node"), ("node", "npm"))
    if slow:
        disk_slow["node"] = slow
        nodes = []
    cpu_now_value = cpu_now()
    cpu_at = time.time()
    memory_free = mem_free_pct()
    memory_parts = mem_parts()
    memory_used = mem_used_pct() if LINUX or "ram_pct" not in memory_parts else memory_parts["ram_pct"]
    memory_at = time.time()
    tools, memory_top = probe_details(memory_used)
    print(json.dumps({
        "runner": RUNNER_VERSION,
        "copy_hygiene_policy": read_copy_hygiene_policy(BASE),
        "storage_pressure_policy": STORAGE_PRESSURE_POLICY,
        "pressure_watch": pressure_watch_active(),
        "load": list(os.getloadavg()),
        "ncpu": host_cores(),
        "platform": sys.platform,
        "mem_free_pct": memory_free,
        "mem_used_pct": memory_used,
        "memory_at": memory_at,
        "mem_parts": memory_parts,
        "mem_top": memory_top,                        # cached diagnostic when memory is high
        "disk_free_gb": st.f_bavail * st.f_frsize / 1e9 if st else None,
        "disk_slow": disk_slow or None,
        "jobs_writable": writable is True,
        "base_usage": bounded(25, base_usage)[0],
        **({"storage_budget": verified_mac_storage()} if STORAGE_PRESSURE_POLICY.get("storage_budget") else {}),
        "running": run,
        "completed": completed,
        "reserved_cpus": round(reserved, 3),
        "requested_cpus": requested,
        "cpu_busy": round(cpu, 3),
        "cpu_now": cpu_now_value,
        "cpu_at": cpu_at,
        "cpu_tick_sample": cpu_tick_sample(),
        "cpu_psi10": psi_some_avg10("/proc/pressure/cpu") if LINUX else None,
        "system_io": psi_values("/proc/pressure/io") if LINUX else None,
        "mem_available_gb": mem_available_gb(),
        "job_root": job_root_state(),                  # job-root space and inodes (tmpfs on a Linux host)
        "tools": tools,
        "capabilities": bounded(3, probe_capabilities)[0] or {},
        "node_versions": nodes,
    }))


# ---------------- sample (the queue's host feed) ----------------
# `sample --every N` prints one JSON line each N seconds for the queue (ciq/sampler.py), which holds one ssh session
# to each mini. The loop runs all the time, so each step is cheap: one `ps` run (about 12 ms of CPU), mach and sysctl
# calls in this process, one statvfs. It starts no other process and writes no file.
# It ends: on EOF of stdin (the queue's ssh has a pipe on stdin; a dead queue closes it), when no byte came on stdin
# for --stdin-timeout seconds (the queue writes a newline each 5 s; this covers an ssh link that died without a FIN),
# when a write to stdout fails or blocks for SAMPLE_WRITE_BUDGET_S, when its parent process changes (sshd is gone),
# and when heavy replaced this script file (push_runner renames a new file over it): the queue then starts the new
# version 5 s later.
SAMPLE_DISK_BUDGET_S = 1.0
SAMPLE_WRITE_BUDGET_S = 10.0
SAMPLE_STDIN_TIMEOUT_S = 30.0
PRESSURE_NAMES = {1: "normal", 2: "warn", 4: "critical"}


class VMStatistics64(ctypes.Structure):
    """struct vm_statistics64 (mach/vm_statistics.h); vm_stat prints the same counters."""
    _fields_ = [("free_count", ctypes.c_uint32), ("active_count", ctypes.c_uint32),
                ("inactive_count", ctypes.c_uint32), ("wire_count", ctypes.c_uint32),
                ("zero_fill_count", ctypes.c_uint64), ("reactivations", ctypes.c_uint64),
                ("pageins", ctypes.c_uint64), ("pageouts", ctypes.c_uint64), ("faults", ctypes.c_uint64),
                ("cow_faults", ctypes.c_uint64), ("lookups", ctypes.c_uint64), ("hits", ctypes.c_uint64),
                ("purges", ctypes.c_uint64), ("purgeable_count", ctypes.c_uint32),
                ("speculative_count", ctypes.c_uint32), ("decompressions", ctypes.c_uint64),
                ("compressions", ctypes.c_uint64), ("swapins", ctypes.c_uint64), ("swapouts", ctypes.c_uint64),
                ("compressor_page_count", ctypes.c_uint32), ("throttled_count", ctypes.c_uint32),
                ("external_page_count", ctypes.c_uint32), ("internal_page_count", ctypes.c_uint32),
                ("total_uncompressed_pages_in_compressor", ctypes.c_uint64)]


class HostCounters:
    """Host counters with no child process. Each reader returns None when the call fails."""
    def __init__(self):
        lib = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
        lib.mach_host_self.restype = ctypes.c_uint
        for name in ("host_statistics", "host_statistics64"):
            getattr(lib, name).argtypes = [ctypes.c_uint, ctypes.c_int, ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint)]
            getattr(lib, name).restype = ctypes.c_int
        lib.sysctlbyname.argtypes = [ctypes.c_char_p, ctypes.c_void_p, ctypes.POINTER(ctypes.c_size_t),
                                     ctypes.c_void_p, ctypes.c_size_t]
        lib.sysctlbyname.restype = ctypes.c_int
        self.lib, self.host = lib, lib.mach_host_self()      # one port right for the life of the loop

    def cpu_ticks(self):
        """Cumulative [user, system, idle, nice] ticks of all CPUs (HOST_CPU_LOAD_INFO = 3), as heavy reads them."""
        buf, count = (ctypes.c_uint * 4)(), ctypes.c_uint(4)
        if self.lib.host_statistics(self.host, 3, buf, ctypes.byref(count)) != 0 or count.value < 4:
            return None
        return [int(x) for x in buf]

    def vm_statistics(self):
        """Physical memory and swap counters (HOST_VM_INFO64 = 4)."""
        stats = VMStatistics64()
        count = ctypes.c_uint(ctypes.sizeof(stats) // 4)
        if self.lib.host_statistics64(self.host, 4, ctypes.byref(stats), ctypes.byref(count)) != 0:
            return None
        return stats

    def swapouts(self):
        stats = self.vm_statistics()
        return int(stats.swapouts) if stats is not None else None

    def sysctl(self, name):
        value, size = ctypes.c_uint64(0), ctypes.c_size_t(8)
        if self.lib.sysctlbyname(name.encode(), ctypes.byref(value), ctypes.byref(size), None, 0) != 0:
            return None
        return int(value.value) if size.value == 8 else int(value.value & 0xffffffff)


def busy_cores(previous, current, cores):
    """CPUs busy between two tick samples (user + system + nice, as heavy's _cpu_from_ticks), or None."""
    if not previous or not current:
        return None
    delta = [(c - p) % 2 ** 32 for p, c in zip(previous, current)]
    total = sum(delta)
    return None if total <= 0 else round(cores * (delta[0] + delta[1] + delta[3]) / total, 2)


class ProcPaths:
    """The working folder and the argument text of a process, with no child process: libproc and sysctl. Each
    reader returns None for a process of another user or one that is gone. Measured on a mini (485 processes):
    0.7 ms for the folders of all processes, 2.6 ms for the arguments of all 314 processes of the user."""
    ARGS_MAX = 65536

    def __init__(self):
        self.proc = ctypes.CDLL("/usr/lib/libproc.dylib")
        self.proc.proc_pidinfo.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
        self.proc.proc_pidinfo.restype = ctypes.c_int
        self.libc = ctypes.CDLL("/usr/lib/libSystem.B.dylib")
        self.libc.sysctl.argtypes = [ctypes.POINTER(ctypes.c_int), ctypes.c_uint, ctypes.c_void_p,
                                     ctypes.POINTER(ctypes.c_size_t), ctypes.c_void_p, ctypes.c_size_t]
        self.libc.sysctl.restype = ctypes.c_int
        self.vnode = ctypes.create_string_buffer(2352)     # struct proc_vnodepathinfo: cdir, then rdir
        self.args_buffer = ctypes.create_string_buffer(self.ARGS_MAX)

    def cwd(self, pid):
        # PROC_PIDVNODEPATHINFO = 9; the path of pvi_cdir is at 152 (after struct vnode_info), MAXPATHLEN 1024
        if self.proc.proc_pidinfo(pid, 9, 0, self.vnode, 2352) <= 0:
            return None
        path = ctypes.string_at(ctypes.addressof(self.vnode) + 152, 1024).split(b"\0", 1)[0]
        return path.decode("utf-8", "replace") or None

    def args(self, pid):
        """The executable path and the arguments, each followed by NUL (KERN_PROCARGS2), or None."""
        mib = (ctypes.c_int * 3)(1, 49, pid)               # CTL_KERN, KERN_PROCARGS2
        size = ctypes.c_size_t(self.ARGS_MAX)
        if self.libc.sysctl(mib, 3, self.args_buffer, ctypes.byref(size), None, 0) != 0 or size.value <= 4:
            return None
        return ctypes.string_at(ctypes.addressof(self.args_buffer) + 4, size.value - 4).decode("utf-8", "replace")


def own_processes(processes, me=None):
    """The sample loop itself. -> (this process and its children (ps), its parents up to launchd (the ssh session)).
    A parent that is in a job's tree (a test that runs the loop) stays the job's."""
    me = os.getpid() if me is None else me
    core, parents, pid = {me}, set(), processes.get(me, (0,))[0]
    while pid > 1 and pid not in parents and pid != me:
        parents.add(pid)
        pid = processes.get(pid, (0,))[0]
    while True:
        more = {pid for pid, row in processes.items() if row[0] in core and pid not in core}
        if not more:
            return core, parents
        core |= more


def job_paths(job, base):
    """The folders that only this job uses: its copy (wt/<name>), its outputs (jobs/<id>), its scratch root."""
    paths = []
    for root in sorted({base, os.path.realpath(base), job.get("storage_base_dir", base)}):
        if job.get("wt_name"):
            paths.append(os.path.join(root, "wt", str(job["wt_name"])))
        if job.get("job"):
            paths.append(os.path.join(root, "jobs", str(job["job"])))
    if job.get("job"):
        job_id = str(job["job"])
        paths.append(LEGACY_JOB_ROOT_PREFIX + job_id)
        if LINUX:
            paths.extend(root for root in job_roots(job_id)
                         if os.path.basename(root).startswith((LINUX_JOB_ROOT_PREFIX, SHORT_JOB_ROOT_PREFIX)))
    return [path for path in paths if path]


def path_hit(text, paths, folder=False):
    """True when a folder or an argument text names one of the paths (the path itself or a file under it)."""
    if not text:
        return False
    for path in paths:
        at = text.find(path)
        while at >= 0:
            end = at + len(path)
            if end == len(text) or text[end] in "/\0 \t\n'\";:)":
                if not folder or at == 0 or not path.startswith("/"):
                    return True
            at = text.find(path, at + 1)
    return False


def job_members(processes, jobs, base, paths=None, own=()):
    """Each job's processes, and heavy's processes that belong to no job record. -> ({job id: pids}, pids).

    A job is its process tree (the parent pid chain from the record's pid; in phase `run` also its process group,
    and the runner that started the command), plus each process whose working folder or argument text is inside
    the job's copy or scratch folder (job_paths), with the tree of that process. Re-parented or detached children
    (a browser, a server, `workerd`, `esbuild` that left its parent's group, a copy-in by `rsync --server`) are
    found by the folder. A process counts for one job only: the first job by start time takes it. `own` (the
    sample loop) is never counted. heavy's processes of no job: the folder or arguments are under `base` (a copy-in
    before the job record exists, a probe, a cleanup)."""
    children = {}
    for pid, row in processes.items():
        children.setdefault(row[0], []).append(pid)
    groups = {}
    for pid, row in processes.items():
        groups.setdefault(row[1], []).append(pid)
    claimed = set(own)

    def grow(seeds, group=None):
        found, stack = set(), [pid for pid in seeds if pid in processes and pid not in claimed]
        if group is not None:
            stack += [pid for pid in groups.get(group, ()) if pid not in claimed]
        while stack:
            pid = stack.pop()
            if pid in found or pid in claimed:
                continue
            found.add(pid)
            stack.extend(children.get(pid, ()))
        return found

    ordered = sorted((job for job in jobs if job.get("job")), key=lambda job: (float(job.get("start") or 0), str(job["job"])))
    members = {}
    for job in ordered:
        try:
            root = int(job.get("pid") or 0)
        except (TypeError, ValueError):
            root = 0
        seeds = {root} if root > 1 else set()
        run = job.get("phase") == "run"
        if run and root in processes:
            runner = processes[root][0]
            if runner > 1 and runner in processes and paths is not None and "cr_remote" in (paths.args(runner) or ""):
                seeds.add(runner)                          # the runner (cr_remote.py run) of the command
        found = grow(seeds, root if run and root > 1 else None)
        claimed |= found
        members[str(job["job"])] = found
    rest = [pid for pid in processes if pid not in claimed]
    heavy = set()
    if paths is not None and rest:
        targets = [(str(job["job"]), job_paths(job, base)) for job in ordered]
        bases = sorted({os.path.join(base, ""), os.path.join(os.path.realpath(base), "")})
        hits = {}
        for pid in rest:
            folder = paths.cwd(pid)
            if folder is None:
                continue                                   # another user's process, or gone
            owner = next((name for name, where in targets if path_hit(folder, where, folder=True)), None)
            text = None
            if owner is None:
                text = paths.args(pid)
                owner = next((name for name, where in targets if path_hit(text, where)), None)
            if owner is not None:
                hits.setdefault(owner, set()).add(pid)
            elif any(folder.startswith(root) or (text and root in text) for root in bases):
                heavy.add(pid)
        for job in ordered:
            name = str(job["job"])
            if hits.get(name):
                found = grow(hits[name])
                claimed |= found
                members[name] |= found
        heavy = grow(heavy - claimed)
    return members, heavy


SAMPLE_CAPS_EVERY_S = 30


def fseventsd_gb(table=None):
    """The resident memory of macOS's fseventsd in GB, or None elsewhere. High usage can close a host
    through the memory guard; the watcher warns at 3 GB."""
    if LINUX and table is None:
        return None
    try:
        if table is None:
            table = subprocess.run(["/bin/ps", "-axo", "rss=,comm="], capture_output=True,
                                   encoding="utf-8", errors="replace", timeout=5).stdout
    except (OSError, subprocess.SubprocessError):
        return None
    total, seen = 0, False
    for line in table.splitlines():
        parts = line.strip().split(None, 1)
        if len(parts) == 2 and parts[1].rstrip().endswith("fseventsd") and parts[0].isdigit():
            total += int(parts[0]); seen = True
    return round(total / 1048576.0, 2) if seen else None


def sample_caps(now=None, cap_cache=None, docker_cache=None):
    """The host's capability verdicts as heavy's probes last left them, for the queue's capability-loss signal:
    {name: {"ok", "age_s", "error"}}, without node@<release> (one job's need, not the host's). Newest per name within
    4 x CAP_TTL_S. An undated verdict ranks last and has no age. For equal times, use the greatest cache key.
    Read "docker_live" separately from the docker cache (younger than 600 s)."""
    now = time.time() if now is None else now
    cache = read_cap_cache(cap_cache or CAP_CACHE)
    out, newest = {}, {}
    if isinstance(cache, dict):
        for key, entry in cache.items():
            if not isinstance(entry, dict):
                continue
            name, verdict, stamp = entry.get("name"), entry.get("v"), entry.get("t")
            if not isinstance(name, str) or not name or name.startswith("node@") or not isinstance(verdict, dict):
                continue
            ok, error = verdict.get("ok"), verdict.get("error")
            if not isinstance(ok, bool) or error == "probe pending":
                continue
            if error is not None and not isinstance(error, str):
                continue
            t, age = -math.inf, None
            if stamp is not None:
                try:
                    t = float(stamp)
                except (ValueError, TypeError, OverflowError):
                    continue
                age = now - t
                if isinstance(stamp, bool) or not math.isfinite(t) or age >= 4 * CAP_TTL_S:
                    continue
            rank = (t, key)
            if name in newest and rank <= newest[name]:
                continue
            newest[name] = rank
            out[name] = {"ok": ok, "age_s": None if age is None else int(age),
                         "error": None if ok else (error or "probe failed")[:80]}
    try:
        with open(docker_cache or DOCKER_LIVE_CACHE) as stream:
            cached = json.load(stream)
        t = float(cached.get("t") or 0)
        if now - t < 600:
            out["docker_live"] = {"ok": bool(cached.get("live")), "age_s": int(now - t),
                                  "error": None if cached.get("live") else "docker info did not answer"}
    except (OSError, ValueError, TypeError, AttributeError):
        pass
    return out


def host_sample(counters, state):
    """One sample line (section 3.5, `sample`). state keeps the counters of the last call and the last disk value."""
    cores = host_cores()
    now = time.monotonic()
    ticks = swapouts = level = pressure = memsize = None
    physical_memory = {}
    if counters is not None:
        ticks = counters.cpu_ticks()
        vm = counters.vm_statistics() if not LINUX else None
        swapouts = int(vm.swapouts) if vm is not None else (counters.swapouts() if LINUX else None)
        level = counters.sysctl("kern.memorystatus_level")        # memory_pressure's "free percentage"
        pressure = counters.sysctl("kern.memorystatus_vm_pressure_level")
        memsize = counters.sysctl("hw.memsize")
        if memsize and vm is not None:
            scale = 100 * os.sysconf("SC_PAGE_SIZE") / memsize
            physical_memory = {"physical_free_pct": max(0, vm.free_count - vm.speculative_count) * scale,
                               "compressor_pct": vm.compressor_page_count * scale}
    cpu_now = busy_cores(state.get("ticks"), ticks, os.cpu_count() or 1)
    swapout_rate = None
    if swapouts is not None and state.get("swapouts") is not None and now > state["at"]:
        swapout_rate = round(max(0, swapouts - state["swapouts"]) * 60.0 / (now - state["at"]))
    state.update(ticks=ticks, swapouts=swapouts, at=now)
    run = running_jobs(prune=False)
    cpu_ps = other_cpu = heavy_cpu = None
    if "paths" not in state:
        try:
            state["paths"] = LinuxProcPaths() if LINUX else ProcPaths()
        except (OSError, AttributeError):
            state["paths"] = None
    try:
        table = subprocess.run(["/bin/ps", "-A", "-o", "pid=,ppid=,pgid=,%cpu=,rss="],
                               capture_output=True, text=True, timeout=5, check=True).stdout
        processes = ps_table(table)
        core, parents = own_processes(processes)
        members, heavy = job_members(processes, run, BASE, state["paths"], core)
        total = lambda pids, column: float(sum(processes[pid][column] for pid in pids if pid in processes))
        for job in run:
            found = members.get(str(job.get("job")))
            if found is not None and int(job.get("pid") or 0) in processes:
                job["cpu_measured"], job["rss_measured_gb"] = round(total(found, 2), 3), round(total(found, 3), 3)
        in_jobs = set().union(*members.values()) if members else set()
        loop = core | (parents - in_jobs - heavy)
        cpu_ps = round(total(processes, 2), 2)
        heavy_cpu = round(total(heavy, 2), 2)
        # CPU of processes of no job, not heavy's and not this loop: interactive work and the system
        other_cpu = round(max(0.0, cpu_ps - total(in_jobs, 2) - heavy_cpu - total(loop, 2)), 2)
    except (OSError, ValueError, subprocess.SubprocessError):
        pass
    st, slow = bounded(SAMPLE_DISK_BUDGET_S, os.statvfs, BASE)
    if st is not None:
        state["disk"] = st.f_bavail * st.f_frsize / 1e9
    if st is not None:
        maybe_storage_pressure(state, run)
    measured = [value for value in (cpu_ps, cpu_now) if value is not None]
    mem_gb = round(memsize / 2 ** 30, 2) if memsize else None
    if now - state.get("caps_at", -1e9) >= SAMPLE_CAPS_EVERY_S:
        state["caps"], state["caps_at"] = sample_caps(), now
    if now - state.get("fsev_at", -1e9) >= 60:
        state["fsev"], state["fsev_at"] = fseventsd_gb(), now
    return {
        "op": "sample", "host": HOSTLABEL, "t": round(time.time(), 2), "runner": RUNNER_VERSION,
        "cores": cores, "cpu_busy": max(measured) if measured else None, "cpu_ps": cpu_ps, "cpu_now": cpu_now,
        "other_cpu": other_cpu, "heavy_cpu": heavy_cpu,
        "load1": round(os.getloadavg()[0], 2),
        "mem_gb": mem_gb, "mem_free_pct": level, **physical_memory,
        "mem_free_gb": round(mem_gb * level / 100.0, 2) if mem_gb is not None and level is not None else None,
        "pressure": PRESSURE_NAMES.get(pressure, pressure), "swapout_rate": swapout_rate,
        "disk_free_gb": state.get("disk"), "disk_slow": slow,
        **({"storage_budget": verified_mac_storage()} if STORAGE_PRESSURE_POLICY.get("storage_budget") else {}),
        "jobs": [{"id": job.get("job"), "phase": job.get("phase"), "start": job.get("start"), "class": job.get("class"),
                  "disk_need_gib": job.get("disk_need_gb"),
                  "cpu": job.get("cpu_measured"), "mem_gb": job.get("rss_measured_gb")} for job in run],
        "caps": state.get("caps"),                      # capability verdicts (sample_caps)
        "fseventsd_gb": state.get("fsev"),              # fseventsd's RSS (macOS), every 60 s
        "job_root_fsync": job_root_fsync_view(),        # the CI-volume fsync check, when one ran
    }


def mac_storage_reading():
    try:
        with open(os.path.join(BASE, "tmp", "mac-storage-budget.json")) as stream:
            data = json.load(stream)
        return data if isinstance(data, dict) and isinstance(data.get("at"), (float, int)) else {}
    except (OSError, ValueError):
        return {}


def verified_mac_storage():
    return last_complete_mac_storage(mac_storage_reading())


def last_complete_mac_storage(reading):
    return reading if reading.get("complete") is True else reading.get("last_complete") or {}


def mac_storage_budget_due(policy):
    budget = policy.get("storage_budget")
    if not budget:
        return False
    reading = mac_storage_reading()
    if (not reading.get("inventory_complete", reading.get("complete"))
            or reading.get("cap_bytes") != int(budget["warm_gib"] * 2**30)):
        return True
    return time.time() - reading["at"] >= MAC_STORAGE_REUSE_S


def storage_admission_floor(policy, jobs):
    # Job disk needs use GiB. The internal free-space sample uses decimal GB.
    reserved = sum(max(0, float(j.get("disk_need_gb") or policy["default_need_gb"])) for j in jobs) * 2**30 / 1e9
    return policy["floor_gb"] + reserved


def pressure_request(policy, jobs, free, budget_due=False):
    """Schedule router storage maintenance while preserving releases and active jobs."""
    if not policy.get("enabled") or free is None:
        return None
    # A missing lane is unknown, not proof that a release is absent.
    release_held = policy.get("defer_release") and any(j.get("queue_lane") in (None, "release") for j in jobs)
    if release_held and not budget_due:
        return None
    admission_floor = storage_admission_floor(policy, jobs)
    trigger = admission_floor + policy["copy_gb"]
    if free > trigger and not budget_due:
        return None
    if policy.get("storage_budget"):
        return {"storage_budget": policy["storage_budget"], "budget_only": True, "measure_only": bool(release_held),
                "min_free_gb": trigger, "dependency_floor_gb": admission_floor,
                "overlay": policy.get("overlay"),
                "wt_min_idle_s": policy["min_idle_s"], "wt_prerequisites": policy.get("prerequisites", {})}
    return {"busy": [j["wt_name"] for j in jobs if j.get("wt_name")],
            "gone": [], "sources": {}, "owner": "host-pressure",
            "idle_h": 10**9, "wt_min_idle_s": max(1800, policy["min_idle_s"]),
            "wt_prerequisites": policy.get("prerequisites", {}),
            "overlay": policy.get("overlay"),
            "min_free_gb": trigger + policy["copy_gb"],
            "reap_e2e": False, "reap_orphans": False, "reap_job_roots": False,
            "reap_docker_stale": False, "reap_nmcache": False, "purge_trash": False,
            "dry": False}


def maybe_storage_pressure(state, jobs):
    """The host sampler starts a detached pass without blocking queue samples."""
    now = time.monotonic()
    budget = STORAGE_PRESSURE_POLICY.get("storage_budget")
    interval = 120 if budget else 60
    try:
        if BUNDLED and pressure_watch_target() != RUNNER_DIR:
            return
        if now < state.get("pressure_at", -1e9) + interval:
            return
        request = pressure_request(STORAGE_PRESSURE_POLICY, jobs, state.get("disk"),
                                   mac_storage_budget_due(STORAGE_PRESSURE_POLICY))
        if request is None:
            return
        state["pressure_at"] = now
        process = state.get("pressure_child")
        if process is not None and process.poll() is None:
            return
        state["pressure_child"] = subprocess.Popen(
            [sys.executable, os.path.abspath(__file__), "pressure-cleanup"],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            start_new_session=True, close_fds=True)
    except (OSError, ValueError, TypeError):
        return


def pressure_watch_target():
    try:
        with open(os.path.join(BASE, "tmp", "pressure-watch-target")) as stream:
            return stream.read()
    except FileNotFoundError:
        return None


def retire_legacy_pressure_watch():
    """Hand over the host lock without replacing the legacy runner."""
    try:
        with open(os.path.join(BASE, "tmp", "pressure-watch.json")) as stream:
            status = json.load(stream)
        pid = status["pid"]
        if status.get("bundle") or type(pid) is not int or pid < 2 or time.time() - status["at"] > 30:
            return
        observed = subprocess.check_output(
            ["/bin/ps", "-ww", "-p", str(pid), "-o", "uid=", "-o", "command="],
            text=True, timeout=3).strip()
        uid, python, command = observed.split(None, 2)
        script, action = command.removeprefix("-B ").rsplit(" ", 1)
        legacy = os.path.join(os.path.dirname(os.path.dirname(RUNNER_DIR)), "bin", "cr_remote.py")
        interpreter = (re.fullmatch(r"python3(?:\.\d+)?", os.path.basename(python))
                       or (not LINUX and python.endswith("/Python.app/Contents/MacOS/Python")))
        if (uid == str(os.getuid()) and interpreter
                and action == "pressure-watch" and os.path.realpath(script) == os.path.realpath(legacy)):
            os.kill(pid, signal.SIGTERM)
    except (OSError, KeyError, ValueError, TypeError, subprocess.SubprocessError):
        pass


def pressure_watch_active():
    if not STORAGE_PRESSURE_POLICY.get("enabled"):
        return False
    try:
        if BUNDLED:
            with open(os.path.join(BASE, "tmp", "pressure-watch.json")) as stream:
                status = json.load(stream)
            if status.get("bundle") != RUNNER_DIR or time.time() - status["at"] > 30:
                return False
        with open(os.path.join(BASE, "tmp", ".pressure-watch.lock"), "a") as lease:
            try:
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return False
            except BlockingIOError:
                return True
    except (OSError, KeyError, ValueError, TypeError):
        return False


def cmd_pressure_watch():
    """Stay on the host when admission closes or the queue sampler disconnects."""
    if not STORAGE_PRESSURE_POLICY.get("enabled"):
        return
    ensure_dirs()
    every = 10
    count = int(sys.argv[sys.argv.index("--count") + 1]) if "--count" in sys.argv else 0
    script = os.path.abspath(__file__)
    identity = file_identity(script)
    activate = BUNDLED and "--activate" in sys.argv
    if activate and pressure_watch_target() != RUNNER_DIR:
        with tempfile.NamedTemporaryFile(mode="w", dir=os.path.join(BASE, "tmp"),
                                         prefix=".pressure-watch-target-", delete=False) as stream:
            stream.write(RUNNER_DIR)
        os.replace(stream.name, os.path.join(BASE, "tmp", "pressure-watch-target"))
    state, sent = {}, 0
    with open(os.path.join(BASE, "tmp", ".pressure-watch.lock"), "a") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            if not activate:
                return
            retire_legacy_pressure_watch()
            for _ in range(12):
                if pressure_watch_target() != RUNNER_DIR:
                    return
                time.sleep(1)
                try:
                    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    continue
            else:
                return
        while True:
            if BUNDLED and pressure_watch_target() != RUNNER_DIR:
                return
            try:
                disk, slow = bounded(SAMPLE_DISK_BUDGET_S, os.statvfs, BASE)
                if disk is not None:
                    state["disk"] = disk.f_bavail * disk.f_frsize / 1e9
                    maybe_storage_pressure(state, running_jobs(prune=False))
                path = os.path.join(BASE, "tmp", "pressure-watch.json")
                with open(path + ".new", "w") as output:
                    json.dump({"pid": os.getpid(), "runner": RUNNER_VERSION, "at": time.time(),
                               "bundle": RUNNER_DIR if BUNDLED else None,
                               "free_gb": state.get("disk"), "disk_slow": slow}, output)
                os.replace(path + ".new", path)
            except (OSError, ValueError, TypeError):
                pass
            sent += 1
            if count and sent >= count:
                return
            time.sleep(every)
            if not BUNDLED and file_identity(script) != identity:
                os.execv(sys.executable, [sys.executable, script, "pressure-watch"])
                return


def cmd_pressure_cleanup():
    """Recheck pressure and take a host-local lease; retain the last small proof."""
    import io
    ensure_dirs()
    with open(os.path.join(BASE, "tmp", ".pressure-cleanup.lock"), "a+") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        if BUNDLED and pressure_watch_target() != RUNNER_DIR:
            return
        lease.seek(0)
        try:
            previous = float(lease.read() or 0)
        except ValueError:
            previous = 0
        budget = STORAGE_PRESSURE_POLICY.get("storage_budget")
        interval = 120 if budget else 60
        jobs = running_jobs(prune=False)
        if time.time() - previous < interval:
            return
        request = pressure_request(STORAGE_PRESSURE_POLICY, jobs, free_gb(),
                                   mac_storage_budget_due(STORAGE_PRESSURE_POLICY))
        if request is None:
            return
        started_at = time.time()
        lease.seek(0); lease.truncate(); lease.write(str(started_at)); lease.flush()
        oldin, oldout = sys.stdin, sys.stdout
        capture = io.StringIO()
        try:
            sys.stdin, sys.stdout = io.StringIO(json.dumps(request)), capture
            cmd_cleanup_serialized()
        finally:
            sys.stdin, sys.stdout = oldin, oldout
        result = json.loads(capture.getvalue().strip().splitlines()[-1])
        if result.get("skipped"):
            return
        result["at"] = time.time()
        result["pressure_target_gb"] = request["min_free_gb"]
        if budget:
            result["started_at"] = started_at
            result["running_jobs"] = sorted(job["job"] for job in jobs if job.get("job"))
        path = os.path.join(BASE, "tmp", "pressure-last.json")
        with open(path + ".new", "w") as output:
            json.dump(result, output)
        os.replace(path + ".new", path)


def write_all(fd, data):
    while data:
        data = data[os.write(fd, data):]


def sample_note(text):
    try:
        os.write(2, (text + "\n").encode())
    except OSError:
        pass


def file_identity(path):
    try:
        st = os.stat(path)
        return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns
    except OSError:
        return None


def cmd_sample():
    global BASE
    args = sys.argv[2:]
    def value(name, default):
        return args[args.index(name) + 1] if name in args and args.index(name) + 1 < len(args) else default
    every = max(0.2, float(value("--every", 2)))
    count = int(value("--count", 0))                       # 0: no end; a test or a hand run sets it
    stdin_timeout = float(value("--stdin-timeout", SAMPLE_STDIN_TIMEOUT_S))   # 0: stdin is not read (hand runs)
    BASE = value("--base", BASE)                           # a run with the script on stdin has no base of its own
    try:
        counters = LinuxCounters() if LINUX else HostCounters()
    except (OSError, AttributeError):
        counters = None
    script = os.path.abspath(__file__)
    identity = file_identity(script)                       # None when the script came on stdin
    parent = os.getppid()
    state, sent = {"ticks": counters.cpu_ticks() if counters else None,       # the first line has rates over 1 s
                   "swapouts": counters.swapouts() if counters else None, "at": time.monotonic()}, 0
    last_input = born = time.monotonic()
    next_at = time.monotonic() + min(1.0, every)           # the first line has a CPU sample of 1 s
    while True:
        wait = next_at - time.monotonic()
        if wait > 0:
            if stdin_timeout > 0:
                if select.select([0], [], [], wait)[0]:
                    if not os.read(0, 4096):
                        return                             # EOF: the reader is gone
                    last_input = time.monotonic()
            else:
                time.sleep(wait)
            continue
        try:
            line = host_sample(counters, state)
        except Exception as error:                         # a bad step must not end the loop
            line = {"op": "sample", "host": HOSTLABEL, "t": round(time.time(), 2), "error": repr(error)[:300]}
        own = os.times()                                   # the loop's own cost, for the queue's cost cap
        line["self_cpu_s"] = round(own.user + own.system + own.children_user + own.children_system, 3)
        line["self_s"] = round(time.monotonic() - born, 1)
        _, failed = bounded(SAMPLE_WRITE_BUDGET_S, write_all, 1, (json.dumps(line, separators=(",", ":")) + "\n").encode())
        if failed:
            return                                         # closed pipe, or nobody reads it
        sent += 1
        now = time.monotonic()
        if count and sent >= count:
            return
        if os.getppid() != parent:
            sample_note("sample: parent process is gone")
            return
        if identity is not None and file_identity(script) != identity:
            sample_note("sample: %s was replaced; the queue starts the new version" % script)
            sys.exit(3)
        if stdin_timeout > 0 and now - last_input > stdin_timeout:
            # A slow sample can outlast the deadline while the reader keeps sending heartbeats.
            if not select.select([0], [], [], 0)[0]:
                sample_note("sample: no input for %.0f s" % (now - last_input))
                sys.exit(4)
            if not os.read(0, 4096):
                return
            last_input = time.monotonic()
        next_at += every
        if next_at < now:
            next_at = now + every                          # after a stall: no burst of late lines


# ---------------- bun ----------------
BUN_RELEASE_VERSION = re.compile(r"[0-9]+[.][0-9]+[.][0-9]+")
BUN_PACKAGE_MANAGER = re.compile(r"bun@([0-9]+[.][0-9]+[.][0-9]+)(?:\+[A-Za-z0-9-]+(?:[.][A-Za-z0-9-]+)*)?")


def tree_bun_version(root, cwd):
    """Find an exact Bun pin, an unversioned Bun request, or no request in the job tree."""
    root, directory = os.path.abspath(root), os.path.abspath(cwd)
    requested = None
    while os.path.commonpath((root, directory)) == root:
        if any(os.path.isfile(os.path.join(directory, name)) for name in ("bun.lock", "bun.lockb")):
            requested = "latest"
        try:
            with open(os.path.join(directory, "package.json")) as stream:
                manager = json.load(stream).get("packageManager")
        except (OSError, ValueError, AttributeError):
            manager = None
        if manager == "bun":
            requested = "latest"
        elif isinstance(manager, str) and manager.startswith("bun@"):
            pinned = BUN_PACKAGE_MANAGER.fullmatch(manager)
            if not pinned:
                raise ValueError("Bun packageManager must pin an exact version")
            return pinned.group(1)
        if directory == root:
            break
        directory = os.path.dirname(directory)
    return requested


def job_bun_bin(root, cwd, bun_root=None):
    version = tree_bun_version(root, cwd)
    if version is None:
        return None
    bun_root = bun_root or os.path.join(BASE, "bun")

    def available_bin(folder):
        path = os.path.join(folder, "bin")
        binary = os.path.join(path, "bun")
        return path if os.path.isfile(binary) and os.access(binary, os.X_OK) else None

    if version == "latest":
        installed = {}
        for folder in glob.glob(os.path.join(bun_root, "v*")):
            release = os.path.basename(folder)[1:]
            if BUN_RELEASE_VERSION.fullmatch(release):
                path = available_bin(folder)
                if path:
                    installed[release] = path
        if not installed:
            raise RuntimeError(f"job requests Bun, but no Bun runtime is installed in {bun_root}")
        version = max(installed, key=lambda release: tuple(int(part) for part in release.split(".")))
        return installed[version]

    path = available_bin(os.path.join(bun_root, "v" + version))
    if not path:
        raise RuntimeError(f"job requests Bun {version}, but it is not installed in {bun_root}")
    return path


# ---------------- node ----------------
NODE_RELEASE_VERSION = re.compile(r"[0-9]+\.[0-9]+\.[0-9]+")


def read_node_spec(root, cwd, read=None, strict=False):
    def read_file(path):
        try:
            with open(path) as stream:
                return stream.read()
        except FileNotFoundError:
            return None

    read = read or read_file
    root, directory = os.path.abspath(root), os.path.abspath(cwd)
    while os.path.commonpath((root, directory)) == root:
        for name in (".node-version", ".nvmrc"):
            text = read(os.path.join(directory, name))
            if (text or "").strip() or (strict and text is not None):    # strict: an empty file decides too
                return text.strip()
        if directory == root:
            break
        directory = os.path.dirname(directory)
    try:
        spec = (json.loads(read(os.path.join(root, "package.json")) or "{}").get("engines") or {}).get("node")
    except (OSError, ValueError, AttributeError):
        return None
    if isinstance(spec, str) and spec.strip() and (strict or node_engine_ok((0, 0, 0), spec) is not None):
        return spec.strip()
    return None


def node_version_tuple(text):
    m = re.match(r"v?(\d+)(?:\.(\d+))?(?:\.(\d+))?$", str(text).strip())
    return (int(m.group(1)), int(m.group(2) or 0), int(m.group(3) or 0)) if m else None


NODE_RANGE_PART = re.compile(r"(>=|<=|>|<|=|\^|~)?v?(\d+|[xX*])(?:\.(\d+|[xX*]))?(?:\.(\d+|[xX*]))?")


def node_engine_ok(version, spec):
    """Match stable Node releases. Return None for an unsupported range."""
    if version is None:
        return None
    for group in str(spec).split("||"):
        group = re.sub(r"(\S+)\s+-\s+(\S+)", r">=\1 <=\2", group)
        group = re.sub(r"(>=|<=|>|<|=|\^|~)\s+", r"\1", group)
        matches = []
        for part in group.split():
            match = NODE_RANGE_PART.fullmatch(part)
            if not match:
                return None
            operator, *fields = match.groups()
            numbers = []
            for field in fields:
                if field is None or not field.isdecimal():
                    break
                numbers.append(int(field))
            precision = len(numbers)
            if precision == 0:
                matches.append(operator not in ("<", ">"))
                continue
            lower = tuple(numbers + [0] * (3 - precision))
            if operator == "^":
                boundary = next((index for index, number in enumerate(numbers) if number), precision - 1)
            elif operator == "~":
                boundary = min(1, precision - 1)
            else:
                boundary = precision - 1
            upper = lower[:boundary] + (lower[boundary] + 1,) + (0,) * (2 - boundary)
            if operator == ">=":
                matches.append(version >= lower)
            elif operator == "<":
                matches.append(version < lower)
            elif operator == ">":
                matches.append(version > lower if precision == 3 else version >= upper)
            elif operator == "<=":
                matches.append(version <= lower if precision == 3 else version < upper)
            elif precision == 3 and operator not in ("^", "~"):
                matches.append(version == lower)
            else:
                matches.append(lower <= version < upper)
        if all(matches):
            return True
    return False


def installed_node_versions(node_root, tools=("node",)):
    versions = []
    for folder in glob.glob(os.path.join(node_root, "v*")):
        version = os.path.basename(folder)[1:]
        if NODE_RELEASE_VERSION.fullmatch(version) and all(
                os.path.isfile(binary) and os.access(binary, os.X_OK)
                for binary in (os.path.join(folder, "bin", tool) for tool in tools)):
            versions.append(version)
    return sorted(versions, key=node_version_tuple)


@lru_cache(maxsize=1)
def node_releases():
    with urllib.request.urlopen("https://nodejs.org/dist/index.json", timeout=30) as stream:
        return json.load(stream)


def matching_node_version(spec, versions):
    if not versions:
        return None
    if spec == "lts" or spec.startswith("lts/"):
        name = spec.removeprefix("lts/").lower()
        lts = {row["version"].removeprefix("v") for row in node_releases()
               if isinstance(row.get("lts"), str) and (name in ("lts", "*") or row["lts"].lower() == name)}
        fitting = lts.intersection(versions)
    else:
        fitting = [version for version in versions if node_engine_ok(node_version_tuple(version), spec) is True]
    return max(fitting, key=node_version_tuple, default=None)


def job_node_version(header, root, cwd, node_root=None):
    required = header.get("node_requirement")
    if required:
        versions = installed_node_versions(node_root or os.path.join(BASE, "node"), ("node", "npm"))
        version = matching_node_version(required, versions)
        if version is None:
            raise RuntimeError("Node %s missing from the runner cache" % required)
        return version
    spec = read_node_spec(root, cwd)
    return resolve_node(spec, node_root) if spec else None


def resolve_node(spec, node_root=None):
    spec = spec.strip()
    exact = spec.removeprefix("v")
    if NODE_RELEASE_VERSION.fullmatch(exact):
        return exact
    installed = installed_node_versions(node_root or os.path.join(BASE, "node"))
    if version := matching_node_version(spec, installed):
        return version
    releases = [row["version"].removeprefix("v") for row in node_releases()]
    if version := matching_node_version(spec, releases):
        return version
    raise RuntimeError("cannot resolve node version %r" % spec)


def ensure_node(ver, storage=None, cached_only=False):
    if not NODE_RELEASE_VERSION.fullmatch(ver):
        raise ValueError("invalid Node version")
    dest = os.path.join(BASE, "node", "v" + ver)
    if os.path.exists(os.path.join(dest, "bin", "node")):
        return os.path.join(dest, "bin")
    if cached_only:
        raise RuntimeError("Node %s disappeared from the runner cache before execution" % ver)
    with open(os.path.join(BASE, "node", ".lock"), "w") as lockf:
        fcntl.flock(lockf, fcntl.LOCK_EX)
        if not os.path.exists(os.path.join(dest, "bin", "node")):
            name = "node-v%s-%s-%s" % (ver, "linux" if LINUX else "darwin",
                                       {"x86_64": "x64", "aarch64": "arm64"}.get(platform.machine(), platform.machine()))
            url = "https://nodejs.org/dist/v%s/%s.tar.gz" % (ver, name)
            log("installing node %s from nodejs.org" % ver)
            if storage:
                tmp = os.path.join(BASE, "tmp", "node-%s-v%s" % (storage["job"], ver))
                register_tree(storage, "node-install", tmp)
                os.mkdir(tmp)
            else:
                tmp = tempfile.mkdtemp(dir=os.path.join(BASE, "tmp"))
            try:
                with subprocess.Popen(["curl", "-fsSL", "--", url], stdout=subprocess.PIPE) as download:
                    try:
                        with download.stdout:
                            subprocess.run(["tar", "-xz", "-C", tmp], stdin=download.stdout, check=True)
                    except BaseException:
                        download.kill()
                        raise
                    status = download.wait()
                    if status:
                        raise subprocess.CalledProcessError(status, download.args)
                os.rename(os.path.join(tmp, name), dest)
            finally:
                shutil.rmtree(tmp, ignore_errors=True)
    return os.path.join(dest, "bin")


# ---------------- deps ----------------
def copy_glob_match(path, pattern):
    parts, patterns = path.split("/"), pattern.split("/")
    def match(names, pats):
        if not pats:
            return not names
        if pats[0] == "**":
            return match(names, pats[1:]) or bool(names) and not names[0].startswith(".") and match(names[1:], pats)
        if names and names[0].startswith(".") and not pats[0].startswith("."):
            return False
        return bool(names) and fnmatch.fnmatchcase(names[0], pats[0]) and match(names[1:], pats[1:])
    return match(parts, patterns)


def lock_dirs(root, rel_targets, always_globs, install_all, also=None, manifest_files=None):
    dirs = []
    def has_lock(directory):
        if manifest_files is not None:
            return os.path.normpath(os.path.join(os.path.relpath(directory, root), "package-lock.json")) in manifest_files
        return os.path.isfile(os.path.join(directory, "package-lock.json"))
    def add(d):
        d = os.path.normpath(d)
        if d not in dirs:
            dirs.append(d)
    pats = ["**/package-lock.json"] if install_all else always_globs
    for pat in pats:
        matches = ([os.path.join(root, p) for p in manifest_files if copy_glob_match(p, pat)] if manifest_files is not None
                   else glob.glob(os.path.join(root, pat), recursive=True))
        for f in sorted(matches):
            if "/node_modules/" in f:
                continue
            add(os.path.relpath(os.path.dirname(f), root))
    for t in rel_targets:
        d = os.path.normpath(os.path.join(root, t))
        while True:
            if has_lock(d):
                add(os.path.relpath(d, root))
                break
            if os.path.abspath(d) == os.path.abspath(root) or not d.startswith(root):
                break
            d = os.path.dirname(d)
    for d in list(dirs):           # e.g. apps/e2e imports apps/backend's node_modules
        for extra in (also or {}).get(d, []):
            if has_lock(os.path.join(root, extra)):
                add(extra)
    # root first, then packages/*, then the rest (frontend/backend postinstall build packages/*)
    def order(d):
        return (0 if d == "." else 1 if d.startswith("packages/") else 2, d)
    return sorted(dirs, key=order)


def dep_hash(root, rel, node_ver):
    h = hashlib.sha256()
    h.update(("%s|%s|%s\n" % (rel, node_ver, platform.machine())).encode())
    for fn in ("package-lock.json", "package.json"):
        p = os.path.join(root, rel, fn)
        if os.path.exists(p):
            h.update(open(p, "rb").read())
    return h.hexdigest()[:20]


def dependency_tree_problem(directory, node_modules=None, expected_hash=None):
    nm = node_modules or os.path.join(directory, "node_modules")
    try:
        if expected_hash is not None:
            with open(os.path.join(nm, ".heavy-hash")) as stream:
                if stream.read().strip() != expected_hash:
                    return "dependency marker does not match lock inputs"
        with open(os.path.join(directory, "package-lock.json")) as stream:
            locked = json.load(stream)["packages"]
        with open(os.path.join(nm, ".package-lock.json")) as stream:
            installed = json.load(stream)["packages"]
        if not isinstance(locked, dict) or not isinstance(installed, dict):
            return "invalid dependency package map"
        for path, package in locked.items():
            if not path:
                continue
            actual = installed.get(path)
            # npm omits optional packages for other platforms and failed optional installs.
            if actual is None and package.get("optional"):
                continue
            if actual is None:
                return "hidden lock is missing %s" % path
            for key in ("version", "resolved", "integrity", "link"):
                if package.get(key) != actual.get(key):
                    return "hidden lock differs for %s (%s)" % (path, key)
            location = (os.path.join(nm, path[len("node_modules/"):])
                        if path.startswith("node_modules/") else os.path.join(directory, path))
            if package.get("link"):
                if not os.path.islink(location):
                    return "missing workspace link %s" % path
                target = os.path.normpath(os.path.join(directory, os.path.dirname(path), os.readlink(location)))
                if target != os.path.normpath(os.path.join(directory, package["resolved"])):
                    return "wrong workspace link %s" % path
                location = target
            if not os.path.isfile(os.path.join(location, "package.json")):
                return "missing package.json for %s" % path
        if set(installed) - set(locked):
            return "hidden lock has packages absent from lockfile"
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        return "unverified node_modules: %s" % error
    return None


def write_dep_marker(marker, value):
    temporary = marker + ".tmp-%d" % os.getpid()
    try:
        with open(temporary, "w") as stream:
            stream.write(value + "\n")
        os.replace(temporary, marker)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def prune_generated_dependencies(nm, generated_dirs):
    removed = False
    for name in generated_dirs:
        target = os.path.join(nm, name)
        if os.path.islink(target):
            os.unlink(target)
        elif os.path.isdir(target):
            shutil.rmtree(target)
        else:
            continue
        removed = True
    if removed:
        open(os.path.join(nm, ".heavy-post-needed"), "w").close()
    return removed


def run_post_install(d, rel, env, post, force=False):
    commands = (post or {}).get(rel, [])
    if not commands:
        return
    nm = os.path.join(d, "node_modules")
    if not os.path.isdir(nm):
        return
    needed = os.path.join(nm, ".heavy-post-needed")
    marker = os.path.join(nm, ".heavy-post-schema-hash")
    schemas = sorted(glob.glob(os.path.join(d, "prisma", "**", "*.prisma"), recursive=True))
    digest = hashlib.sha256()
    for path in schemas:
        digest.update(os.path.relpath(path, d).encode())
        with open(path, "rb") as stream:
            digest.update(stream.read())
    schema_hash = digest.hexdigest() if schemas else None
    try:
        with open(marker) as stream:
            old_hash = stream.read().strip()
    except FileNotFoundError:
        old_hash = None
    if not force and not os.path.exists(needed) and (schema_hash is None or schema_hash == old_hash):
        return
    for pc in commands:
        log("deps %s: %s" % (rel, " ".join(pc)))
        subprocess.run(pc, cwd=d, env=env, stdout=sys.stderr, check=True)
    if schema_hash is not None:
        write_dep_marker(marker, schema_hash)
    if os.path.exists(needed):
        os.unlink(needed)


@contextmanager
def time_phase(phases, key):
    started = time.monotonic()
    try:
        yield
    finally:
        phases[key] = phases.get(key, 0) + time.monotonic() - started


def ensure_deps(root, dirs, env, install_cmd, post=None, storage=None, generated_dirs=None, timings=None):
    phases = {} if timings is None else timings
    phases.setdefault("dependency_restore_s", 0.0)
    phases.setdefault("dependency_lock_wait_s", 0.0)
    total = 0.0
    for rel in dirs:
        d = os.path.join(root, rel)
        h = dep_hash(root, rel, env["HEAVY_NODE"])
        nm = os.path.join(d, "node_modules")
        marker = os.path.join(nm, ".heavy-hash")
        problem = dependency_tree_problem(d, expected_hash=h)
        if problem is None:
            run_post_install(d, rel, env, post)
            continue
        log("deps %s: %s" % (rel, problem))
        t0 = time.time()
        cache = os.path.join(BASE, "nmcache", h)
        with open(os.path.join(BASE, "nmcache", ".%s.lock" % h), "a") as cache_lock:
            with time_phase(phases, "dependency_lock_wait_s"):
                fcntl.flock(cache_lock, fcntl.LOCK_EX)
            if os.path.isdir(cache):
                touch(os.path.join(cache, ".last_used"))
            cached_nm = os.path.join(cache, "node_modules")
            cache_problem = dependency_tree_problem(d, cached_nm, h)
            cached = cache_problem is None
            if os.path.lexists(marker):
                os.unlink(marker)
            if cached:
                with time_phase(phases, "dependency_restore_s"):
                    log("deps %s: restoring verified node_modules from clone cache %s" % (rel, h))
                    if os.path.islink(nm):
                        os.unlink(nm)
                    elif os.path.exists(nm):
                        trash = nm + ".old-%d" % os.getpid()
                        os.rename(nm, trash)
                        shutil.rmtree(trash, ignore_errors=True)
                    tmp = nm + ".tmp-%d" % os.getpid()
                    try:
                        subprocess.run(clone_tree_cmd() + [cached_nm, tmp], check=True)
                        prune_generated_dependencies(tmp, generated_dirs or [])
                        os.rename(tmp, nm)
                    finally:
                        shutil.rmtree(tmp, ignore_errors=True)
                    os.unlink(marker)
                    problem = dependency_tree_problem(d)
                    if problem:
                        log("deps %s: cache restore incomplete: %s; reinstalling" % (rel, problem))
                        cached = False
                        cache_problem = "restore incomplete: " + problem
                    else:
                        with open(os.path.join(d, "package.json")) as stream:
                            pj = json.load(stream)
                        if "postinstall" in pj.get("scripts", {}):
                            log("deps %s: running postinstall" % rel)
                            subprocess.run(["npm", "run", "postinstall"], cwd=d, env=env, stdout=sys.stderr, check=True)
            if (storage or {}).get("dependency_project"):
                overlay_log(dict(event="dependency-cache", job=storage["job"], project=storage["dependency_project"],
                                 rel=rel, lock_hash=h, hit=cached, reason=cache_problem))
            if not cached:
                log("deps %s: %s (lock hash %s)" % (rel, " ".join(install_cmd), h))
                r = subprocess.run(install_cmd, cwd=d, env=env, stdout=sys.stderr)
                if r.returncode != 0:
                    raise RuntimeError("npm ci failed in %s (exit %d)" % (rel, r.returncode))
            run_post_install(d, rel, env, post, force=not cached)
            problem = dependency_tree_problem(d)
            if problem:
                raise RuntimeError("dependency install incomplete in %s: %s" % (rel, problem))
            write_dep_marker(marker, h)
            if not cached:
                tmpc = cache + ".tmp-%d" % os.getpid()
                if storage:
                    register_tree(storage, "dependency-cache-build", tmpc)
                os.makedirs(tmpc, exist_ok=True)
                try:
                    subprocess.run(clone_tree_cmd() + [nm, os.path.join(tmpc, "node_modules")], check=True)
                    problem = dependency_tree_problem(d, os.path.join(tmpc, "node_modules"), h)
                    if problem:
                        raise RuntimeError("dependency cache incomplete: %s" % problem)
                    if os.path.exists(cache) and LINUX and lower_in_use(cache):
                        log("deps %s: cache entry %s is a lower layer of a running job; not replaced" % (rel, h))
                    else:
                        if os.path.exists(cache):
                            old = cache + ".tmp-old-%d" % os.getpid()
                            os.rename(cache, old)
                            shutil.rmtree(old, ignore_errors=True)
                        os.rename(tmpc, cache)
                finally:
                    shutil.rmtree(tmpc, ignore_errors=True)
        dt = time.time() - t0
        total += dt
        log("deps %s: ready in %.1fs" % (rel, dt))
    return total


PRO_BROWSER_GUARD = r'''const cp = require('node:child_process');
const fs = require('node:fs');
const path = require('node:path');
const cache = fs.realpathSync(process.env.PLAYWRIGHT_BROWSERS_PATH);
const spawn = cp.spawn;
cp.spawn = function(executable, args, options) {
  const argv = Array.isArray(args) ? args : [];
  const browser = /chrome|chromium|headless_shell|firefox|webkit|MiniBrowser/i.test(executable) ||
    argv.some(arg => /--remote-debugging|--juggler-pipe|--inspector-pipe/.test(arg));
  if (browser) {
    const resolved = fs.realpathSync(executable);
    const relative = path.relative(cache, resolved);
    const bundled = /^(chromium|chromium_headless_shell)-\d+[\/\\]/.test(relative);
    if (!bundled || !argv.some(arg => /^--headless(?:=|$)/.test(arg)))
      throw new Error('Pro browser policy: only bundled headless Playwright Chromium is allowed');
  }
  return spawn.apply(this, arguments);
};
require('node:module').syncBuiltinESMExports();
'''


def playwright_cache():
    """Playwright's browser folder: the user's cache on macOS; <base>/ms-playwright on a Linux host."""
    if LINUX:
        return os.path.join(BASE, "ms-playwright")
    return os.path.join(os.path.expanduser("~"), "Library", "Caches", "ms-playwright")


BROWSER_EXECUTABLE_ENV = ("CHROME_PATH", "CHROMIUM_PATH", "PUPPETEER_EXECUTABLE_PATH",
                          "PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH")


def linux_browser_path(path):
    if not path or not os.path.isabs(path) or not os.path.isfile(path) or not os.access(path, os.X_OK):
        return False
    return all(".app/Contents/MacOS/" not in candidate for candidate in (path, os.path.realpath(path)))


def linux_browser_env(env, chromium=None):
    """Use the job's Playwright revision when present, then a host-installed browser."""
    if not linux_browser_path(chromium):
        cache = playwright_cache()
        candidates = []
        with suppress(OSError):
            for name in os.listdir(cache):
                if re.fullmatch(r"chromium-\d+", name):
                    candidates.append((int(name.split("-")[1]), name))
        paths = (os.path.join(cache, name, directory, "chrome")
                 for _, name in sorted(candidates, reverse=True)
                 for directory in ("chrome-linux64", "chrome-linux"))
        chromium = next((path for path in paths if linux_browser_path(path)), None)
    if not chromium:
        chromium = next((path for path in ("/usr/bin/google-chrome-stable", "/usr/bin/chromium")
                         if linux_browser_path(path)), None)
    for key in BROWSER_EXECUTABLE_ENV:
        if not linux_browser_path(env.get(key)):
            env.pop(key, None)
            if chromium:
                env[key] = chromium


def pro_browser_env(env):
    cache = playwright_cache()
    os.makedirs(cache, exist_ok=True)
    env["PLAYWRIGHT_BROWSERS_PATH"] = cache
    os.makedirs(os.path.join(BASE, "bin"), exist_ok=True)
    guard = os.path.join(BASE, "bin", "pro-browser-%s.cjs" % hashlib.sha256(PRO_BROWSER_GUARD.encode()).hexdigest()[:12])
    if not os.path.exists(guard):
        with open(guard, "w") as stream:
            stream.write(PRO_BROWSER_GUARD)
    env["NODE_OPTIONS"] = (env.get("NODE_OPTIONS", "") + " --require " + json.dumps(guard)).strip()
    log("Pro browser policy: bundled Chromium, headless only; shared cache %s" % cache)


def ensure_playwright(root, dirs, env):
    seen = set()
    chromium = None
    for rel in dirs:
        for pkg in ("@playwright/test", "playwright", "playwright-core"):
            pj = os.path.join(root, rel, "node_modules", pkg, "package.json")
            if not os.path.isfile(pj):
                continue
            ver = json.load(open(pj)).get("version", "?")
            if ver in seen:
                break
            seen.add(ver)
            browsers = ["chromium"] + (["webkit"] if env.get("PLAYWRIGHT_BROWSERS_PATH") and HOSTLABEL != SITE["local_alias"] else [])
            mark = os.path.join(BASE, "pw-browsers", ver + ("" if browsers == ["chromium"] else "-" + "-".join(browsers)) + ".ok")
            cli = os.path.join(root, rel, "node_modules", pkg, "cli.js")
            probe = r'''
const path = require('path');
let base = path.dirname(process.argv[1]);
if (process.argv[2] === '@playwright/test')
  base = path.dirname(require.resolve('playwright/package.json', {paths: [base]}));
if (process.argv[2] !== 'playwright-core')
  base = path.dirname(require.resolve('playwright-core/package.json', {paths: [base]}));
const legacy = path.join(base, 'lib/server/registry/index.js');
const {registry} = require('fs').existsSync(legacy) ? require(legacy) : require(path.join(base, 'lib/coreBundle.js')).registry;
console.log(JSON.stringify(process.argv.slice(3).map(name => registry.findExecutable(name).executablePath())));
'''
            names = ["chromium", "chromium-headless-shell", "ffmpeg"] + browsers[1:]
            paths = json.loads(subprocess.check_output([os.path.join(env["HEAVY_NODE_BIN"], "node"),
                                                       "-e", probe, cli, pkg] + names, env=env, text=True))
            if "webkit" in browsers and sys.platform == "darwin":
                paths.append(os.path.join(os.path.dirname(paths[-1]), "Playwright.app", "Contents", "MacOS", "Playwright"))
            if os.path.exists(mark) and paths and all(path and os.access(path, os.X_OK) for path in paths):
                chromium = chromium or paths[0]
                break
            log("installing playwright %s %s browsers" % (ver, "+".join(browsers)))
            t0 = time.time()
            subprocess.run([os.path.join(env["HEAVY_NODE_BIN"], "node"), cli, "install"] + browsers,
                           cwd=os.path.join(root, rel), env=dict(env, PLAYWRIGHT_SKIP_BROWSER_GC="1"),
                           stdout=sys.stderr, check=True)
            if not paths or not all(path and os.access(path, os.X_OK) for path in paths):
                raise RuntimeError("playwright %s browser executables missing after install" % ver)
            open(mark, "w").write(str(time.time()))
            log("playwright %s browsers ready in %.1fs" % (ver, time.time() - t0))
            chromium = chromium or paths[0]
            break
    return chromium


def export_docker_env(env):
    denv = dict(env)
    try:
        endpoint = denv.get("DOCKER_HOST")
        if denv.get("DOCKER_CONTEXT") or not endpoint:
            context = subprocess.run(["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"],
                                     env=denv, capture_output=True, text=True, check=True, timeout=5)
            endpoint = context.stdout.strip()
        if not endpoint:
            return
        denv["DOCKER_HOST"] = endpoint
        info = subprocess.run(["docker", "info", "--format", "{{.ServerVersion}}"],
                              env=denv, capture_output=True, text=True, timeout=5)
        if info.returncode != 0:
            return
    except (OSError, subprocess.SubprocessError):
        return
    env["DOCKER_HOST"] = endpoint
    if endpoint.startswith("unix://") and "/.colima/" in endpoint:
        env.setdefault("TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE", "/var/run/docker.sock")


def redis_job_lock(names):
    """Keep a shared lock for the lifetime of jobs using the shared Redis service."""
    if not names or 'redis' not in names:
        return None
    path = os.path.join(BASE, 'redis-service-cutover.lock')
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid() or stat.S_IMODE(st.st_mode) != 0o600 or st.st_nlink != 1:
            raise RuntimeError('Redis service lock permissions invalid')
        fcntl.flock(fd, fcntl.LOCK_SH)
        return fd
    except BaseException:
        os.close(fd)
        raise


def redis_auth_metadata(marker):
    """Read non-secret activation metadata; missing marker leaves old behavior intact."""
    try:
        fd = os.open(marker, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_uid != os.getuid() or stat.S_IMODE(st.st_mode) != 0o600:
            raise RuntimeError('Redis authentication marker permissions invalid')
        with os.fdopen(fd, 'r') as f:
            fd = -1
            metadata = json.load(f)
    finally:
        if fd != -1:
            os.close(fd)
    if not isinstance(metadata, dict):
        raise RuntimeError('Redis authentication marker invalid')
    if set(metadata) == {'enabled'} and metadata['enabled'] is False:
        return None
    if 'enabled' in metadata and metadata['enabled'] is not True:
        raise RuntimeError('Redis authentication marker state invalid')
    volume = metadata.get('volume')
    config = metadata.get('config_path')
    if not isinstance(volume, str) or not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}', volume):
        raise RuntimeError('Redis authentication volume invalid')
    if config != '/data/compute-router-redis.conf':
        raise RuntimeError('Redis authentication configuration path invalid')
    return {'volume': volume, 'config_path': config}


def redis_validate_container(container, metadata, docker):
    command = docker('inspect', '-f', '{{json .Config.Cmd}}', container)
    try:
        actual = json.loads(command.stdout) if command.returncode == 0 else None
    except ValueError:
        actual = None
    if actual != ['redis-server', metadata['config_path']]:
        raise RuntimeError('Redis container does not use the persistent configuration')


def redis_authenticated_url(env, container, metadata, docker):
    """Validate the mounted config and construct the service URL only in memory."""
    import urllib.parse
    redis_validate_container(container, metadata, docker)
    mounts = docker('inspect', '-f', '{{json .Mounts}}', container)
    if mounts.returncode:
        raise RuntimeError('Redis volume inspection failed')
    try:
        entries = json.loads(mounts.stdout)
    except ValueError:
        raise RuntimeError('Redis volume inspection invalid')
    if not any(e.get('Type') == 'volume' and e.get('Name') == metadata['volume'] and
               e.get('Destination') == '/data' for e in entries):
        raise RuntimeError('Redis data volume mismatch')
    permissions = docker('exec', container, 'stat', '-c', '%a:%u', metadata['config_path'])
    if permissions.returncode or permissions.stdout.strip() != '600:999':
        raise RuntimeError('Redis authentication configuration permissions invalid')
    source = docker('exec', container, 'cat', metadata['config_path'])
    if source.returncode:
        raise RuntimeError('Redis authentication configuration unavailable')
    found = re.findall(r'^user heavy on >([0-9a-f]{64}) ~\* \+@all$', source.stdout, re.MULTILINE)
    if len(found) != 1:
        raise RuntimeError('Redis authentication configuration invalid')
    url = urllib.parse.urlsplit(env.get('REDIS_URL', ''))
    if url.scheme != 'redis' or not url.hostname or url.username is not None or url.password is not None:
        raise RuntimeError('Redis URL invalid for authentication')
    netloc = 'heavy:' + urllib.parse.quote(found[0], safe='') + '@' + url.netloc
    env['REDIS_URL'] = urllib.parse.urlunsplit((url.scheme, netloc, url.path, url.query, url.fragment))



# ---------------- Linux docker and services jobs ----------------
# A Linux host has Docker CE natively. A docker job uses the host daemon; its PATH starts with a per-job `docker` shim that
# adds the label heavy.job=<job> to every container, network, volume and image it creates (run, create, network
# create, volume create, build) and sets COMPOSE_PROJECT_NAME=heavy-<job>, so compose resources carry the project
# label. When the job ends (or the cleanup finds it gone) its containers, networks and volumes are removed by those
# labels. Images are never removed. --services on Linux: per-job postgres/redis containers named cr-<job>-<name>,
# 127.0.0.1 only, on free ports the daemon picks, each with a password made for this job; the URLs reach only this
# job's environment. Nothing is stored on the host.
DOCKER_JOB_LABEL = "heavy.job"
REAL_DOCKER = "/usr/bin/docker"
DOCKER_SHIM = r"""#!/usr/bin/python3 -I
# heavy docker shim: labels what this job creates; everything else runs docker unchanged
import os, sys
real = os.environ.get("HEAVY_REAL_DOCKER") or "/usr/bin/docker"
job = os.environ.get("HEAVY_DOCKER_JOB") or ""
args = sys.argv[1:]
value = {"--config", "-c", "--context", "-H", "--host", "-l", "--log-level", "--tlscacert", "--tlscert", "--tlskey"}
i = 0
while i < len(args) and args[i].startswith("-") and args[i] != "-":
    i += 2 if args[i] in value else 1
labeled = {("run",), ("create",), ("build",), ("container", "run"), ("container", "create"), ("network", "create"),
           ("volume", "create"), ("image", "build"), ("buildx", "build"), ("builder", "build")}
if job:
    for n in (2, 1):
        if tuple(args[i:i + n]) in labeled:
            args = args[:i + n] + ["--label", "heavy.job=" + job] + args[i + n:]
            break
os.execv(real, [real] + args)
"""


def docker_job_name(job):
    return re.sub(r"[^a-z0-9_-]", "-", str(job).lower())


def docker_job_setup(job, env):
    """Linux: the per-job docker shim first on PATH, the job label and the compose project name in env."""
    shim_dir = os.path.join(BASE, "docker-shim", docker_job_name(job))
    os.makedirs(shim_dir, exist_ok=True)
    path = os.path.join(shim_dir, "docker")
    with open(path + ".tmp", "w") as stream:
        stream.write(DOCKER_SHIM)
    os.chmod(path + ".tmp", 0o700)
    os.replace(path + ".tmp", path)
    env["PATH"] = shim_dir + os.pathsep + env.get("PATH", SYS_PATH)
    env["HEAVY_DOCKER_JOB"] = str(job)
    env["HEAVY_REAL_DOCKER"] = REAL_DOCKER
    env.setdefault("COMPOSE_PROJECT_NAME", "heavy-" + docker_job_name(job))
    env.setdefault("DOCKER_HOST", "unix:///var/run/docker.sock")
    return shim_dir


def docker_job_cleanup(job, env=None, dry=False):
    """Remove the containers, networks and volumes of one job by its labels; never images. -> counts."""
    denv = dict(env or os.environ, PATH=SYS_PATH)
    denv.pop("HEAVY_DOCKER_JOB", None)
    filters = ["label=%s=%s" % (DOCKER_JOB_LABEL, job), "label=com.docker.compose.project=heavy-" + docker_job_name(job)]

    def ids(*argv):
        found = []
        for f in filters:
            r = subprocess.run([REAL_DOCKER] + list(argv) + ["--filter", f], env=denv, capture_output=True, text=True, timeout=60)
            found += [x for x in r.stdout.split() if x and x not in found] if r.returncode == 0 else []
        return found
    out = {"containers": 0, "networks": 0, "volumes": 0, "errors": []}
    try:
        containers = ids("ps", "-aq")
        if containers and not dry:
            r = subprocess.run([REAL_DOCKER, "rm", "-f", "-v"] + containers, env=denv, capture_output=True, text=True, timeout=180)
            if r.returncode:
                out["errors"].append(r.stderr.strip()[-200:])
        out["containers"] = len(containers)
        networks = ids("network", "ls", "-q")
        if networks and not dry:
            r = subprocess.run([REAL_DOCKER, "network", "rm"] + networks, env=denv, capture_output=True, text=True, timeout=60)
            if r.returncode:
                out["errors"].append(r.stderr.strip()[-200:])
        out["networks"] = len(networks)
        volumes = ids("volume", "ls", "-q")
        if volumes and not dry:
            r = subprocess.run([REAL_DOCKER, "volume", "rm", "-f"] + volumes, env=denv, capture_output=True, text=True, timeout=60)
            if r.returncode:
                out["errors"].append(r.stderr.strip()[-200:])
        out["volumes"] = len(volumes)
    except (OSError, subprocess.SubprocessError) as error:
        out["errors"].append("%s: %s" % (type(error).__name__, error))
    if not dry:
        shutil.rmtree(os.path.join(BASE, "docker-shim", docker_job_name(job)), ignore_errors=True)
    return out


def docker_stale_jobs(live, env=None, min_age_s=600):
    """Job ids that still own labelled docker resources but run no more here (their runner died)."""
    denv = dict(env or os.environ, PATH=SYS_PATH)
    try:
        r = subprocess.run([REAL_DOCKER, "ps", "-a", "--filter", "label=" + DOCKER_JOB_LABEL, "--format",
                            '{{.Label "%s"}} {{.CreatedAt}}' % DOCKER_JOB_LABEL], env=denv, capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.SubprocessError):
        return []
    stale = []
    for line in r.stdout.splitlines() if r.returncode == 0 else []:
        job = line.split(" ", 1)[0]
        if not job or job in live or job in stale:
            continue
        try:
            created = time.mktime(time.strptime(" ".join(line.split()[1:3]), "%Y-%m-%d %H:%M:%S"))
        except (ValueError, IndexError):
            created = 0
        if time.time() - created >= min_age_s:
            stale.append(job)
    return stale


def linux_job_services(names, svc_cfg, job, env, ready_s=90):
    """--services on Linux: per-job containers with a password made for this job; their URLs go into env only."""
    denv = dict(env, PATH=SYS_PATH)

    def docker(*a, **kw):
        kw.setdefault("env", denv)
        return subprocess.run([REAL_DOCKER] + list(a), capture_output=True, text=True, **kw)
    if docker("info", "--format", "{{.ServerVersion}}", timeout=20).returncode != 0:
        raise RuntimeError("docker daemon not running on this host")
    started, secret_dirs = [], []
    try:
        return _linux_job_services(names, svc_cfg, job, env, ready_s, docker, denv, started, secret_dirs)
    finally:
        for folder in secret_dirs:
            shutil.rmtree(folder, ignore_errors=True)


def _linux_job_services(names, svc_cfg, job, env, ready_s, docker, denv, started, secret_dirs):
    import secrets
    for n in names:
        c = svc_cfg[n]
        ports = c.get("ports") or []
        if not ports:
            raise RuntimeError("service %s has no port" % n)
        parts = str(ports[0]).split(":")
        inner, fixed_host = parts[-1], (parts[-2] if len(parts) >= 2 else None)
        name = "cr-%s-%s" % (docker_job_name(job), n)
        password = secrets.token_hex(16)
        a = ["run", "-d", "--name", name, "--label", "%s=%s" % (DOCKER_JOB_LABEL, job), "-p", "127.0.0.1::" + inner]
        run_env = dict(c.get("env_run", {}))
        old_password = run_env.get("POSTGRES_PASSWORD")
        if "POSTGRES_PASSWORD" in run_env:
            run_env["POSTGRES_PASSWORD"] = password
        # The password goes to the docker client's environment (`-e NAME` with no value copies it from there), never
        # into an argv that `ps` shows. redis-server reads it from a config file in a private folder (0700), which is
        # removed when the service is ready.
        secret_env = {}
        for k, v in run_env.items():
            if k == "POSTGRES_PASSWORD":
                secret_env[k] = v
                a += ["-e", k]
            else:
                a += ["-e", "%s=%s" % (k, v)]
        command = [c["image"]]
        if n == "redis" or "redis" in c["image"]:
            os.makedirs(os.path.join(BASE, "tmp"), exist_ok=True)
            secret_dirs.append(tempfile.mkdtemp(prefix="redis-conf-", dir=os.path.join(BASE, "tmp")))
            conf = os.path.join(secret_dirs[-1], "redis.conf")
            # 0644 so the image's redis user can read it through the bind mount; the 0700 folder keeps others out
            with os.fdopen(os.open(conf, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644), "w") as stream:
                stream.write("requirepass %s\n" % password)
            os.chmod(conf, 0o644)
            a += ["-v", conf + ":/run/cr-redis.conf:ro"]
            command += ["redis-server", "/run/cr-redis.conf", "--save", "", "--appendonly", "no"]
        r = docker(*(a + command), timeout=600, env=dict(denv, **secret_env))
        if r.returncode != 0:
            raise RuntimeError("docker run %s failed: %s" % (n, r.stderr.strip()[-300:]))
        mapped = docker("port", name, inner + "/tcp", timeout=20).stdout.strip().splitlines()
        port = mapped[0].rsplit(":", 1)[-1] if mapped else None
        if not port or not port.isdigit():
            raise RuntimeError("service %s has no host port" % n)
        started.append(n)
        deadline = time.time() + ready_s
        probe = (["exec", name, "pg_isready", "-h", "127.0.0.1", "-U", run_env.get("POSTGRES_USER", "postgres")]
                 if "POSTGRES_PASSWORD" in run_env else ["exec", "-e", "REDISCLI_AUTH", name, "redis-cli", "ping"]
                 if n == "redis" or "redis" in c["image"] else None)
        while probe and time.time() < deadline:
            if docker(*probe, timeout=20, env=dict(denv, REDISCLI_AUTH=password)).returncode == 0:
                break
            time.sleep(1)
        else:
            if probe:
                raise RuntimeError("service %s not ready in %d s" % (n, ready_s))
        for key, value in c.get("export", {}).items():
            url = value
            if fixed_host:
                url = url.replace("127.0.0.1:%s" % fixed_host, "127.0.0.1:%s" % port)
            if old_password and (":%s@" % old_password) in url:
                url = url.replace(":%s@" % old_password, ":%s@" % password)
            elif url.startswith("redis://") and "@" not in url:
                url = "redis://default:%s@%s" % (password, url[len("redis://"):])
            env[key] = url
        log("service %s for this job: %s on 127.0.0.1:%s (password made for this job)" % (n, name, port))
    return started

def ensure_services(names, svc_cfg, docker_start, env):
    if not names:
        return
    if LINUX:       # per-job containers on a Linux host (no shared service, no stored credential)
        return linux_job_services(names, svc_cfg, env.get("HEAVY_DOCKER_JOB") or "job", env)
    denv = dict(env)
    def docker(*a, **kw):
        return subprocess.run(["docker"] + list(a), env=denv, capture_output=True, text=True, **kw)
    if docker("info", "--format", "{{.ServerVersion}}").returncode != 0:
        # With docker_start empty the router never starts the Colima VM itself (another service on the mini owns
        # Colima starts) and fails the job with a clear reason.
        if not docker_start:
            raise RuntimeError("docker daemon not running on this mini; the router does not start Colima")
        log("docker daemon not running; starting it: %s" % " ".join(docker_start))
        subprocess.run(docker_start, env=denv, stdout=sys.stderr, check=True)
    export_docker_env(env)
    denv.update(env)
    for n in names:
        c = svc_cfg[n]
        metadata = redis_auth_metadata(os.path.expanduser('~/.config/compute/redis-auth.json')) if n == 'redis' and c['container'] == 'cr-redis' else None
        st = docker("inspect", "-f", "{{.State.Running}}", c["container"])
        if st.returncode == 0 and st.stdout.strip() == "true":
            pass
        elif st.returncode == 0:
            if metadata:
                redis_validate_container(c["container"], metadata, docker)
            log("starting service %s" % n)
            docker("start", c["container"], check=True)
        else:
            log("creating service %s (%s)" % (n, c["image"]))
            a = ["run", "-d", "--name", c["container"], "--restart", "unless-stopped"]
            for p in c.get("ports", []):
                a += ["-p", p]
            for k, v in c.get("env_run", {}).items():
                a += ["-e", "%s=%s" % (k, v)]
            if metadata:
                if docker("volume", "inspect", metadata["volume"]).returncode:
                    raise RuntimeError("Redis data volume unavailable")
                a += ["--user", "999:999", "--mount", "type=volume,src=%s,dst=/data" % metadata["volume"]]
            command = [c["image"]] + (["redis-server", metadata["config_path"]] if metadata else [])
            r = docker(*(a + command))
            if r.returncode != 0:
                raise RuntimeError("docker run %s failed: %s" % (n, r.stderr.strip()[-300:]))
        env.update(c.get("export", {}))
        if metadata:
            redis_authenticated_url(env, c["container"], metadata, docker)
    time.sleep(1)


# ---------------- sync bookkeeping ----------------
def copy_rel_ok(rel):
    return (isinstance(rel, str) and bool(rel) and not rel.startswith("/")
            and "\0" not in rel and all(p not in ("", ".", "..") for p in rel.split("/")))


def copy_path(wt, rel):
    """Never follow a parent symlink, even a symlink back inside the copy."""
    if not copy_rel_ok(rel):
        raise ValueError("unsafe copy path: %r" % rel)
    parts = rel.split("/")
    for i in range(1, len(parts)):
        if os.path.islink(os.path.join(wt, *parts[:i])):
            raise ValueError("symlink parent in copy path: %r" % rel)
    return os.path.join(wt, rel)


def copy_meta(wt, name):
    target = copy_path(wt, ".heavy/" + name)
    if os.path.islink(target):
        raise ValueError("symlink at copy metadata: %r" % name)
    return target


def acquire_copy_lock(wt, ignore_waiters=False, rule=None, job=None):
    """Use the copy's existing lock and the process guard together. While busy, processes of ended
    jobs are ended (end_stale_copy_holders, under the flock), and the wait has a bound (CopyBusy after max_wait_s).
    A job that only waits for the copy (its lock file open) never makes another waiter wait: two shadow-mode waiters
    each saw the other's open lock file and waited on each other."""
    rule = rule or copy_busy_rule()
    lock = open(copy_meta(wt, "lock"), "a")
    try:
        announced, since, last_end, spared_logged = False, None, 0.0, False
        while True:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not names_open_file(copy_meta(wt, "lock"), lock):
                raise CopyBusy("HEAVY_COPY_BUSY: copy %s was removed while waiting; run the job again" % os.path.basename(wt))
            paths = process_copy_paths([wt], exclude_pids=(os.getpid(),), max_age_s=LSOF_CACHE_S)   # polled each second
            if (ignore_waiters or rule["enabled"]) and paths is not None:
                lock_paths = {os.path.abspath(copy_meta(wt, "lock")), os.path.realpath(copy_meta(wt, "lock"))}
                paths = [path for path in paths if path not in lock_paths]
            if not copy_has_process(wt, paths):
                if announced:
                    log("copy free after %d s" % (time.time() - since))
                return lock
            now = time.time()
            if not announced:
                log("copy busy; waiting for its live process before preparation")
                announced, since = True, now
            if rule["enabled"] and now - since >= rule["end_stale_after_s"] and now - last_end >= rule["end_stale_after_s"]:
                last_end = now
                ended_stale = end_stale_copy_holders(wt, rule, job, log_spared=not spared_logged)
                spared_logged = True
                if ended_stale:
                    fcntl.flock(lock, fcntl.LOCK_UN)
                    continue                       # check again at once
            if rule["enabled"] and now - since >= rule["max_wait_s"]:
                held = stale_copy_holders(wt, rule, job=job)
                raise CopyBusy("HEAVY_COPY_BUSY: copy %s still busy after %d s (kept: %s); run the job again for a "
                               "fresh copy" % (os.path.basename(wt), now - since,
                                               (held or {}).get("kept") or "scan unavailable"))
            fcntl.flock(lock, fcntl.LOCK_UN)
            time.sleep(1)
    except BaseException:
        lock.close()
        raise


@contextmanager
def checkout_copy_lock(request):
    name = str(request.get("wt_name") or "")
    if not re.fullmatch(r"[A-Za-z0-9._-]+", name) or name.startswith("."):
        raise ValueError("invalid copy name")
    wt = os.path.join(BASE, "wt", name)
    if os.path.islink(wt) or os.path.islink(os.path.join(wt, ".heavy")):
        raise ValueError("unsafe copy metadata")
    os.makedirs(os.path.join(wt, ".heavy"), exist_ok=True)
    with acquire_copy_lock(wt, (request.get("copy_hygiene") or {}).get("mode") == "enforce", copy_busy_rule(request),
                           request.get("job")) as lock:
        yield lock


def mark_owned_git(wt, rel=".git"):
    target = copy_path(wt, rel)
    st = os.lstat(target)
    if not stat.S_ISDIR(st.st_mode):
        raise ValueError("owned Git metadata must be a directory")
    listing = copy_meta(wt, "git-owned.json")
    try:
        with open(listing) as stream:
            owned = json.load(stream)
    except FileNotFoundError:
        owned = {}
    owned[rel] = [st.st_dev, st.st_ino]
    fd, temporary = tempfile.mkstemp(prefix="git-owned-", dir=os.path.join(wt, ".heavy"))
    with os.fdopen(fd, "w") as stream:
        json.dump(owned, stream)
    os.replace(temporary, listing)


def owned_git_paths(wt):
    try:
        with open(copy_meta(wt, "git-owned.json")) as stream:
            owned = json.load(stream)
    except (OSError, ValueError):
        return set()
    out = set()
    for rel, identity in owned.items() if isinstance(owned, dict) else []:
        if rel.split("/")[-1] != ".git":
            continue
        try:
            st = os.lstat(copy_path(wt, rel))
            if stat.S_ISDIR(st.st_mode) and identity == [st.st_dev, st.st_ino]:
                out.add(rel)
        except (OSError, ValueError):
            pass
    return out


def copy_generated_paths(wt, header, manifest_files=None, include_planned=False, legacy_layout=False):
    """One generated-path policy for hygiene and remote-ref Git exclusions.

    Dependency roots come from the install plan or the runner's hash marker. Seed
    generated_dirs live inside these roots (prune_generated_dependencies).
    Leased caches normally live outside the copy and add no exclusions here.
    """
    if legacy_layout:
        manifest_files, include_planned = None, True
    if manifest_files is not None:
        manifest_files = set(manifest_files) | {item["path"] for item in (header.get("remote_ref") or {}).get("inputs", [])}
    kept = {".heavy"} | owned_git_paths(wt)
    dirs = lock_dirs(wt, header.get("targets", [header.get("rel_cwd", ".")]),
                     header.get("install_always", []), False, header.get("install_also", {}), manifest_files)
    dirs += [rel for rel in header.get("post_install", {})
             if manifest_files is None or rel == "." or any(p.startswith(rel.rstrip("/") + "/") for p in manifest_files)]
    for rel in dirs:
        path = os.path.normpath(os.path.join(rel, "node_modules"))
        if copy_rel_ok(path):
            try:
                if include_planned or header.get("legacy_dependencies") or os.path.lexists(copy_path(wt, path)):
                    kept.add(path)
            except ValueError:
                pass
    for directory, children, files in os.walk(wt, followlinks=False):
        children[:] = [n for n in children if n not in (".heavy", ".git") and not os.path.islink(os.path.join(directory, n))]
        if (header.get("install_all") and "package-lock.json" in files
                and (manifest_files is None or os.path.relpath(os.path.join(directory, "package-lock.json"), wt) in manifest_files)
                and (legacy_layout or header.get("legacy_dependencies") or (copy_glob_match(os.path.relpath(os.path.join(directory, "package-lock.json"), wt), "**/package-lock.json")
                     and "node_modules" in children))):
            kept.add(os.path.relpath(os.path.join(directory, "node_modules"), wt))
        if "node_modules" in children:
            nm = os.path.join(directory, "node_modules")
            marker = os.path.join(nm, ".heavy-hash")
            marked = os.path.isfile(marker) if legacy_layout else not os.path.islink(marker) and os.path.isfile(marker)
            if header.get("legacy_dependencies") or marked:
                kept.add(os.path.relpath(nm, wt))
            # Never descend into dependencies to find further keep roots.
            children.remove("node_modules")
    for path in header.get("copy_cache_leases", []):
        if copy_rel_ok(path) and os.path.lexists(copy_path(wt, path)):
            kept.add(path)
    names = set() if legacy_layout else copy_runtime_names(header)
    return {rel for rel in kept if not copy_runtime_root(rel, names)}


def copy_manifest(wt, manifest=None):
    if manifest is None:
        try:
            with open(copy_meta(wt, "manifest"), "rb") as stream:
                manifest = stream.read().decode("utf-8", "surrogateescape")
        except FileNotFoundError:
            with open(copy_meta(wt, GIT_SEED_STATE)) as stream:
                state = json.load(stream)
            mirror = git_seed_mirror_from_state(state)
            listing = git_seed_run(mirror, ["ls-tree", "-r", "--name-only", "-z", state["sha"]], timeout=60).stdout
            manifest = json.dumps({"files": [os.fsdecode(p) for p in listing.split(b"\0") if p]})
    if isinstance(manifest, bytes):
        manifest = manifest.decode("utf-8", "surrogateescape")
    current = json.loads(manifest) if manifest.startswith("{") else {"files": manifest.split("\0")}
    files = {rel.rstrip("/") for rel in current["files"] if rel}
    if any(not copy_rel_ok(rel) or rel.split("/")[0] == ".heavy" for rel in files):
        raise ValueError("unsafe copy manifest")
    return files


def git_seed_mirror_from_state(state):
    name = state.get("mirror", "")
    sha = state.get("sha", "")
    if not name or os.path.basename(name) != name or name.startswith(".") or not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError("invalid copy Git seed state")
    return os.path.join(BASE, "mirrors", name)


def copy_ignore_git(wt):
    # A private empty index avoids the job's index, info/exclude and global ignores.
    gitdir = copy_meta(wt, "ignore.git")
    if not os.path.isdir(gitdir):
        subprocess.run(["git", "init", "--bare", "-q", gitdir], check=True, capture_output=True, timeout=10)
    return gitdir


def copy_strays(wt, files, kept, ignore_git=None, runtime_names=(), only_runtime=False):
    """One no-follow walk; kept roots are searched only for forbidden runtime dirs."""
    runtime_names = set(runtime_names)
    parents = {rel[:i] for rel in files | kept for i, c in enumerate(rel) if c == "/"}
    candidates = []
    def walk(directory, prefix="", runtime_only=False, inside_runtime=False):
        with os.scandir(directory) as stream:
            entries = sorted(stream, key=lambda entry: entry.name)
        if prefix and not entries and not runtime_only and prefix not in files and prefix not in parents:
            candidates.append((prefix, 0, os.lstat(directory).st_mtime))
        for entry in entries:
            rel = prefix + "/" + entry.name if prefix else entry.name
            runtime = inside_runtime or entry.name in runtime_names
            if rel in kept and not runtime:
                if runtime_names and entry.is_dir(follow_symlinks=False):
                    walk(entry.path, rel, True, False)
                continue
            restricted = runtime_only and not runtime
            if entry.is_dir(follow_symlinks=False):
                walk(entry.path, rel, restricted, runtime)
            elif not restricted and rel not in files:
                st = entry.stat(follow_symlinks=False)
                candidates.append((rel, st.st_size, st.st_mtime))
    walk(wt, runtime_only=only_runtime)
    ignored = set()
    if candidates and not only_runtime:
        result = subprocess.run(["git", "--git-dir=" + (ignore_git or copy_ignore_git(wt)), "--work-tree=" + wt,
                                 "-c", "core.bare=false", "-c", "core.excludesFile=/dev/null",
                                 "check-ignore", "--no-index", "-z", "--stdin"],
                                input=b"\0".join(os.fsencode(p[0]) for p in candidates) + b"\0",
                                capture_output=True, timeout=30)
        if result.returncode not in (0, 1):
            raise RuntimeError("cannot classify copy ignores")
        ignored = {os.fsdecode(p) for p in result.stdout.split(b"\0") if p}
    return [(p, size, mtime, p in ignored) for p, size, mtime in candidates]


def copy_runtime_names(header):
    names = (header.get("copy_hygiene") or {}).get("runtime_stray_dirs", [".wrangler"])
    if (not isinstance(names, list) or ".wrangler" not in names or any(not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", name)
            or name in (".", "..", ".git", ".heavy", "node_modules") for name in names)):
        raise ValueError("unsafe runtime stray directory policy")
    return set(names)


def copy_runtime_root(rel, names):
    parts = rel.split("/")
    return next(("/".join(parts[:i + 1]) for i, name in enumerate(parts) if name in names), None)


def remove_copy_stray(wt, rel, protected, runtime_names=()):
    target = copy_path(wt, rel)
    if os.path.isdir(target) and not os.path.islink(target):
        os.rmdir(target)  # The walker returns only empty directories.
    else:
        os.unlink(target)
    runtime = copy_runtime_root(rel, runtime_names)
    boundary = os.path.dirname(copy_path(wt, runtime)) if runtime else wt
    parent = os.path.dirname(target)
    while parent != boundary and os.path.relpath(parent, wt) not in protected:
        try:
            os.rmdir(parent)
        except OSError:
            break
        parent = os.path.dirname(parent)


def cleanup_copy_runtime(wt, header):
    if (header.get("copy_hygiene") or {}).get("mode") != "enforce":
        return
    names = copy_runtime_names(header)
    # A test may leave its Worker server alive. Use the process guard; the next
    # copy start retries cleanup only after that same guard says it is idle.
    paths = process_copy_paths([wt], exclude_pids=(os.getpid(),))
    if copy_has_process(wt, paths):
        log("copy runtime cleanup deferred: a live process still uses the copy")
        return
    files = copy_manifest(wt)
    kept = copy_generated_paths(wt, header, files)
    protected = files | kept | {p[:i] for p in files | kept for i, c in enumerate(p) if c == "/"}
    candidates = copy_strays(wt, files, kept, runtime_names=names, only_runtime=True)
    for rel, _, _, _ in candidates:
        remove_copy_stray(wt, rel, protected, names)
    log("copy-runtime end removed %d paths" % len(candidates))


def clear_pulled_strays(wt, header, manifest=None):
    """A --pull path brings back only this run's outputs: remove what an earlier job left below one."""
    pulled = {os.path.normpath(path) for path in header.get("proof_pulls") or []}
    if not pulled:
        return
    files = copy_manifest(wt, manifest)
    files.update(item["path"] for item in (header.get("remote_ref") or {}).get("inputs", []))
    for rel, _, _, _ in copy_strays(wt, files, copy_generated_paths(wt, header, files), runtime_names=copy_runtime_names(header)):
        if any(path == "." or (rel + "/").startswith(path + "/") for path in pulled):
            remove_copy_stray(wt, rel, pulled)


def copy_hygiene(wt, header, manifest=None):
    policy = header.get("copy_hygiene") or {"mode": "off"}
    mode = policy.get("mode", "off")
    if mode not in ("off", "shadow", "enforce") or policy.get("ignored", "shadow") not in ("shadow", "keep", "remove"):
        raise ValueError("invalid sync.copy_hygiene")
    clear_pulled_strays(wt, header, manifest)
    if mode != "enforce":
        return  # "shadow" is a retired mode that a stale host or queued header may still name: it acts as "off".
    if (policy.get("git_state") == "required"
            and not header.get("commit_git") and os.path.lexists(os.path.join(wt, ".git"))):
        raise RuntimeError("cannot remove copy .git without a replacement: job commit is unknown")
    started = time.monotonic()
    # Current remote-ref inputs are ephemeral, but must survive until this job ends.
    inputs = [i["path"] for i in (header.get("remote_ref") or {}).get("inputs", [])]
    if any(not copy_rel_ok(p) for p in inputs):
        raise ValueError("unsafe job input path")
    files = copy_manifest(wt, manifest)
    kept = copy_generated_paths(wt, header, files)
    runtime_names = copy_runtime_names(header)
    strays = copy_strays(wt, files | set(inputs), kept, runtime_names=runtime_names)
    committed_git = ".git" not in kept and os.path.isfile(os.path.join(wt, ".git", "COMMIT_EDITMSG"))
    try:
        with open(copy_meta(wt, RR_INPUTS_LIST)) as stream:
            recorded_inputs = json.load(stream)
    except FileNotFoundError:
        recorded_inputs = []
    stale_inputs = {p for p in recorded_inputs if rr_rel_ok(p)} - set(inputs) if isinstance(recorded_inputs, list) else set()
    groups = {"ignored": {}, "non_ignored": {}}
    runtime_groups = {}
    removed = 0
    protected = files | kept | {p[:i] for p in files | kept for i, c in enumerate(p) if c == "/"}
    for rel, size, mtime, ignored in strays:
        group = groups["ignored" if ignored else "non_ignored"].setdefault(rel.split("/")[0], {"count": 0, "bytes": 0})
        group["count"] += 1
        group["bytes"] += size
        ephemeral = any(rel == p or rel.startswith(p + "/") for p in stale_inputs)
        runtime = copy_runtime_root(rel, runtime_names)
        if runtime:
            group = runtime_groups.setdefault(runtime, dict(count=0, bytes=0))
            group["count"] += 1
            group["bytes"] += size
        # Root Git is replaced only after its complete new metadata validates.
        if header.get("commit_git") and (rel == ".git" or rel.startswith(".git/")):
            continue
        if runtime or ephemeral or not ignored or policy.get("ignored") == "remove":
            remove_copy_stray(wt, rel, protected, runtime_names)
            removed += 1
    paths_name = header["job_id"] + ".hygiene-paths.json.gz"
    with gzip.open(os.path.join(BASE, "results", paths_name), "wt", compresslevel=1) as stream:
        json.dump([[p, ignored, size] for p, size, _, ignored in strays], stream, ensure_ascii=True)
    report = dict(job=header.get("job_id"), copy=header.get("wt_name"), source=header.get("worktree"), mode=mode, policy_version=3,
                  ignored_policy=policy.get("ignored", "shadow"), groups=groups,
                  unowned_git=any(p == ".git" or p.startswith(".git/") for p, _, _, _ in strays),
                  job_git_committed=committed_git, path_list=paths_name,
                  kept=sorted(kept), kept_exceptions=sorted(runtime_names),
                  runtime_strays=runtime_groups,
                  removed=removed, seconds=round(time.monotonic() - started, 4),
                  sample=[p for p, _, _, _ in strays[:20]], kept_overlap=sorted(set(p for p, _, _, _ in strays) & kept))
    log("copy-hygiene " + json.dumps(report, ensure_ascii=True, sort_keys=True))
    with open(os.path.join(BASE, "results", header["job_id"] + ".hygiene.json"), "w") as stream:
        json.dump(report, stream)
    return report


def cleanup_job_inputs(wt, header):
    policy = header.get("copy_hygiene") or {}
    if policy.get("mode") != "enforce":
        return
    for item in (header.get("remote_ref") or {}).get("inputs", []):
        rel = item.get("path")
        if not rr_rel_ok(rel):
            raise ValueError("unsafe job input cleanup")
        try:
            target = copy_path(wt, rel)
            rr_remove_path(target)
        except FileNotFoundError:
            pass
    listing = os.path.join(wt, ".heavy", RR_INPUTS_LIST)
    if os.path.isfile(listing):
        os.unlink(listing)


def copy_git_excludes(wt, legacy_dependencies=True):
    files = None if legacy_dependencies else copy_manifest(wt)
    return ["/" + p + "/" for p in sorted(copy_generated_paths(wt, {"install_all": True, "legacy_dependencies": legacy_dependencies}, files, legacy_layout=legacy_dependencies))]


def copy_shallow_boundaries(mirror, sha, limit=4096):
    """Expose all available ancestors, stopping at gaps in the snapshot mirror."""
    process = subprocess.Popen(["git", "--git-dir=" + mirror, "cat-file", "--batch"],
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    cached = {}
    def parents(oid):
        if oid not in cached:
            process.stdin.write(oid.encode() + b"\n"); process.stdin.flush()
            fields = process.stdout.readline().split()
            if len(fields) == 2 and fields[1] == b"missing":
                cached[oid] = None
            elif len(fields) == 3 and fields[1] == b"commit" and int(fields[2]) < 4 * 1024 * 1024:
                body = process.stdout.read(int(fields[2]) + 1).split(b"\n\n", 1)[0]
                cached[oid] = [line[7:].decode("ascii") for line in body.splitlines() if line.startswith(b"parent ")]
            else:
                raise ValueError("invalid Git history object")
        return cached[oid]
    pending, seen, boundaries = [sha], set(), set()
    try:
        while pending:
            oid = pending.pop()
            if oid in seen:
                continue
            seen.add(oid)
            links = parents(oid)
            if links is None:
                raise ValueError("job commit missing from mirror")
            if len(seen) >= limit or any(parents(p) is None for p in links):
                boundaries.add(oid)
            else:
                pending.extend(links)
        return sorted(boundaries)
    finally:
        process.stdin.close()
        process.stdout.close()
        process.wait(timeout=10)


def prepare_copy_git(wt, header):
    """Install the requested Git state independently of copy hygiene mode."""
    if header.get("commit_git"):
        return prepare_commit_git(wt, header)
    request = header.get("git_state")
    if not request:
        return
    policy = header.get("copy_hygiene") or {}
    started = time.monotonic()
    try:
        with open(copy_meta(wt, GIT_SEED_STATE)) as stream:
            state = json.load(stream)
    except FileNotFoundError as error:
        raise RuntimeError("Git state needs a verified Git seed") from error
    mirror = git_seed_mirror_from_state(state)
    sha = request["commit"]
    if sha != state["sha"]:
        raise ValueError("Git metadata commit differs from copy checkout")
    job = header["job_id"]
    if not re.fullmatch(r"[A-Za-z0-9._-]+", job):
        raise ValueError("unsafe Git metadata job id")
    ref = "refs/heavy-jobs/" + job
    stage = os.path.join(wt, ".heavy", "git-state-next")
    # Staging is router-owned metadata. A dead runner may have left it here.
    rr_remove_path(stage)
    with open(mirror + ".lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        git_seed_run(mirror, ["update-ref", ref, sha], timeout=10)
        with open(copy_meta(wt, "git-job.json"), "w") as stream:
            json.dump(dict(mirror=state["mirror"], sha=sha, ref=ref, job=job), stream)
        subprocess.run(["git", "init", "--bare", "-q", stage], check=True, capture_output=True, timeout=10)
        with open(os.path.join(stage, "objects", "info", "alternates"), "w") as stream:
            stream.write(os.path.join(os.path.realpath(mirror), "objects") + "\n")
        with open(os.path.join(stage, "HEAD"), "w") as stream:
            stream.write(sha + "\n")
        subprocess.run(["git", "--git-dir=" + stage, "config", "core.bare", "false"], check=True, capture_output=True, timeout=10)
        boundaries = copy_shallow_boundaries(mirror, sha)
        if boundaries:
            with open(os.path.join(stage, "shallow"), "w") as stream:
                stream.write("\n".join(boundaries) + "\n")
        subprocess.run(["git", "--git-dir=" + stage, "read-tree", sha], check=True, capture_output=True, timeout=30)
    kept = copy_generated_paths(wt, header, legacy_layout=True) - {".git"}
    excludes = []
    for rel in sorted(kept):
        excludes.append("/" + re.sub(r"([\\*?\[\]#! ])", r"\\\1", rel) + "/")
    for item in (header.get("remote_ref") or {}).get("inputs", []):
        excludes.append("/" + re.sub(r"([\\*?\[\]#! ])", r"\\\1", item["path"]))
    with open(os.path.join(stage, "info", "exclude"), "w") as stream:
        stream.write("\n".join(excludes) + "\n")
    # Refresh the private index using this copy's stat data. Never change files.
    result = subprocess.run(["git", "--git-dir=" + stage, "--work-tree=" + wt, "update-index", "-q", "--refresh"],
                            capture_output=True, timeout=60)
    status = subprocess.run(["git", "--git-dir=" + stage, "--work-tree=" + wt, "status", "--porcelain", "-z"],
                            capture_output=True, timeout=60, check=True).stdout
    if policy.get("mode") == "enforce" and (result.returncode or status):
        raise RuntimeError("copy Git state is dirty before execution (%d status entries)" % len([p for p in status.split(b"\0") if p]))
    rr_remove_path(os.path.join(wt, ".git"))
    os.rename(stage, os.path.join(wt, ".git"))
    mark_owned_git(wt)
    report = dict(job=job, commit=sha, mode=policy.get("mode", "off"), seconds=round(time.monotonic() - started, 4),
                  dirty_entries=len([p for p in status.split(b"\0") if p]))
    log("copy-git-state " + json.dumps(report, sort_keys=True))
    with open(os.path.join(BASE, "results", job + ".git-state.json"), "w") as stream:
        json.dump(report, stream)
    return report


def finish_copy_git(wt, header=None):
    listing = copy_meta(wt, "git-job.json")
    try:
        with open(listing) as stream:
            state = json.load(stream)
    except FileNotFoundError:
        return
    if header is not None and state.get("job") != header["job_id"]:
        return
    mirror = git_seed_mirror_from_state(state)
    job = state.get("job", "")
    if not re.fullmatch(r"[A-Za-z0-9._-]+", job):
        raise ValueError("unsafe Git metadata job id")
    ref = "refs/heavy-jobs/" + job
    pins = state.get("pins", [ref])
    if not isinstance(pins, list) or any(p != ref and not re.fullmatch(re.escape(ref) + r"-ref-[0-9a-f]{12}", p) for p in pins):
        raise ValueError("unsafe Git metadata pin")
    with open(mirror + ".lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        for pin in pins:
            git_seed_run(mirror, ["update-ref", "-d", pin], timeout=10)
    os.unlink(listing)


def verify_copy_git(wt, header):
    if header.get("commit_git"):
        return verify_commit_git(wt, header)
    request = header.get("git_state")
    if not request:
        return
    def git(*args):
        return subprocess.run(["git", "-C", wt] + list(args), check=True, capture_output=True, timeout=60).stdout
    try:
        head = git("rev-parse", "--verify", "HEAD^{commit}").decode().strip()
    except subprocess.CalledProcessError as error:
        raise RuntimeError("copy Git state lost HEAD during dependency preparation") from error
    enforce = (header.get("copy_hygiene") or {}).get("mode") == "enforce"
    if head != request["commit"] or (enforce and git("status", "--porcelain", "-z")):
        raise RuntimeError("copy Git state changed during dependency preparation")


def pinned_copy_git(header):
    request = header.get("commit_git") or {}
    name = header.get("wt_name")
    return request.get("pinned") is True and overlay_copy_name(name) and name == "ovl-" + header.get("job_id", "")


def pinned_comparisons(request):
    comparisons = dict(request.get("comparison_bases", {}))
    if "refs/remotes/origin/main" in request.get("refs", {}):
        comparisons["refs/remotes/origin/main"] = request["bases"]
    return comparisons


def verify_pinned_git(git, request):
    for name, expected in pinned_comparisons(request).items():
        if git("rev-parse", "--verify", name + "^{commit}").decode().strip() != request["refs"][name]:
            raise RuntimeError("pinned Git %s verification failed" % name.removeprefix("refs/remotes/"))
        try:
            bases = git("merge-base", "--all", "HEAD", name).decode().split()
        except subprocess.CalledProcessError as error:
            if error.returncode != 1:
                raise
            bases = []
        if sorted(bases) != expected:
            raise RuntimeError("pinned Git merge base differs from the caller for " + name)


def prepare_commit_git(wt, header):
    """Validate the private HEAD and index before replacing the copy's Git state."""
    request = header.get("commit_git")
    if not request:
        return
    started = time.monotonic()
    sha = request.get("commit", "")
    if not isinstance(sha, str) or not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError("invalid job Git commit")
    pinned, history = pinned_copy_git(header), request.get("job_history")
    if request.get("pinned") and not pinned:
        raise RuntimeError("pinned Git state requires a per-job copy")
    mirror, job = None, header["job_id"]
    if not re.fullmatch(r"[A-Za-z0-9._-]+", job):
        raise ValueError("unsafe Git metadata job id")
    ref = "refs/heavy-jobs/" + job
    refs = request.get("refs", {})
    if not isinstance(refs, dict) or len(refs) > 1024:
        raise ValueError("invalid job Git refs")
    for name, oid in refs.items():
        if not isinstance(name, str) or not name.startswith("refs/remotes/origin/") or not re.fullmatch(r"[0-9a-f]{40}", str(oid)):
            raise ValueError("unsafe job Git ref")
    if history is not None:
        if (not isinstance(history, dict) or pinned or refs or request.get("snapshot")
                or not isinstance(history.get("pack"), bool) or not (history["pack"] or request.get("mirror"))
                or "base" not in history
                or history["base"] is not None and not re.fullmatch(r"[0-9a-f]{40}", str(history["base"]))
                or not isinstance(history.get("shallow"), list)
                or any(not re.fullmatch(r"[0-9a-f]{40}", str(oid)) for oid in history["shallow"])):
            raise ValueError("invalid default job Git history")
    comparisons = {}
    if pinned:
        if not isinstance(request.get("comparison_bases", {}), dict):
            raise ValueError("invalid pinned Git comparisons")
        comparisons = pinned_comparisons(request)
        if comparisons.keys() - refs.keys():
            raise ValueError("missing pinned Git comparison ref")
        for values in [request.get("shallow"), request.get("bases"), *comparisons.values()]:
            if not isinstance(values, list) or any(
                    not isinstance(oid, str) or not re.fullmatch(r"[0-9a-f]{40}", oid) for oid in values):
                raise ValueError("invalid pinned Git object IDs")
    if (history is None and not comparisons) or "mirror" in request:
        mirror = git_seed_mirror_from_state(dict(sha=sha, mirror=request.get("mirror")))
        if not os.path.isdir(mirror) or not rr_inside(os.path.realpath(os.path.join(BASE, "mirrors")), os.path.realpath(mirror)):
            raise RuntimeError("commit Git state unavailable: host mirror missing or outside router mirrors")
    pins, omitted = [], []
    stage = copy_meta(wt, "git-state-next")
    backup = copy_meta(wt, "git-state-previous")
    rr_remove_path(stage)
    rr_remove_path(backup)
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull, GIT_TERMINAL_PROMPT="0")
    def git(*args, **kwargs):
        return subprocess.run(["git", "-c", "core.excludesFile=" + os.devnull,
                               "--git-dir=" + stage, "--work-tree=" + wt] + list(args),
                              env=env, check=True, capture_output=True, timeout=60, **kwargs).stdout
    with (open(mirror + ".lock", "a") if mirror else nullcontext()) as lock:
        if lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            if mirror:
                git_seed_run(mirror, ["cat-file", "-e", sha + "^{commit}"], timeout=10)
                git_seed_run(mirror, ["update-ref", ref, sha], timeout=10)
                pins.append(ref)
                if history is None:
                    entries = git_seed_run(mirror, ["ls-tree", "-r", "-t", "-z", sha], timeout=60).stdout
                    objects = {entry.split(b"\t", 1)[0].split()[2].decode("ascii") for entry in entries.split(b"\0")
                               if entry and not entry.startswith(b"160000 ")}
                    missing_objects = git_seed_missing(mirror, sorted(objects))
                    if missing_objects:
                        raise RuntimeError("commit Git state unavailable: host mirror lacks %d tree/blob objects" % len(missing_objects))
            subprocess.run(["git", "init", "--bare", "-q", stage], env=env, check=True, capture_output=True, timeout=10)
            if mirror:
                with open(os.path.join(stage, "objects", "info", "alternates"), "w") as stream:
                    stream.write(os.path.join(os.path.realpath(mirror), "objects") + "\n")
            with open(os.path.join(stage, "HEAD"), "w") as stream:
                stream.write(sha + "\n")
            git("config", "core.bare", "false")
            boundaries = (history["shallow"] if history is not None else
                          request["shallow"] if pinned else copy_shallow_boundaries(mirror, sha))
            if boundaries:
                with open(os.path.join(stage, "shallow"), "w") as stream:
                    stream.write("\n".join(boundaries) + "\n")
            if pinned or history is not None and history["pack"]:
                pack = copy_meta(wt, "git-history.pack" if pinned else "git-history-%s.pack" % job)
                with os.fdopen(os.open(pack, os.O_RDONLY | os.O_NOFOLLOW), "rb") as source:
                    git("index-pack", "--stdin", stdin=source)
                os.unlink(pack)
            git("read-tree", sha)
            other_oids = {oid for name, oid in refs.items() if name not in comparisons}
            missing = set(git_seed_missing(mirror, sorted(other_oids))) if mirror and other_oids else other_oids
            for name, oid in sorted(refs.items()):
                if name in comparisons:
                    git("update-ref", name, oid)
                    continue
                if oid in missing:
                    omitted.append(name)
                    continue  # Objects absent from a snapshot mirror cannot be invented.
                pin = ref + "-ref-" + hashlib.sha256(name.encode()).hexdigest()[:12]
                git_seed_run(mirror, ["update-ref", pin, oid], timeout=10)
                pins.append(pin)
                git("update-ref", name, oid)
            if pinned:
                verify_pinned_git(git, request)
            if history is not None and history.get("base"):
                base = history["base"]
                git("cat-file", "-e", base + "^{tree}")
                if git("merge-base", "HEAD", base).decode().strip() != base:
                    raise RuntimeError("commit Git state does not contain the candidate merge base")
            tracked = git("ls-files", "-z").split(b"\0")
            # Keep absent snapshot paths sparse and check materialized inputs.
            if request.get("snapshot"):
                files = copy_manifest(wt)
                absent = [p for p in tracked if p and os.fsdecode(p) not in files]
                for p in absent:
                    rel = os.fsdecode(p)
                    if not copy_rel_ok(rel) or os.path.lexists(copy_path(wt, rel)):
                        raise RuntimeError("commit Git state has an undeclared tracked snapshot path: " + rel)
                if absent:
                    git("update-index", "--skip-worktree", "-z", "--stdin", input=b"\0".join(absent) + b"\0")
            excludes = copy_generated_paths(wt, header, copy_manifest(wt), include_planned=True) - {".git"}
            excludes.update(item["path"] for item in (header.get("remote_ref") or {}).get("inputs", []))
            if request.get("snapshot"):
                excludes.add(".heavy-seed.json")
            with open(os.path.join(stage, "info", "exclude"), "w") as stream:
                for rel in sorted(excludes):
                    if not copy_rel_ok(rel):
                        raise ValueError("unsafe commit Git exclusion")
                    stream.write("/" + re.sub(r"([\\*?\[\]#! ])", r"\\\1", rel) + "\n")
            required = (header.get("copy_hygiene") or {}).get("git_state") == "required"
            if history is None or required:
                subprocess.run(["git", "--git-dir=" + stage, "--work-tree=" + wt, "update-index", "-q", "--refresh"],
                               env=env, capture_output=True, timeout=60, check=False)
                status = git("status", "--porcelain=v1", "-z", "--untracked-files=all", "--ignore-submodules=none")
                if status and (not pinned or required):
                    names = [os.fsdecode(p) for p in status.split(b"\0") if p][:10]
                    raise RuntimeError("commit Git state dirty before execution; input differs from commit or has strays: " + repr(names))
            if git("rev-parse", "HEAD").decode().strip() != sha or git("log", "-1", "--format=%H").decode().strip() != sha:
                raise RuntimeError("commit Git state HEAD verification failed")
            old = copy_path(wt, ".git")
            if os.path.lexists(old):
                os.rename(old, backup)
            try:
                os.rename(stage, old)
            except BaseException:
                if os.path.lexists(backup):
                    os.rename(backup, old)
                raise
            mark_owned_git(wt)
            if pins:
                with open(copy_meta(wt, "git-job.json"), "w") as stream:
                    json.dump(dict(mirror=os.path.basename(mirror), sha=sha, ref=ref, pins=pins, job=job), stream)
            rr_remove_path(backup)
        except BaseException as error:
            for pin in pins:
                git_seed_run(mirror, ["update-ref", "-d", pin], timeout=10)
            if isinstance(error, (RuntimeError, subprocess.CalledProcessError)) and not str(error).startswith("commit Git state"):
                detail = (error.stderr or b"").decode(errors="replace") if isinstance(error, subprocess.CalledProcessError) else str(error)
                source = "host mirror" if mirror else "private history pack"
                raise RuntimeError("commit Git state unavailable from " + source + ": " + detail[-300:]) from error
            raise
    report = dict(job=job, commit=sha, mode="default" if history is not None else "required",
                  seconds=round(time.monotonic() - started, 4),
                  snapshot=bool(request.get("snapshot")), tracked_paths=len([p for p in tracked if p]),
                  copied_refs=len(refs) - len(omitted), omitted_refs=omitted)
    if history is not None:
        report["base"] = history["base"]
    with open(os.path.join(BASE, "results", job + ".git-state.json"), "w") as stream:
        json.dump(report, stream)
    return report


def verify_commit_git(wt, header):
    if not header.get("commit_git"):
        return
    # Validate the index tree too: an install hook must not stage a fixture.
    def git(*args):
        return subprocess.run(["git", "-c", "core.excludesFile=" + os.devnull, "-C", wt] + list(args),
                              check=True, capture_output=True, timeout=60).stdout
    request = header["commit_git"]
    sha = request["commit"]
    pinned = pinned_copy_git(header)
    strict = (not (pinned or "job_history" in request)
              or (header.get("copy_hygiene") or {}).get("git_state") == "required")
    if (git("rev-parse", "HEAD").decode().strip() != sha
            or git("write-tree").strip() != git("rev-parse", sha + "^{tree}").strip()
            or strict and git("status", "--porcelain=v1", "-z", "--untracked-files=all", "--ignore-submodules=none")):
        raise RuntimeError("commit Git state changed during dependency preparation; command not started")
    if pinned:
        verify_pinned_git(git, request)
    if base := (request.get("job_history") or {}).get("base"):
        if git("merge-base", "HEAD", base).decode().strip() != base:
            raise RuntimeError("commit Git merge base changed during dependency preparation")


def apply_manifest(wt, manifest, git_index_synced=False, commit_git=False):
    meta = os.path.join(wt, ".heavy")
    if os.path.islink(meta):
        raise ValueError("symlink at sync metadata directory")
    os.makedirs(meta, exist_ok=True)
    mf = os.path.join(meta, "manifest")

    def decode(body):
        if body.startswith("{"):
            return json.loads(body)
        return {"files": [x for x in body.split("\0") if x], "gitlinks": {}}

    current = decode(manifest)
    previous = {"files": []}
    if os.path.exists(mf):
        with open(mf, "rb") as stream:
            previous = decode(stream.read().decode("utf-8", "surrogateescape"))
    new = {rel.rstrip("/") for rel in current["files"]}
    old = {rel.rstrip("/") for rel in previous["files"]}
    new_parents = {rel[:i] for rel in new for i, char in enumerate(rel) if char == "/"}

    def path(rel, repair_parents=False):
        parts = rel.split("/")
        if not rel or rel.startswith("/") or any(part in ("", ".", "..", ".git") for part in parts) or parts[0] == ".heavy":
            raise ValueError("unsafe manifest path: %r" % rel)
        for i in range(1, len(parts)):
            parent = os.path.join(wt, *parts[:i])
            if os.path.islink(parent) or (os.path.lexists(parent) and not os.path.isdir(parent)):
                if not repair_parents:
                    return None
                remove(parent)
            if repair_parents:
                os.makedirs(parent, exist_ok=True)
        return os.path.join(wt, rel)

    def remove(p):
        if os.path.islink(p) or not os.path.isdir(p):
            os.unlink(p)
        else:
            shutil.rmtree(p)

    removed = 0
    for rel in sorted(old - new, key=lambda x: (-x.count("/"), x)):
        if rel in new_parents:
            continue
        p = path(rel)
        if p and os.path.lexists(p):
            remove(p)
            removed += 1
            dd = os.path.dirname(p)
            while dd != wt and os.path.relpath(dd, wt) not in new:
                try:
                    os.rmdir(dd)
                except OSError:
                    break
                dd = os.path.dirname(dd)

    for rel, target in sorted(current.get("symlinks", {}).items(), key=lambda item: item[0].count("/")):
        p = path(rel, repair_parents=True)
        if os.path.islink(p) and os.readlink(p) == target:
            continue
        if os.path.lexists(p):
            remove(p)
        os.symlink(target, p)

    for rel, snapshot in sorted(current.get("gitlinks", {}).items(), key=lambda item: item[0].count("/")):
        p = path(rel, repair_parents=True)
        if os.path.lexists(p) and (os.path.islink(p) or not os.path.isdir(p)):
            remove(p)
        os.makedirs(p, exist_ok=True)
        if snapshot is None:
            for name in os.listdir(p):
                remove(os.path.join(p, name))
            continue
        gitdir = os.path.join(p, ".git")
        if os.path.lexists(gitdir):
            remove(gitdir)
        subprocess.run(["git", "init", "-q", p], check=True, capture_output=True)
        subprocess.run(["git", "-C", p, "index-pack", "--stdin"],
                       input=base64.b64decode(snapshot["pack"], validate=True), check=True, capture_output=True)
        head = snapshot["head"]
        if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", head):
            raise ValueError("invalid submodule HEAD")
        with open(os.path.join(gitdir, "shallow"), "w") as stream:
            stream.write(head + "\n")
        subprocess.run(["git", "-C", p, "update-ref", "HEAD", head], check=True, capture_output=True)
        subprocess.run(["git", "-C", p, "read-tree", "HEAD"], check=True, capture_output=True)
        mark_owned_git(wt, rel + "/.git")

    if not commit_git:
        if not os.path.isdir(os.path.join(wt, ".git")):
            subprocess.run(["git", "init", "-q", wt], capture_output=True)
            if os.path.isdir(os.path.join(wt, ".git")) and not os.path.islink(os.path.join(wt, ".git")):
                mark_owned_git(wt)
        if "symlink_index" in current and not git_index_synced:
            for rel in previous.get("symlink_index", {}).keys() - current["symlink_index"].keys():
                path(rel)
                subprocess.run(["git", "-C", wt, "update-index", "--force-remove", "--", rel],
                               check=True, capture_output=True)
            for rel, blob in current["symlink_index"].items():
                path(rel)
                oid = subprocess.run(["git", "-C", wt, "hash-object", "-w", "--stdin"],
                                     input=base64.b64decode(blob, validate=True), check=True,
                                     capture_output=True).stdout.decode().strip()
                subprocess.run(["git", "-C", wt, "update-index", "--add", "--cacheinfo", "120000", oid, rel],
                               check=True, capture_output=True)
    tmp = mf + ".tmp"
    with open(tmp, "wb") as stream:
        stream.write(json.dumps(current, ensure_ascii=True).encode("utf-8"))
    os.replace(tmp, mf)
    if removed:
        log("removed %d entries deleted from the worktree" % removed)


def worker_cpus(header):
    slot = header.get("cpus", "")
    if "cpu_grant" not in header:
        return str(slot)
    return str(max(1, min(int(slot), int(header["cpu_grant"]))))


def inject_workers(argv, cwd, n, shell):
    """Cap vitest's worker pool to the job's cpu slot (CLI --maxWorkers beats the config's maxTestWorkers())."""
    if shell or n <= 0 or any("maxWorkers" in a for a in argv) or not argv:
        return argv
    a0 = os.path.basename(argv[0])
    if a0 == "npx":
        tools = [a for a in argv[1:] if not a.startswith("-")]
        if tools and tools[0].split("@")[0] == "vitest" and not any(a in ("--watch", "-w") for a in argv):
            return argv + ["--maxWorkers=%d" % n]
        return argv
    if a0 != "npm":
        return argv
    i, target = 1, None
    while i < len(argv) and argv[i].startswith("-"):
        if argv[i] in ("-w", "--workspace", "--prefix", "-C") and i + 1 < len(argv):
            target = argv[i + 1]; i += 2; continue
        i += 1
    if i >= len(argv):
        return argv
    if argv[i] in ("test", "t", "tst"):
        script = "test"
    elif argv[i] in ("run", "run-script") and i + 1 < len(argv):
        script = argv[i + 1]
    else:
        return argv
    try:
        pj = json.load(open(os.path.join(cwd, target or ".", "package.json")))
        body = pj.get("scripts", {}).get(script, "")
    except Exception:
        return argv
    if body.strip().startswith("vitest") and "--watch" not in body and "&&" not in body:
        return argv + ([] if "--" in argv else ["--"]) + ["--maxWorkers=%d" % n]
    return argv


def detached_dir(job):
    storage_path(job)
    return os.path.join(BASE, "jobs", job + ".remote")


def external_or_locked(members, commands):
    """Treat unknown process or lock state as active."""
    if not members:
        return True
    pids = ",".join(str(pid) for pid in members)
    try:
        result = subprocess.run(["/bin/ps", "-p", pids, "-o", "pid=,comm="],
                                capture_output=True, text=True, timeout=5, check=True)
        rows = [line.strip().split(None, 1) for line in result.stdout.splitlines()]
        if len(rows) != len(members) or any(len(row) != 2 for row in rows):
            return True
        names = [os.path.basename(row[1]).lower() for row in rows]
        if any(name in commands or name.startswith("com.docker.") for name in names):
            return True
        files = subprocess.run([LSOF, "-n", "-P", "-F", "n", "-p", pids],
                               capture_output=True, text=True, timeout=10, check=True).stdout
        for row in files.splitlines():
            if not row.startswith("n/"):
                continue
            path = row[1:]
            if os.path.basename(path) != "lock" and not path.endswith(".lock"):
                continue
            try:
                with open(path, "rb") as stream:
                    try:
                        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        return True
                    finally:
                        fcntl.flock(stream, fcntl.LOCK_UN)
            except OSError:
                return True
    except (OSError, ValueError, subprocess.SubprocessError):
        return True
    return False


def mac_job_free_bytes():
    try:
        return available_storage_bytes()
    except OSError:
        return None


def mac_disk_phase_usage(storage, before_execution):
    before_copy = (storage or {}).get("disk_free_at_reserve_bytes")
    if before_execution is None or type(before_copy) is not int:
        return None
    after_execution = mac_job_free_bytes()
    if after_execution is None:
        return None
    # These are signed volume deltas. Other writers can affect them.
    return {"source": "statvfs_volume", "copy_in_net_bytes": before_copy - before_execution,
            "execution_net_bytes": before_execution - after_execution}


def positive_mac_disk_allowance(request):
    value = request.get("mac_disk_allowance_gib")
    if type(value) in (int, float) and math.isfinite(value) and value >= 1:
        return value
    return None


def mac_job_write_limit(header):
    budget = STORAGE_PRESSURE_POLICY.get("storage_budget") or {}
    if LINUX or not budget or not header.get("owned_storage"):
        return None
    selected = positive_mac_disk_allowance(header)
    if selected is not None:
        return int(selected * 2**30)
    limit = float(budget.get("job_write_gib") or 5)
    if header.get("queue_lane") == "release" or header.get("proof_pulls"):
        limit = max(limit, float(header.get("disk_need_gb") or 0))
    return int(limit * 2**30)


def check_mac_job_growth(baseline, limit):
    free = mac_job_free_bytes()
    if free is None:
        return None
    growth = baseline - free
    floor = float(STORAGE_PRESSURE_POLICY["floor_gb"]) * 1e9
    if growth <= limit or free >= floor:
        return None
    # A volume delta contains concurrent writes. Allow at most one protection action
    # per interval on the host, and recheck free space while holding the lease.
    try:
        with open(os.path.join(BASE, "tmp", ".mac-disk-protection.lock"), "a+") as lease:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            lease.seek(0)
            if time.time() - float(lease.read() or 0) < 15:
                return None
            free = mac_job_free_bytes()
            if free is None or free >= floor or baseline - free <= limit:
                return None
            lease.seek(0)
            lease.truncate()
            lease.write(str(time.time()))
            return {"growth_bytes": baseline - free, "limit_bytes": limit, "source": "volume_floor"}
    except (OSError, ValueError):
        return None


def watch_mac_job_growth(process, done, baseline, limit, breach, interval=15):
    while not done.wait(interval):
        over = check_mac_job_growth(baseline, limit)
        if over:
            if process.poll() is None:
                breach.update(over)
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            return


def watch_activity(process, done, peak, job, settings, interval=5, renice_s=1800, warn_s=1200, grace_s=20):
    directory = detached_dir(job)
    output = os.path.join(directory, "log")
    started = last_active = time.monotonic()
    last_size = os.path.getsize(output)
    warned = reported = False
    reniced = set()
    while not done.wait(interval):
        now = time.monotonic()
        with peak.lock:
            cpu = peak.current_cpu
            identities = dict(peak.descendants)
            identities[process.pid] = (process.pid, None)
            members = set(peak.members)
        if now - started >= renice_s:
            for pid in members:
                if pid in reniced:
                    continue
                identity = identities.get(pid)
                actual = process_footprint(pid)
                if not identity or not actual or (pid != process.pid and actual[0] != identity):
                    continue
                try:
                    old = os.getpriority(os.PRIO_PROCESS, pid)
                    if old < 15:
                        os.setpriority(os.PRIO_PROCESS, pid, 15)
                        with open(os.path.join(BASE, "renice.log"), "a") as stream:
                            stream.write(json.dumps({"job": job, "pid": pid, "old_nice": old, "nice": 15,
                                                     "reason": "30-minute routed job", "ts": time.time()}) + "\n")
                    reniced.add(pid)
                except (OSError, PermissionError):
                    pass
        try:
            size = os.path.getsize(output)
        except OSError:
            last_active = now
            continue
        if cpu is None or cpu >= 0.01 or size != last_size:
            last_active, warned, reported = now, False, False
        last_size = size
        if settings.get("mode") not in ("log", "enforce"):
            continue
        idle = now - last_active
        if idle >= warn_s and external_or_locked(members, settings.get("external_commands", [])):
            last_active, warned, reported = now, False, False
            continue
        if idle >= warn_s and not warned:
            with open(os.path.join(directory, "hung-warning"), "w") as stream:
                json.dump({"idle_s": round(idle)}, stream)
            warned = True
        if idle < settings.get("idle_minutes", 30) * 60:
            continue
        if reported:
            continue
        event = {"reason": "no output and CPU below 1%", "idle_s": round(idle),
                 "cpu_cores": cpu, "output_bytes": size, "mode": settings["mode"],
                 "action": "would-stop hung" if settings["mode"] == "log" else "hung"}
        with open(os.path.join(directory, "hung-event"), "w") as stream:
            json.dump(event, stream)
        reported = True
        if settings["mode"] == "log":
            continue
        try:
            os.killpg(process.pid, signal.SIGTERM)
            done.wait(grace_s)
            os.killpg(process.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        return


PROOF_CHUNK_BYTES = 4 * 1024 * 1024
PROOF_LIST_LIMIT = 10000


def proof_path(value):
    if not isinstance(value, str) or "\x00" in value or value.startswith("/"):
        raise ValueError("invalid proof path")
    parts = [part for part in value.split("/") if part not in ("", ".")]
    if any(part == ".." for part in parts):
        raise ValueError("invalid proof path")
    return "/".join(parts)


def proof_version(st):
    return [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]


def proof_open(root, relative, directory=False):
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    dir_flags = flags | os.O_DIRECTORY
    parts = relative.split("/") if relative else []
    fd = os.open(root, dir_flags)
    try:
        for index, part in enumerate(parts):
            next_fd = os.open(part, dir_flags if index < len(parts) - 1 or directory else flags, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        result, fd = fd, None
        return result
    finally:
        if fd is not None:
            os.close(fd)


def proof_context(directory):
    with open(os.path.join(directory, "input"), "rb") as source:
        header = json.loads(source.readline())
    name = header["wt_name"]
    if not isinstance(name, str) or not name or name in (".", "..") or "/" in name or "\x00" in name:
        raise ValueError("invalid worktree")
    paths = header.get("proof_pulls") or []
    if not isinstance(paths, list):
        raise ValueError("invalid proof paths")
    return os.path.join(BASE, "wt", name), [proof_path(path) for path in paths]


def proof_list(directory):
    root, pulls = proof_context(directory)
    found, found_dirs = {}, set()
    missing_pulls, fallback = [], []
    complete, visited = True, 0

    def add_file(relative, st):
        nonlocal complete
        if relative not in found:
            if len(found) >= PROOF_LIST_LIMIT:
                complete = False
                return
            found[relative] = {"path": relative, "size": st.st_size, "version": proof_version(st)}

    def walk(relative, depth=0):
        nonlocal complete, visited
        visited += 1
        if depth > 64 or visited > PROOF_LIST_LIMIT:
            complete = False
            return True
        try:
            fd = proof_open(root, relative)
            try:
                st = os.fstat(fd)
                if stat.S_ISREG(st.st_mode):
                    add_file(relative, st)
                elif stat.S_ISDIR(st.st_mode):
                    if relative:
                        found_dirs.add(relative)
                    names = []
                    with os.scandir(fd) as entries:
                        for entry in entries:
                            if len(names) >= PROOF_LIST_LIMIT:
                                complete = False
                                break
                            names.append(entry.name)
                    for name in sorted(names):
                        if visited >= PROOF_LIST_LIMIT:
                            complete = False
                            break
                        if name in (".", ".."):
                            continue
                        child = relative + "/" + name if relative else name
                        try:
                            child_st = os.stat(name, dir_fd=fd, follow_symlinks=False)
                            if stat.S_ISDIR(child_st.st_mode) or stat.S_ISREG(child_st.st_mode):
                                walk(child, depth + 1)
                            else:
                                fallback.append(child)
                        except FileNotFoundError:
                            continue
                        except OSError:
                            complete = False
                else:
                    complete = False
            finally:
                os.close(fd)
        except FileNotFoundError:
            return False
        except OSError:
            complete = False
        return True

    for pull in pulls:
        if not walk(pull):
            missing_pulls.append(pull or ".")
    return {"files": sorted(found.values(), key=lambda entry: entry["path"]), "complete": complete,
            "missing_pulls": missing_pulls, "fallback": fallback, "directories": sorted(found_dirs)}


def proof_read(directory, request):
    root, pulls = proof_context(directory)
    path = proof_path(request.get("path"))
    if not path or not any(not pull or path == pull or path.startswith(pull + "/") for pull in pulls):
        raise ValueError("proof path not allowed")
    offset, length = request.get("offset"), request.get("length")
    if type(offset) is not int or type(length) is not int or offset < 0 or not 0 < length <= PROOF_CHUNK_BYTES:
        raise ValueError("invalid proof range")
    fd = proof_open(root, path)
    try:
        before = os.fstat(fd)
        version = proof_version(before)
        if not stat.S_ISREG(before.st_mode) or version != request.get("version") or offset > before.st_size:
            raise ValueError("proof changed")
        data = os.pread(fd, min(length, before.st_size - offset), offset)
        if proof_version(os.fstat(fd)) != version:
            raise ValueError("proof changed")
    finally:
        os.close(fd)
    return {"path": path, "version": version, "offset": offset, "next_offset": offset + len(data),
            "size": before.st_size, "data": base64.b64encode(data).decode("ascii"),
            "sha256": hashlib.sha256(data).hexdigest()}


@contextmanager
def collection_read(job, name, allow_running=False):
    with copy_reservation_lock(name, shared=True) as copy_lock, storage_lock(job, shared=True, wait_s=5) as lease_lock:
        fds = (copy_lock.fileno(), lease_lock.fileno())
        with open(storage_path(job)) as source:
            record = json.load(source)
            if record.get("job") != job or record.get("wt_name") != name:
                raise ValueError("copy output ownership changed")
            if allow_running and record.get("state") == "running":
                yield fds
                return
            if not pending_copy_blocks_reserve(record, time.time(), source.fileno(), detached_dir):
                raise ValueError("copy output claim closed")
        directory = detached_dir(job)
        os.makedirs(directory, mode=0o700, exist_ok=True)
        lease = os.path.join(directory, "lease")
        touch(lease)
        try:
            yield fds
        finally:
            touch(lease)


RSYNC_SENDER_ARGS = ("--server", "--sender")


def cmd_pull_rsync():
    job, name, *argv = sys.argv[2:]
    if tuple(argv[:2]) != RSYNC_SENDER_ARGS:
        raise ValueError("expected rsync sender")
    with collection_read(job, name) as locks:
        sys.exit(subprocess.run(["rsync", *argv], pass_fds=locks).returncode)


def cmd_detached():
    ensure_dirs()
    print(json.dumps(held_reply(json.load(sys.stdin), detached_reply, detached_dir, BASE)))


def cmd_detached_stream():
    ensure_dirs()
    for line in sys.stdin:
        print(json.dumps(held_reply(json.loads(line), detached_reply, detached_dir, BASE)), flush=True)


def cmd_proof_stream():
    ensure_dirs()
    stream_proofs(detached_reply)


def detached_reply(request):
    job = request.get("job") or request["header"]["job_id"]
    directory = detached_dir(job)
    if request.get("action") in ("nested-request", "nested-input", "nested-event"):
        try:
            result = nested_remote(directory, request)
        except (OSError, ValueError, TypeError, KeyError) as error:
            result = {"error": str(error)[:300]}
        return result
    if request.get("action") in ("proof_list", "proof_read"):
        try:
            root, _ = proof_context(directory)
            with collection_read(job, os.path.basename(root), allow_running=True):
                return proof_list(directory) if request["action"] == "proof_list" else proof_read(directory, request)
        except (OSError, ValueError, TypeError, KeyError):
            return {"error": "proof_unavailable"}
    os.makedirs(directory, mode=0o700, exist_ok=True)
    with open(os.path.join(directory, "lock"), "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        pidfile, exitfile, lease = [os.path.join(directory, name) for name in ("pid", "exit", "lease")]
        if request["action"] == "start" and not os.path.exists(pidfile) and not os.path.exists(exitfile):
            if not renew_command_lease(storage_path(job), lease, storage_lock(job, shared=True, wait_s=5), (None, "reserved")):
                return dict(state="missing")
            header, manifest = dict(request["header"], detached=True), base64.b64decode(request["manifest"])
            if len(manifest) != header["manifest_len"]:
                raise ValueError("manifest length mismatch")
            env, flags = header.pop("env", {}), os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
            with os.fdopen(os.open(os.path.join(directory, "input"), flags, 0o600), "wb") as stream:
                os.fchmod(stream.fileno(), 0o600); stream.write(json.dumps(header).encode() + b"\n" + manifest)
            with open(os.path.join(directory, "log"), "ab", buffering=0) as log_stream:
                supervisor = subprocess.Popen([sys.executable, os.path.abspath(__file__), "supervise", job, str(lock.fileno())],
                                              stdin=subprocess.PIPE, stdout=log_stream, stderr=subprocess.STDOUT,
                                              start_new_session=True, pass_fds=(lock.fileno(),))
            with suppress(BrokenPipeError), supervisor.stdin:
                supervisor.stdin.write(json.dumps(env).encode())
            return dict(state="starting")
        cancelling = request["action"] == "cancel"
        alive = supervisor_alive(directory)
        cancel_file = os.path.join(directory, "cancel")
        if cancelling and not os.path.exists(exitfile):
            open(cancel_file, "a").close()
        if os.path.exists(exitfile):
            state = dict(state="finished", exit=int(open(exitfile).read()))
            try:
                with open(os.path.join(directory, "dependency-timing.json")) as stream:
                    state["dependency_timing"] = json.load(stream)
            except (OSError, ValueError):
                pass
            if cancelling:
                state["cancel_requested"] = os.path.exists(cancel_file)
        elif alive:
            renew_command_lease(storage_path(job), lease, storage_lock(job, shared=True, wait_s=5),
                                () if cancelling else (None, "reserved", "running"))
            state = dict(state="running")
        else:
            state = dict(state="missing")
        if state["state"] == "missing" and request["action"] == "cancel":
            try:
                with open(storage_path(job)) as source:
                    owner = json.load(source)
                if owner.get("job") != job or not owner.get("root"):
                    raise ValueError("job ownership unavailable")
                runner_pid = owner.get("runner_pid")
                if not isinstance(runner_pid, int) or runner_pid <= 1:
                    raise ValueError("runner identity unavailable")
                try:
                    os.kill(runner_pid, 0)
                except ProcessLookupError:
                    pass
                else:
                    raise ValueError("runner still active; wait for cancellation")
                contained = JobScope.recorded(directory).end(lambda: job_contain(
                    job, roots=[owner["root"]], pgid=owner.get("pgid"), why="missing supervisor cancellation",
                    since=owner.get("pgid_at", 0)))
                if not contained.get("error") and not contained.get("left"):
                    state = dict(state="finished", exit=255, cancellation_confirmed=True)
            except (OSError, ValueError, TypeError):
                pass  # Unknown ownership or process state keeps retries blocked.
        state.update(end_facts(directory, state["state"]))
        try:
            with open(os.path.join(directory, "phase")) as phase_file:
                state["phase"] = phase_file.read().strip()
        except OSError:
            pass
        timing = command_timing_sample(command_timing_path(BASE, job, True), finished=state["state"] == "finished")
        if timing is not None:
            state["command_timing"] = timing
        offset = int(request.get("offset", 0))
        output_start = offset
        try:
            with open(os.path.join(directory, "log"), "rb") as stream:
                stream.seek(offset)
                output = stream.read(256 * 1024)
                offset = stream.tell()
                more = bool(stream.read(1))
        except FileNotFoundError:
            output, more = b"", False
        state.update(output=base64.b64encode(output).decode("ascii"), offset=offset, more=more,
                     output_start=output_start, output_sha256=hashlib.sha256(output).hexdigest(), platform=sys.platform)
        if state["state"] == "running":
            pending = nested_active(directory)
            if pending:
                state["nested_heavy"] = pending
        for filename, key in (("hung-warning", "hung_warning"), ("hung-event", "hung_event"),
                              ("gate-start-load", "gate_start_load")):
            try:
                with open(os.path.join(directory, filename)) as stream:
                    state[key] = json.load(stream)
            except (OSError, ValueError):
                pass
        try:        # item 9: the caller records the host load of the attempt (an overload is infra)
            state.update(host_load1=round(os.getloadavg()[0], 2), host_ncpu=os.cpu_count())
        except (OSError, AttributeError):
            pass
        return state


def cmd_supervise():
    """Run the job's runner. The -e values come on stdin and reach the runner through a pipe, never a file."""
    env, job, directory, lock = json.loads(sys.stdin.buffer.read()), sys.argv[2], detached_dir(sys.argv[2]), int(sys.argv[3])
    alive = hold_supervisor(directory)
    with open(os.path.join(directory, "pid"), "w") as stream:
        stream.write(str(os.getpid()))
    os.close(lock)
    try:
        with open(os.path.join(directory, "input"), "rb") as stream:
            header, body = json.loads(stream.readline()), stream.read()
        child = subprocess.Popen([sys.executable, os.path.abspath(__file__), "run"], stdin=subprocess.PIPE, start_new_session=True)
        child.communicate(json.dumps(dict(header, env=env)).encode() + b"\n" + body)
        rc = child.returncode
        runner_ended(directory, child.pid, rc)
        rc = 128 - rc if rc < 0 else rc
    except Exception:
        import traceback; traceback.print_exc()
        rc = 255
    with open(os.path.join(directory, "exit.new"), "w") as stream:
        stream.write(str(rc))
    os.replace(os.path.join(directory, "exit.new"), os.path.join(directory, "exit"))


def cmd_run():
    context = {}
    try:
        return run_job(context)
    except Exception as error:
        job, where = context.get("job"), ""
        if job and os.path.isdir(detached_dir(job)):
            if not context.get("command_started"):
                runner_failed(detached_dir(job))
            where = os.path.join(detached_dir(job), "runner-error")
            with open(where, "w") as stream:
                traceback.print_exc(file=stream)
            where = " (traceback: %s)" % where
        when = "after your command started" if context.get("command_started") else "here, not your tests"
        log("Heavy failed %s: %s: %s%s" % (when, type(error).__name__, error, where))
        sys.exit(1)
    finally:
        if timing := context.get("command_timing"):
            timing.finish()
        wt = context.get("wt")
        lock = context.get("copy_lock")
        if wt and lock:
            try:
                for cleanup in (cleanup_job_inputs, cleanup_copy_runtime, finish_copy_git):
                    try:
                        cleanup(wt, context.get("header", {}))
                    except Exception as error:
                        log("copy end cleanup deferred to next job: %s" % error)
            finally:
                lock.close()
        temporary = context.get("temporary")
        if temporary:
            temporary.cleanup()
        storage = context.get("storage")
        if storage:
            storage_lease = context.get("storage_lease")
            if storage_lease:
                storage_lease.close()
            if storage.get("state") == "running":
                finish_storage(storage)
            if not LINUX and storage.get("state") == "finished" and storage.get("private_npm"):
                try:
                    with storage_lock(storage["job"]):
                        remove_private_mac_npm(storage)
                except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
                    log("private npm cleanup deferred: %s" % error)
            if not copy_collection_pending(storage):
                overlay_release_for_record(storage, "job finished")


def run_job(context):
    ensure_dirs()
    stdin = sys.stdin.buffer
    header = json.loads(stdin.readline().decode())
    def refuse_start(services_started):
        cleanup = (lambda: docker_job_cleanup(job, env)) if services_started and LINUX and (header.get("docker_job") or header.get("services")) else None
        refuse_gate_start(job, rjson, detached_dir(job) if header.get("detached") else None,
                          os.path.join(BASE, "results"), log, cleanup)
    gate = RemoteGateStart(header, lambda: gate_start_sample(host_cores), refuse_start)
    apply_copy_hygiene_policy(header)
    manifest = stdin.read(header["manifest_len"]).decode("utf-8", "surrogateescape") if header["manifest_len"] else ""
    job = context["job"] = header["job_id"]
    timing = context["command_timing"] = RunnerCommandClock(BASE, header)
    if header.get("detached"):
        with open(os.path.join(detached_dir(job), "phase"), "w") as phase_file:
            phase_file.write("preparation")
    global HOSTLABEL
    HOSTLABEL = header.get("host_name", HOSTLABEL)
    wt = os.path.join(BASE, "wt", header["wt_name"])
    if (not re.fullmatch(r"[A-Za-z0-9._-]+", header["wt_name"]) or header["wt_name"].startswith(".")
            or os.path.islink(wt) or os.path.islink(os.path.join(wt, ".heavy"))):
        raise ValueError("unsafe job copy")
    cwd = os.path.normpath(os.path.join(wt, header["rel_cwd"]))
    os.makedirs(wt, exist_ok=True)

    rjson = os.path.join(BASE, "running", job + ".json")
    started_at = time.time()

    def register(pid, t):
        record = {"job": job, "pid": pid, "cmd": " ".join(header["argv"])[:300], "worktree": header.get("worktree"),
                   "class": header.get("class"), "start": t, "started_at": started_at, "wt_name": header["wt_name"], "storage_base_dir": BASE, "cpus": header.get("cpus", 2),
                   "suite": header.get("suite"), "preland": bool(header.get("preland")),
                   "queue_lane": header.get("queue_lane"), "disk_need_gb": header.get("disk_need_gb"),
                   "reservation_cpus": header.get("reservation_cpus"),
                   "peak_reservation_cpus": header.get("peak_reservation_cpus"),
                   "mem_ask_gb": header.get("mem_ask_gb"),              # heavy's memory ask
                   "mem_fp_gb": header.get("mem_fp_gb"),                # its footprint ask (asks line)
                   "reservation_floor_cpus": header.get("reservation_floor_cpus", 0.5),
                   "reservation_mem_gb": header.get("reservation_mem_gb"),
                   "mem_reservation_source": header.get("mem_reservation_source"),
                   "history_peak_mem_gb": header.get("history_peak_mem_gb"),
                   "weight": header.get("weight", 1),
                   "resource_kind": header.get("resource_kind"), "task": header.get("task"),
                   "cache_policy": 1 if header.get("owned_storage") else 0,
                   "phase": "prepare" if pid == os.getpid() else "run"}
        if "cpu_family_p90" in header:
            record["cpu_family_p90"] = header["cpu_family_p90"]
        if "mem_peak_s" in header:
            record["mem_peak_s"] = header["mem_peak_s"]
        write_record(rjson, record)

    with copy_reservation_lock(header["wt_name"], shared=True):
        register(os.getpid(), started_at)
    if os.path.exists(os.path.join(BASE, "preland-renice-state.json")):
        preland_renice()
    storage = begin_storage(header) if header.get("owned_storage") else None
    context["storage"] = storage
    if storage:
        storage_lease = open(storage_path(job) + ".lock", "a")
        context["storage_lease"] = storage_lease
        fcntl.flock(storage_lease, fcntl.LOCK_SH)
    contain = job_containment_rule(header)["enabled"]
    scope = JobScope(job, contain, detached_dir(job) if header.get("detached") else None)

    def contain_roots():
        return [storage["root"]] if storage and storage.get("root") else []
    child = {"p": None}
    child_lock = threading.Lock()
    hb = header.get("heartbeat_s")
    def watchdog():
        # stdin stays open for the lifetime of the local `heavy`; EOF means it went away.
        # With heartbeats (a byte every hb s), 30s of silence also counts as gone (link dropped without a FIN).
        fd = stdin.fileno()
        expired = False
        try:
            while True:
                if header.get("detached"):
                    expired = lease_or_cancel(detached_dir(job), header.get("lease_s", 1260))
                    break
                if hb:
                    r, _, _ = select.select([fd], [], [], max(30, hb * 6))
                    if not r:
                        log("no heartbeat from the Pro for %ds; treating it as disconnected" % max(30, hb * 6))
                        break
                if not os.read(fd, 65536):
                    break
        except Exception:
            pass
        with child_lock:
            p = child["p"]
            if expired:
                log("client lease expired; killing job %s" % job)
                try:
                    if p is None:
                        os.unlink(rjson)
                    if contain and p is not None:
                        scope.end(lambda: job_contain(job, wt, contain_roots(), why="lease expired", pgid=p.pid,
                                                      copy_taken=child.get("copy_taken")))
                    os.killpg(p.pid if p is not None else os.getpgrp(), signal.SIGKILL)
                except ProcessLookupError:
                    pass
                return
        if p is not None and p.returncode is None:
            log("client disconnected; terminating job %s" % job)
            scope.cancelled()
            try:
                os.killpg(p.pid, signal.SIGTERM)
                for _ in range(50):
                    if p.returncode is not None:
                        return
                    time.sleep(0.1)
                os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            if contain:
                scope.end(lambda: job_contain(job, wt, contain_roots(), why="client gone or cancelled", pgid=p.pid,
                                              copy_taken=child.get("copy_taken")))
        elif p is None:
            scope.cancelled()
            try:
                os.unlink(rjson)
            except OSError:
                pass
            os._exit(130)
    threading.Thread(target=watchdog, daemon=True).start()

    env = {k: os.environ[k] for k in ("HOME", "USER", "LOGNAME", "TMPDIR", "SHELL") if k in os.environ}
    env["LANG"] = "en_US.UTF-8"
    env.update(header.get("env", {}), SHLVL="1")    # SHLVL 1: Bash sources no ~/.bashrc and keeps the runner's PATH
    if storage:
        cache_leases = lease_caches(storage, env)
    env["PATH"] = header.get("sys_path") or SYS_PATH
    pwcache = playwright_cache()
    if LINUX:     # browsers and the npm cache stay under the host's base (one folder to move away)
        env.setdefault("PLAYWRIGHT_BROWSERS_PATH", pwcache)
        env.setdefault("npm_config_cache", os.path.join(BASE, "npm-cache"))
    for k, sp in header.get("env_paths", {}).items():
        if LINUX and k in BROWSER_EXECUTABLE_ENV and sp["type"] != "wt":
            continue    # older callers translated executable paths into scratch or foreign cache paths
        if sp["type"] == "wt":
            env[k] = os.path.join(wt, sp["rel"])
        elif sp["type"] == "pwcache":
            env[k] = os.path.join(pwcache, sp["suffix"]) if sp["suffix"] else pwcache
        elif sp["type"] == "scratch":
            pth = os.path.join(BASE, "jobs", job, "m", sp["key"])
            os.makedirs(os.path.dirname(pth) if sp.get("is_file") else pth, exist_ok=True)
            env[k] = pth
    linux_browser = LINUX and (header.get("class") == "browser" or any(
        key in env or key in header.get("env_paths", {}) for key in BROWSER_EXECUTABLE_ENV))
    if linux_browser:
        for key in BROWSER_EXECUTABLE_ENV:
            if not linux_browser_path(env.get(key)):
                env.pop(key, None)
    gh_config = os.path.join(BASE, "jobs", job, "gh-config")
    os.makedirs(gh_config, mode=0o700, exist_ok=True)
    env["GH_CONFIG_DIR"] = gh_config
    env["GIT_TERMINAL_PROMPT"] = "0"
    if HOSTLABEL in SITE["sharp_bundled_libvips_hosts"] and not env.get("SHARP_FORCE_GLOBAL_LIBVIPS"):
        env.setdefault("SHARP_IGNORE_GLOBAL_LIBVIPS", "1")
    env.update({"HUSKY": "0", "HEAVY_JOB": job,
                "HEAVY_HOST": HOSTLABEL, "npm_config_update_notifier": "false", "PLAYWRIGHT_SKIP_BROWSER_GC": "1"})
    if not env.get("HEAVY_PORT_BASE"):
        ports = job_port_range()
        if ports:
            env["HEAVY_PORT_BASE"], env["HEAVY_PORT_COUNT"] = str(ports[0]), str(ports[1])
    if header.get("pro_browser"):
        pro_browser_env(env)
    # Retry transient npm resets with fewer sockets. Caller values still win.
    for k, v in (("npm_config_fetch_retries", "5"), ("npm_config_fetch_retry_mintimeout", "20000"),
                 ("npm_config_fetch_retry_maxtimeout", "120000"), ("npm_config_maxsockets", "8")):
        env.setdefault(k, v)
    # The runner owns the job temp path.
    if not storage:
        context["temporary"] = begin_job_temp(job)
    set_job_temp(env, storage, context.get("temporary"))
    if storage:
        env["npm_config_cache"] = env["NPM_CONFIG_CACHE"] = os.path.join(storage["private_npm"]["path"], "npm")
        env["NODE_COMPILE_CACHE"] = os.path.join(storage["root"], "caches", "node")

    prep_t0 = time.time()
    os.makedirs(os.path.join(wt, ".heavy"), exist_ok=True)
    try:   # cleanup metadata: which caller worktree this copy mirrors, and when it was last used
        open(os.path.join(wt, ".heavy", "source"), "w").write(header.get("worktree") or "")
        if header.get("owner_host"):   # the caller host whose worktree this is (cleanup judges its own)
            open(os.path.join(wt, ".heavy", "owner_host"), "w").write(str(header["owner_host"]))
        touch(os.path.join(wt, ".heavy", "last_used"))
    except OSError:
        pass
    try:
        lf = acquire_copy_lock(wt, (header.get("copy_hygiene") or {}).get("mode") == "enforce", copy_busy_rule(header), job)
    except CopyBusy as error:
        log("%s; the command is not run" % error)
        open(os.path.join(BASE, "results", job), "w").write(str(COPY_BUSY_EXIT))
        if storage:
            finish_storage(storage)
        try:
            os.unlink(rjson)
        except OSError:
            pass
        sys.exit(COPY_BUSY_EXIT)
    copy_taken = record_copy_taken(wt)
    with child_lock:
        child["copy_taken"] = copy_taken
    context.update(wt=wt, copy_lock=lf, header=header)
    gate.before_prepare()
    git_refs = None
    try:
        finish_copy_git(wt)  # Retire the pin of a dead runner while this copy is idle.
        if "docker" in header.get("host_roles", []) and not header.get("services"):
            export_docker_env(env)
        if header["manifest_len"]:
            apply_manifest(wt, manifest, header.get("git_index_synced", False),
                           bool(header.get("commit_git")) or
                           (header.get("copy_hygiene") or {}).get("git_state") == "required")
        if storage:
            header["copy_cache_leases"] = [os.path.relpath(p, wt) for p in storage.get("cache_leases", [])
                                           if os.path.abspath(p).startswith(os.path.abspath(wt) + os.sep)]
        copy_hygiene(wt, header, manifest if header["manifest_len"] else None)
        if header.get("commit_git"):
            request = header["commit_git"]
            git_refs = request.get("refs") if pinned_copy_git(header) else None
            prepare_commit_git(wt, header)
            git_refs = None
            if "job_history" in request:
                env.setdefault("CI_HEAD_SHA", request["commit"])
                if base := request["job_history"]["base"]:
                    env.setdefault("CI_BASE_SHA", base)
        else:
            prepare_copy_git(wt, header)
        if ver := job_node_version(header, wt, cwd):
            nbin = ensure_node(ver, storage, cached_only=bool(header.get("node_requirement")))
            env["PATH"] = nbin + os.pathsep + env["PATH"]
            env.update(HEAVY_NODE=ver, HEAVY_NODE_BIN=nbin)
        bun_bin = job_bun_bin(wt, cwd)
        if bun_bin:
            env["PATH"] = bun_bin + os.pathsep + env["PATH"]
        dependency_timing = {"node": ver} if ver else {}     # with the setup phases: the release on PATH, for heavy's record
        try:
            with timing.phase("dependency_setup_s", dependency_timing):
                dirs = lock_dirs(wt, header.get("targets", [header["rel_cwd"]]), header.get("install_always", []),
                                 header.get("install_all"), header.get("install_also", {}))
                if ver and not header.get("no_install"):
                    try:
                        ensure_deps(wt, dirs, env, header.get("install_cmd", ["npm", "ci"]), header.get("post_install", {}), storage, header.get("seed_generated_dirs", []), dependency_timing)
                    except Exception as first:   # one retry: transient registry resets and cache-copy races under load
                        if header.get("single_attempt"):
                            raise
                        log("dependency setup failed (%s); retrying once in 20s" % first)
                        time.sleep(20)
                        ensure_deps(wt, dirs, env, header.get("install_cmd", ["npm", "ci"]), header.get("post_install", {}), storage, header.get("seed_generated_dirs", []), dependency_timing)
                else:
                    for rel in dirs:
                        run_post_install(os.path.join(wt, rel), rel, env, header.get("post_install", {}))
        finally:
            if header.get("detached"):
                write_dependency_timing(os.path.join(detached_dir(job), "dependency-timing.json"), dependency_timing, log)
        for rel in header.get("post_install", {}):
            if rel not in dirs and os.path.isdir(os.path.join(wt, rel, "node_modules")):
                run_post_install(os.path.join(wt, rel), rel, env, header.get("post_install", {}))
        chromium = None
        if ver and header.get("class") == "browser":
            chromium = ensure_playwright(wt, list(reversed(dirs)), env)
        with timing.phase("service_start_s"):
            if LINUX and (header.get("docker_job") or header.get("services")):
                docker_job_setup(job, env)
            redis_job_lock_fd = redis_job_lock(header.get("services", [])) if not LINUX else None
            ensure_services(header.get("services", []), header.get("services_cfg", {}), header.get("docker_start", []), env)
        if header.get("e2e"):
            apply_e2e(header["e2e"], env)
        if linux_browser:
            linux_browser_env(env, chromium)
            set_job_temp(env, storage, context.get("temporary"))
        git_refs = header["commit_git"].get("refs") if pinned_copy_git(header) else None
        verify_copy_git(wt, header)
        git_refs = None
        if header.get("detached"):
            nested_install(detached_dir(job), wt, env, header.get("nested_heavy") is True, os.path.abspath(__file__),
                           aliases=SITE["wrapper_aliases"])
    except Exception as e:
        detail = str(e)
        if isinstance(git_refs, dict) and git_refs:
            names = ", ".join(name.removeprefix("refs/remotes/") for name in git_refs)
            detail = "HEAVY_GIT_BASE_REFUSED: %s: %s" % (names, " ".join(detail.split())[-300:])
        log("prepare failed: %s" % detail)
        if LINUX and (header.get("docker_job") or header.get("services")):
            log("docker cleanup: %s" % json.dumps(docker_job_cleanup(job, env)))
        open(os.path.join(BASE, "results", job), "w").write("97")
        if storage:
            finish_storage(storage)
        try:
            os.unlink(rjson)
        except OSError:
            pass
        sys.exit(97)
    prep = time.time() - prep_t0
    if prep > 1:
        log("prepare took %.1fs" % prep)

    argv = inject_workers(header["argv"], cwd, int(header.get("cpus", 0)), header.get("shell"))
    if argv != header["argv"]:
        log("capped vitest workers: --maxWorkers=%s (job slot of %s cpus)" % (header.get("cpus"), header.get("cpus")))
    env["HEAVY_CPUS"] = worker_cpus(header)
    if header.get("shell"):
        argv = ["/bin/bash", "-c", argv[0]]
    if not os.path.isdir(cwd):
        log("cwd %s missing on mini" % header["rel_cwd"])
        sys.exit(96)
    remote_ref = header.get("remote_ref")
    if remote_ref:
        # --remote-ref inputs as they lie in the tree, after the install and before the command
        problem = rr_verify_inputs(wt, remote_ref.get("inputs"))
        if problem:
            log("HEAVY-REMOTE-REF-REFUSED reason=%s path=%s; the command is not run" % (problem[0], str(problem[1])[:200]))
            open(os.path.join(BASE, "results", job), "w").write("75")
            if storage:
                finish_storage(storage)
            try:
                os.unlink(rjson)
            except OSError:
                pass
            sys.exit(75)
    wait_execution_memory(header, LINUX, linux_memory, execution_memory_ready, log)
    write_limit = mac_job_write_limit(header)
    write_baseline = mac_job_free_bytes() if write_limit is not None and storage else None
    write_breach = {}
    t0 = time.time()
    usage0 = resource.getrusage(resource.RUSAGE_CHILDREN)
    started_monotonic = time.monotonic()
    nice = max(0, min(19, int(header.get("remote_nice", 0))))
    if nice:
        argv = ["/usr/bin/nice", "-n", str(nice)] + argv
    default_node_heap(env, budget_gib=header.get("node_heap_budget_gib"))
    with child_lock:
        directory = detached_dir(job) if header.get("detached") else None
        gate.before_command(directory)
        p = subprocess.Popen(scope.gate(argv), cwd=cwd, env=env, stdin=scope.stdin, start_new_session=True,
                             pass_fds=(() if redis_job_lock_fd is None else (redis_job_lock_fd,)))
        scope.adopt(p, env)
        child["p"] = p
        context["command_started"] = True
        timing.start()
        gate.after_command_start(directory)
    sampling_done = threading.Event()
    if storage:
        storage.update(pgid=p.pid, pgid_at=time.time())
        save_storage(storage)
    register(p.pid, t0)
    write_watcher = None
    if write_baseline is not None:
        write_watcher = threading.Thread(target=watch_mac_job_growth,
                                         args=(p, sampling_done, write_baseline, write_limit, write_breach),
                                         daemon=True)
        write_watcher.start()
    renice_done = threading.Event()
    renice_thread = None
    if header.get("preland"):
        owner_identity = process_footprint(os.getpid())
        if owner_identity:
            subprocess.Popen([sys.executable, os.path.abspath(__file__), "preland-guard",
                              str(os.getpid()), str(owner_identity[0][1])], stdin=subprocess.DEVNULL,
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
        def renice_loop():
            while not renice_done.is_set():
                preland_renice()
                renice_done.wait(3)
        renice_thread = threading.Thread(target=renice_loop, daemon=True)
        renice_thread.start()
    peak = JobPeaks(p.pid, started_monotonic, t0)
    peak.pids_file = job_pids_path(job) if contain else None
    def sample_peaks():
        while not sampling_done.is_set():
            peak.sample()
            sampling_done.wait(PEAK_SAMPLE_S)
    sampler = threading.Thread(target=sample_peaks, daemon=True)
    sampler.start()
    watcher = None
    if header.get("detached") and "hung_job" in header:
        settings = header["hung_job"]
        proof = settings.get("mode") == "log" and header.get("env", {}).get("COMPUTE_ROUTER_PROOF_TIMERS") == "1"
        options = {"interval": 1, "renice_s": 3, "warn_s": 3} if proof else {}
        if proof:
            settings = dict(settings, idle_minutes=0.1)
        watcher = threading.Thread(target=watch_activity,
                                   args=(p, sampling_done, peak, job, settings), kwargs=options, daemon=True)
        watcher.start()
    try:
        job_usage = peak.wait(p)
    finally:
        timing.finish()
        sampling_done.set()
        sampler.join()
        if write_watcher:
            write_watcher.join()
        if watcher:
            watcher.join()
        if renice_thread:
            renice_done.set()
            renice_thread.join()
            preland_renice(exclude=job)
        try:
            touch(os.path.join(wt, ".heavy", "last_used"))
        except OSError:
            pass
    rc = p.returncode
    if LINUX and (header.get("docker_job") or header.get("services")):
        log("docker cleanup: %s" % json.dumps(docker_job_cleanup(job, env)))
    hung = False
    if header.get("detached"):
        try:
            with open(os.path.join(detached_dir(job), "hung-event")) as stream:
                hung = json.load(stream).get("mode") == "enforce"
        except (OSError, ValueError):
            pass
    if rc < 0 or hung or (header.get("shell") and rc == 128 + signal.SIGALRM):
        peak.stop_descendants()
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    if contain:
        scope.end(lambda: job_contain(job, wt, contain_roots(), why="job end", recorded=peak.recorded, pgid=p.pid,
                                      copy_taken=copy_taken))
        finish_job_pids(job)
    wall = max(time.time() - t0, 0.001)
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu_seconds = max(0, usage.ru_utime + usage.ru_stime - usage0.ru_utime - usage0.ru_stime)
    resources = {"cpu": round(cpu_seconds / wall, 4), "cpu_seconds": round(cpu_seconds, 4),
                 "wall_s": round(wall, 4), "cpu_source": "rusage-children"}
    resources.update(peak.resources(job_usage))
    disk_phases = mac_disk_phase_usage(storage, write_baseline)
    if disk_phases is not None:
        resources["mac_disk_phase"] = disk_phases
    if write_breach:
        resources["mac_job_disk_growth"] = write_breach
        overlay_log(dict(event="job-write-limit", job=job, **write_breach))
        log("Mac volume crossed its disk floor while writing past the job allowance (%d bytes)" % write_breach["limit_bytes"])
    with open(os.path.join(BASE, "results", job + ".resources.json"), "w") as stream:
        json.dump(resources, stream)
    if write_breach:
        rc = 74
    elif hung:
        rc = 124
    elif rc < 0:
        rc = 128 - rc
    if header.get("pull_changed"):
        changed = []
        for d, dirs, fs in os.walk(wt):
            dirs[:] = [x for x in dirs if x not in ("node_modules", ".git", ".heavy")]
            for f in fs:
                fp = os.path.join(d, f)
                try:
                    st = os.lstat(fp)
                except OSError:
                    continue
                if st.st_mtime >= t0 - 1 and st.st_size < 50 * 1024 * 1024:
                    changed.append(os.path.relpath(fp, wt))
        changed_path = os.path.join(BASE, "results", job + ".changed")
        if len(changed) > 5000:
            with suppress(FileNotFoundError):
                os.unlink(changed_path)
            log("--pull-changed exceeds 5000 files. Use --pull with the output directory.")
        else:
            with open(changed_path, "wb") as stream:
                stream.write("\0".join(changed).encode("utf-8", "surrogateescape"))
    try:
        os.unlink(rjson)
    except OSError:
        pass
    open(os.path.join(BASE, "results", job), "w").write(str(rc))
    if storage:
        finish_storage(storage)
    sys.stdout.flush()
    sys.stderr.flush()
    sys.exit(rc)


def free_gb():
    st = os.statvfs(BASE)
    return st.f_bavail * st.f_frsize / 1e9


def du_gb(p):
    try:
        out = subprocess.run(["/usr/bin/du", "-sk", p], capture_output=True, text=True, timeout=300).stdout.split()
        return int(out[0]) / 1e6 if out else 0.0
    except Exception:
        return 0.0


def known_router_copy(wt):
    """Only regular runner markers identify a copy; linked metadata stays unknown."""
    if os.path.islink(wt):
        return False
    meta = os.path.join(wt, ".heavy")
    names = ("source", "last_used", "owner_host", "lock", "git-seed", "repo")
    return (not os.path.islink(meta) and os.path.isdir(meta)
            and not any(os.path.islink(os.path.join(meta, name)) for name in names)
            and any(os.path.isfile(os.path.join(meta, name)) for name in ("source", "last_used")))


def cleanup_last_used(wt):
    """Fresh files two levels inside a copy protect it even when job records are missing."""
    return max(last_used(wt), newest_mtime(wt, depth=2))


LSOF_CACHE_S = 3.0      # one user-wide lsof scan per host per 3 s, shared by all runners


def lsof_user_rows(max_age_s=None):
    """[(pid, path)] of this user's open files, cwd included (lsof -nP -a -u <uid> -Fpn), or None when the scan fails.
    One scan serves every runner on the host for LSOF_CACHE_S seconds (BASE/tmp/lsof-user.json, written under a lock):
    before, every runner waiting at "copy busy" ran its own full scan each second (100-200 % CPU each)."""
    max_age_s = LSOF_CACHE_S if max_age_s is None else max_age_s
    cache = os.path.join(BASE, "tmp", "lsof-user.json")
    if not (os.path.isdir(os.path.join(BASE, "wt")) and os.path.isdir(os.path.join(BASE, "tmp"))):
        max_age_s = 0       # not a runner base (heavy imports this file from its release folder): no shared file

    def fresh():
        try:
            if time.time() - os.path.getmtime(cache) < max_age_s:
                with open(cache) as stream:
                    return [tuple(row) for row in json.load(stream)]
        except (OSError, ValueError, TypeError):
            pass
        return None
    rows = fresh() if max_age_s > 0 else None
    if rows is not None:
        return rows
    if max_age_s <= 0:
        return lsof_scan()
    try:
        with open(cache + ".lock", "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)             # another runner's scan: wait for it and use its result
            rows = fresh()
            if rows is not None:
                return rows
            rows = lsof_scan()
            if rows is None:
                return None
            stage = cache + ".tmp-%d" % os.getpid()
            with open(stage, "w") as stream:
                json.dump(rows, stream)
            os.replace(stage, cache)
            return rows
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


def lsof_scan():
    """[(pid, path)] of this user's open files and cwds now, or None when lsof fails."""
    rows = lsof_scan_fds()
    return None if rows is None else [(pid, path) for pid, _, path in rows]


def lsof_scan_fds():
    """[(pid, fd, path)] of this user's open files and cwds now, or None when lsof fails."""
    try:
        result = subprocess.run([LSOF, "-nP", "-a", "-u", str(os.getuid()), "-Fpfn"], capture_output=True, text=True,
                                timeout=30)
    except (OSError, subprocess.SubprocessError):
        return None
    if result.returncode not in (0, 1) or (result.returncode and result.stderr.strip()):
        return None
    rows, pid, fd = [], None, ""
    for line in result.stdout.splitlines():
        if line.startswith("p"):
            pid = int(line[1:]) if line[1:].isdigit() else None
            fd = ""
        elif line.startswith("f"):
            fd = line[1:]
        elif line.startswith("n/") and pid:
            rows.append((pid, fd, line[1:]))
    return rows


def process_copy_paths(roots, exclude_pids=(), max_age_s=0):
    """Return router process paths only; never stat unrelated files or read file contents. max_age_s > 0 accepts the
    shared scan of the last max_age_s seconds (the polling waits); a decision to remove or end something scans anew."""
    allowed = {os.path.abspath(root) for root in roots} | {os.path.realpath(root) for root in roots}
    rows = lsof_user_rows(max_age_s)
    if rows is None:
        return None
    skip = set(exclude_pids)
    return [path for pid, path in rows if pid not in skip
            and any(path == root or path.startswith(root.rstrip("/") + "/") for root in allowed)]


def copy_has_process(wt, cwds=None):
    """Keep open copies and command paths even when the queue lost the client."""
    if cwds is None:
        cwds = process_copy_paths([wt])
    if cwds is None:
        return True
    path = os.path.realpath(wt)
    roots = {os.path.abspath(wt), path}
    if any(cwd == root or cwd.startswith(root + "/") for cwd in cwds for root in roots):
        return True
    # pgrep returns PIDs only. Do not read process environments or print command lines.
    pattern = "(" + "|".join(re.escape(p) for p in sorted({os.path.abspath(wt), path})) + ")(/|[[:space:]]|$)"
    try:
        result = subprocess.run(["/usr/bin/pgrep", "-u", str(os.getuid()), "-f", pattern],
                                capture_output=True, text=True, timeout=10)
        return result.returncode != 1 or bool(result.stdout.strip()) or bool(result.stderr.strip())
    except (OSError, subprocess.SubprocessError):
        return True


def copy_in_use(wt):
    """True if a job holds this copy's lock right now (flock, no waiting)."""
    lp = os.path.join(wt, ".heavy", "lock")
    return lease_held(lp)


# Process groups of ENDED jobs (a `node --test` run plus detached test servers, ppid 1, hours old) can keep shared
# --ref copies "busy": a copy
# with any process in it was added to `busy` before reap_orphans ran. Now (a) while a runner holds the copy's flock no
# other job can run in that copy (a runner holds it from preparation to job end), so a process that still uses the copy
# then belongs to an ended job: it is ended (after end_stale_after_s, and only processes at least min_age_s old);
# (b) the cleanup reaper does the same under a non-blocking flock; (c) "copy busy" has a bound: after max_wait_s the
# job stops with HEAVY_COPY_BUSY (exit COPY_BUSY_EXIT) instead of waiting without end, and at reservation a copy that
# stays busy after its stale holders are ended is refused with HEAVY_COPY_BUSY, so the caller takes a sibling copy before
# the sync (the existing enforce-mode path in heavy's storage_ready).
COPY_BUSY_DEFAULTS = {"end_stale_after_s": 10.0, "max_wait_s": 180.0, "min_age_s": 5.0}
COPY_BUSY_EXIT = 75
COPY_BUSY_LOG = os.path.join(BASE, "copy-busy.jsonl")


class CopyBusy(RuntimeError):
    pass


def copy_busy_rule(source=None):
    """routing.json copy_busy {end_stale_after_s, max_wait_s, min_age_s}, as heavy sends it in the header or the
    reservation request; a bad or missing value keeps the default. The switch is off unless the caller sends
    enabled true (behaviour behind a switch that is off; an older caller sends nothing)."""
    rule = dict(COPY_BUSY_DEFAULTS, enabled=False)
    given = (source or {}).get("copy_busy") if isinstance(source, dict) else None
    if isinstance(given, dict):
        for key in COPY_BUSY_DEFAULTS:
            value = given.get(key)
            if isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value <= 86400:
                rule[key] = float(value)
        rule["enabled"] = given.get("enabled") is True
    return rule


def process_rows():
    """{pid: (ppid, pgid, age_s, command)} of this user's processes, or None when ps fails. Command lines are kept
    only for the log (140 characters) and the runner/sshd exclusion; environments are never read."""
    me = os.getuid()
    try:
        out = subprocess.run(["/bin/ps", "-axww", "-o", "pid=,ppid=,pgid=,uid=,etime=,command="], capture_output=True,
                             encoding="utf-8", errors="replace", timeout=30)
    except (OSError, subprocess.SubprocessError):
        return None
    if out.returncode != 0:
        return None
    rows = {}
    for line in out.stdout.splitlines():
        m = re.match(r"\s*(\d+)\s+(\d+)\s+(\d+)\s+(\d+)\s+(\S+)\s+(.*)", line)
        if m and int(m.group(4)) == me:
            try:
                rows[int(m.group(1))] = (int(m.group(2)), int(m.group(3)), _etime_s(m.group(5)), m.group(6))
            except ValueError:
                pass
    return rows


def copy_holders(wt):
    """{pid: [(fd, path)]} of this user's processes that use the copy: an open file, cwd, or executable inside it
    (lsof -Fpfn), or the copy's path on the command line (pgrep; fd/path "<argv>"). None when either scan fails."""
    roots = {os.path.abspath(wt), os.path.realpath(wt)}

    def inside(path):
        return any(path == root or path.startswith(root.rstrip("/") + "/") for root in roots)
    try:
        rows = lsof_scan_fds()           # a decision to end processes: a fresh scan with fd types
        if rows is None:
            return None
        pattern = "(" + "|".join(re.escape(p) for p in sorted(roots)) + ")(/|[[:space:]]|$)"
        found = subprocess.run(["/usr/bin/pgrep", "-u", str(os.getuid()), "-f", pattern], capture_output=True,
                               text=True, timeout=10)
        if found.returncode not in (0, 1) or found.stderr.strip():
            return None
    except (OSError, subprocess.SubprocessError):
        return None
    holders = {}
    for pid, fd, path in rows:
        if inside(path):
            holders.setdefault(pid, []).append((fd, path))
    for word in found.stdout.split():
        if word.isdigit():
            holders.setdefault(int(word), []).append(("<argv>", "<argv>"))
    return holders


def copy_reserved_by(name, exclude_job=None, max_age_s=3600):
    """Other jobs whose owner record reserves this copy and has no runner yet (state "reserved": the caller syncs into
    the copy now, without the copy's flock), at most max_age_s old. A "running" record is not listed: its runner
    holds the flock while it uses the copy, so under the flock such a job only waits."""
    out = []
    try:
        entries = list(os.scandir(os.path.join(BASE, "owners")))
    except OSError:
        return out
    now = time.time()
    for entry in entries:
        if not entry.name.endswith(".json") or not entry.is_file(follow_symlinks=False):
            continue
        try:
            with open(entry.path) as stream:
                record = json.load(stream)
            age = now - entry.stat(follow_symlinks=False).st_mtime
        except (OSError, ValueError):
            continue
        if (isinstance(record, dict) and record.get("wt_name") == name and record.get("job") != exclude_job
                and record.get("state") == "reserved" and age < max_age_s):
            out.append(record.get("job"))
    return sorted(out)


def stale_copy_holders(wt, rule=None, holders=None, rows=None, job=None, copy_taken=None):
    """Sort the processes that use a copy. Call ONLY while this process holds the copy's flock (or proved it free with a
    non-blocking flock): then no runner prepares or runs a job in this copy, so a process that still uses it was left
    by an ended job. -> {"stale": {pid: why}, "waiters": [..], "kept": {pid: why}, "spared": {pid: why}} or None when a
    scan fails. Never stale: this process and its parents, other runners (cr_remote.py) and sshd, a process whose only
    path in the copy is its lock file (a job waiting for the copy), a process in the process group of a running job's
    command, a holder spared by spared_copy_holder_reason (started > 60 s before the copy was taken and holds only open
    file descriptors in the copy), and a process younger than min_age_s."""
    rule = rule or copy_busy_rule()
    holders = copy_holders(wt) if holders is None else holders
    rows = process_rows() if rows is None else rows
    if holders is None or rows is None:
        return None
    syncing = copy_reserved_by(os.path.basename(wt), job)
    lock_paths = {os.path.abspath(copy_meta(wt, "lock")), os.path.realpath(copy_meta(wt, "lock"))}
    mine, pid = set(), os.getpid()
    while pid and pid not in mine:
        mine.add(pid)
        pid = rows.get(pid, (0,))[0]
    groups = set()
    for running in running_jobs(prune=False):
        if running.get("phase") == "run":
            try:
                groups.add(int(running["pid"]))
            except (KeyError, TypeError, ValueError):
                pass
    taken = copy_taken_at(wt) if copy_taken is None else _valid_stamp(copy_taken)
    now, mono_now = time.time(), time.monotonic()
    out = {"stale": {}, "waiters": [], "kept": {}, "spared": {}}
    for pid, raw_paths in sorted(holders.items()):
        if pid in mine:
            continue
        if pid not in rows:
            continue                                   # ended between the two scans
        entries = _holder_entries(raw_paths)
        paths = [path for _, path in entries]
        _, pgid, age, cmd = rows[pid]
        if all(path in lock_paths for path in paths):
            out["waiters"].append(pid)
        elif "cr_remote.py" in cmd or cmd.startswith("sshd"):
            out["kept"][pid] = "runner"
        elif re.match(r"(\S*/)?rsync\b", cmd):
            out["kept"][pid] = "sync"
        elif syncing:
            out["kept"][pid] = "copy reserved by job %s (sync before its runner)" % syncing[0]
        elif pgid in groups or pid in groups:
            out["kept"][pid] = "running job group"
        elif (spared_why := spared_copy_holder_reason(wt, age, entries, cmd=cmd, taken_at=taken,
                                                      now=now, mono_now=mono_now)):
            out["kept"][pid] = spared_why
            out["spared"][pid] = spared_why
        elif age < rule["min_age_s"]:
            out["kept"][pid] = "younger than %d s" % rule["min_age_s"]
        else:
            out["stale"][pid] = "uses copy %s, no job runs there (%s)" % (os.path.basename(wt), paths[0])
    return out


def end_process_trees(roots, rows, term_wait_s=3.0):
    """SIGTERM each root and its descendants (by ppid), SIGKILL what is left after term_wait_s. -> pids still alive."""
    victims = list(tree_of(roots, rows, {os.getpid()}))
    for sig in (signal.SIGTERM, signal.SIGKILL):
        for pid in victims:
            try:
                os.kill(pid, sig)
            except OSError:
                pass
        deadline = time.time() + (term_wait_s if sig == signal.SIGTERM else 2.0)
        while time.time() < deadline and any(pid_alive(pid) for pid in victims):
            time.sleep(0.1)
        victims = [pid for pid in victims if pid_alive(pid)]
        if not victims:
            break
    return victims


def end_stale_copy_holders(wt, rule=None, job=None, where="copy busy", dry=False, log_spared=True):
    """End the stale holders of a copy (see stale_copy_holders; the caller holds the copy's flock) and log them to
    copy-busy.jsonl. -> [{pid, procs, age_s, why, cmd}] (empty when there was nothing to end)."""
    rule = rule or copy_busy_rule()
    rows = process_rows()
    sorted_ = stale_copy_holders(wt, rule, rows=rows, job=job)
    if not sorted_:
        return []
    spared_list = [{"pid": pid, "age_s": rows[pid][2], "why": why, "cmd": rows[pid][3][:140]}
                   for pid, why in sorted((sorted_.get("spared") or {}).items()) if pid in rows]
    if spared_list and log_spared:
        contain_record({"job": job, "where": where, "dry": dry, "ended": 0, "how": "spared",
                        "copy": os.path.basename(wt), "processes": [], "spared": spared_list[:40], "left": []})
        log("%s: spared %d pre-copy open-fd holder(s) of copy %s: %s" % (
            where, len(spared_list), os.path.basename(wt),
            ", ".join("%d (%s)" % (e["pid"], e["cmd"][:60]) for e in spared_list[:8])))
    if not sorted_["stale"]:
        return []
    ended = [{"pid": pid, "age_s": rows[pid][2], "why": why, "cmd": rows[pid][3][:140]}
             for pid, why in sorted_["stale"].items()]
    left = [] if dry else end_process_trees(list(sorted_["stale"]), rows)
    record = {"ts": time.time(), "host": HOSTLABEL, "copy": os.path.basename(wt), "job": job, "where": where,
              "dry": dry, "ended": ended, "left": left}
    try:
        with open(COPY_BUSY_LOG, "a") as stream:
            stream.write(json.dumps(record) + "\n")
    except OSError:
        pass
    log("%s: %s %d process(es) of ended jobs in copy %s: %s%s" % (
        where, "would end" if dry else "ended", len(ended), os.path.basename(wt),
        ", ".join("%d (%s, %d s)" % (e["pid"], e["cmd"][:60], e["age_s"]) for e in ended),
        "; still alive: %s" % left if left else ""))
    return ended


LEGACY_OWNER = SITE["legacy_caller"]   # a copy with no owner tag was made by the first caller


def copy_owner(wt):
    """The caller host that owns a copy (.heavy/owner_host), or LEGACY_OWNER for a copy with no tag."""
    try:
        return open(os.path.join(wt, ".heavy", "owner_host")).read().strip() or LEGACY_OWNER
    except OSError:
        return LEGACY_OWNER


def last_used(wt):
    ts = []
    for n in ("last_used", "lock", "source"):
        try:
            ts.append(os.path.getmtime(os.path.join(wt, ".heavy", n)))
        except OSError:
            pass
    if not ts:
        ts.append(os.path.getmtime(wt))
    return max(ts)


def copy_owner_receipts(max_age_s=None, base=None):
    cutoff = time.time() - max_age_s if max_age_s is not None else None
    try:
        ents = os.scandir(os.path.join(base or BASE, "owners"))
    except FileNotFoundError:
        return
    with ents:
        for e in ents:
            if not e.name.endswith(".json"):
                continue
            try:
                if not e.is_file(follow_symlinks=False):
                    raise ValueError("owner record is not a regular file: %s" % e.path)
                if cutoff is not None and e.stat().st_mtime < cutoff:
                    continue
                fd = os.open(e.path, os.O_RDONLY | os.O_NOFOLLOW)
                with os.fdopen(fd) as stream:
                    rec = json.load(stream)
                if base is not None and (not isinstance(rec, dict) or rec.get("job") != e.name[:-5]):
                    raise ValueError("owner record identity mismatch: %s" % e.name)
            except FileNotFoundError:
                continue
            yield rec


def claimed_copies(max_age_s=None):
    """Read reserved/running copy claims, including old reservations when max_age_s is None."""
    return {rec["wt_name"] for rec in copy_owner_receipts(max_age_s)
            if rec.get("wt_name") and (rec.get("state") in ("reserved", "running")
                                      or copy_collection_pending(rec))}


def copy_claimed(name, max_age_s=None):
    """True if a job has reserved or is running in copy wt/<name> right now. Cleanup decides
    "not busy" minutes before it deletes (du of every candidate first), while a new job can reserve the same copy,
    rsync into it and start in it; owners/<job>.json (written by `storage reserve` before the sync) closes that gap.
    Reserved and running records stay protective regardless of age; maintenance retires abandoned records."""
    if name in {j.get("wt_name") for j in running_jobs(prune=False)}:
        return True
    return name in claimed_copies(max_age_s)


def contains_mount(path):
    """Fail closed when a tree contains a mount, including Linux same-device bind mounts."""
    target = os.path.realpath(path).rstrip("/")
    if LINUX:
        with open("/proc/self/mountinfo") as stream:
            mounts = [line.split(" - ", 1)[0].split()[4] for line in stream]
        mounts = [re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), item) for item in mounts]
    else:
        result = subprocess.run(["/sbin/mount"], capture_output=True, text=True, timeout=30, check=True)
        mounts = []
        for line in result.stdout.splitlines():
            if " on " not in line or " (" not in line:
                raise ValueError("cannot parse mount table")
            mounts.append(line.split(" on ", 1)[1].rsplit(" (", 1)[0])
    return any(mount == target or mount.startswith(target + "/") for mount in mounts)


def rm_tree(p, min_idle_s=0, claims_snapshot=None, prerequisite=None, cache_scan_started=None, ended_before=None):
    if contains_mount(p):
        raise RuntimeError("refusing to remove a tree containing a mount")
    if os.path.dirname(os.path.abspath(p)) == os.path.join(BASE, "wt"):
        with copy_reservation_lock(os.path.basename(p)):
            if ended_before is not None:
                name = os.path.basename(p)
                records = mac_copy_owners({name}).get(name, [])
                finished = mac_copy_activity(records, time.time())
                if (finished is None or max(finished, cleanup_last_used(p)) > ended_before
                        or not known_router_copy(p) or copy_in_use(p) or copy_has_process(p)):
                    raise RuntimeError("copy no longer eligible for warm cleanup")
                for record in records:
                    if record.get("state") == "running" or copy_collection_pending(record):
                        close_abandoned_claim(record)
            trash = _rm_tree_locked(p, min_idle_s, claims_snapshot, prerequisite, purge=False)
        subprocess.run(RM_TREE + [trash], check=True)
        return
    if cache_scan_started is not None:
        return remove_idle_dependency_cache(p, cache_scan_started)
    return _rm_tree_locked(p, min_idle_s, claims_snapshot, prerequisite)


def dependency_cache_entry(name):
    return re.fullmatch(r"[0-9a-f]{20}", name) is not None


def remove_idle_dependency_cache(path, scan_started):
    directory = os.path.join(BASE, "nmcache")
    match = re.fullmatch(r"([0-9a-f]{20})(?:\.tmp(?:-old)?-(\d+))?", os.path.basename(path))
    if (not match or os.path.dirname(os.path.abspath(path)) != directory or os.path.islink(path)
            or not LINUX and os.path.islink(directory)):
        raise RuntimeError("unknown dependency cache path")
    lock_path = os.path.join(directory, ".%s.lock" % match[1])
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        marker = os.path.join(path, ".last_used")
        recent = os.lstat(path).st_mtime > scan_started or (os.path.exists(marker) and os.stat(marker).st_mtime > scan_started)
        if recent or (match[2] and pid_alive(int(match[2]))) or lower_in_use(path) or copy_has_process(path):
            raise RuntimeError("dependency cache used during cleanup; kept")
        return _rm_tree_locked(path)


def _rm_tree_locked(p, min_idle_s=0, claims_snapshot=None, prerequisite=None, purge=True):
    lease = None
    trash = os.path.join(BASE, "tmp", "trash-%s-%d" % (os.path.basename(p), os.getpid()))
    try:
        if os.path.dirname(os.path.abspath(p)) == os.path.join(BASE, "wt"):
            min_idle_s = max(1800, float(min_idle_s))  # Older callers cannot disable the freshness guard.
            if not known_router_copy(p):
                raise RuntimeError("unknown wt folder; retained for report")
            if copy_has_process(p):
                raise RuntimeError("copy has a live process or process scan unavailable; kept")
            # Re-check right before the rename and hold the
            # copy's flock across it, so a copy a job just reserved/synced/started in is never moved out from under it.
            lp = os.path.join(p, ".heavy", "lock")
            if os.path.exists(lp):
                lease = open(lp, "a")
                try:
                    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError:
                    raise RuntimeError("copy %s busy at delete time (flock held); kept" % os.path.basename(p))
            name = os.path.basename(p)
            if ((claims_snapshot is not None and name in claims_snapshot)
                    or copy_claimed(name, max_age_s=7200 if claims_snapshot is not None else None)):
                raise RuntimeError("copy %s claimed by a job at delete time; kept" % os.path.basename(p))
            if min_idle_s and time.time() - cleanup_last_used(p) < min_idle_s:
                raise RuntimeError("copy %s recently used at delete time; kept" % os.path.basename(p))
        if prerequisite and not os.path.exists(passwd_expanduser(prerequisite)):
            raise RuntimeError("required snapshot is absent")
        if contains_mount(p):
            raise RuntimeError("refusing to remove a tree containing a mount")
        os.rename(p, trash)          # atomic: a job never sees a half-deleted copy
    finally:
        if lease:
            lease.close()
    if purge:
        subprocess.run(RM_TREE + [trash], check=True)
    return trash


def cache_last_used(path):
    """The newer mtime of a dependency cache and its .last_used marker; links are not followed."""
    marker = os.path.join(path, ".last_used")
    return max(os.lstat(path).st_mtime, os.lstat(marker).st_mtime if os.path.lexists(marker) else 0)


def nm_hashes_in_use(excluded=(), owned_only=False, links=False):
    """The lock hashes the node_modules of each copy use; links=True also reads a linked copy's target."""
    used = set()
    for wt in glob.glob(os.path.join(BASE, "wt", "*")):
        name = os.path.basename(wt)
        if (os.path.islink(wt) and not links or name in excluded
                or (owned_only and not (overlay_copy_name(name) or known_router_copy(wt)))):
            continue
        for root, dirs, files in os.walk(wt):
            if "node_modules" in dirs:
                try:
                    used.add(open(os.path.join(root, "node_modules", ".heavy-hash")).read().strip())
                except OSError:
                    pass
                dirs.remove("node_modules")
            dirs[:] = [d for d in dirs if d not in (".git", ".heavy", "dist", ".wrangler")]
    return used


def _etime_s(e):
    d, _, hms = e.rpartition("-")
    parts = [int(x) for x in hms.split(":")]
    while len(parts) < 3:
        parts.insert(0, 0)
    return (int(d) if d else 0) * 86400 + parts[0] * 3600 + parts[1] * 60 + parts[2]


ROOT_RX = re.compile(r"^" + LEGACY_JOB_ROOT_PREFIX + r"([A-Za-z0-9_-]+)$")
LINUX_ROOT_RX = re.compile(r"^" + LINUX_JOB_ROOT_PREFIX + r"(\d{14}-[0-9a-f]{4})$")
SHORT_ROOT_RX = re.compile(r"^" + SHORT_JOB_ROOT_PREFIX + r"[0-9a-f]{8}$")


def short_root_job(root):
    """The job id that a cj- root holds in its owner file, or None."""
    try:
        fd = os.open(os.path.join(root, JOB_ROOT_OWNER), os.O_RDONLY | os.O_NOFOLLOW)
        with os.fdopen(fd) as stream:
            job = stream.read(64).strip()
    except OSError:
        return None
    return job if re.fullmatch(r"\d{14}-[0-9a-f]{4}", job) and short_job_root_name(job) == os.path.basename(root) else None


def newest_mtime(path, depth=2):
    """The newest mtime of path and its entries down to depth levels (bounded: a root can hold 20,000 files)."""
    newest = os.lstat(path).st_mtime
    if depth <= 0:
        return newest
    try:
        with os.scandir(path) as entries:
            for entry in entries:
                try:
                    st = entry.stat(follow_symlinks=False)
                except OSError:
                    continue
                newest = max(newest, st.st_mtime)
                if entry.is_dir(follow_symlinks=False):
                    newest = max(newest, newest_mtime(entry.path, depth - 1))
    except OSError:
        pass
    return newest


def process_cwds():
    """The cwd of each process of this user (lsof), or None when lsof fails (then nothing is reaped)."""
    try:
        result = subprocess.run([LSOF, "-a", "-u", str(os.getuid()), "-d", "cwd", "-Fn"], capture_output=True, text=True,
                                timeout=30)
        if result.returncode not in (0, 1) or (result.returncode and result.stderr.strip()):
            return None
        out = result.stdout
    except (OSError, subprocess.SubprocessError):
        return None
    return [line[1:] for line in out.splitlines() if line.startswith("n")]


def reap_old_job_folders(max_age_s, dry=False, now=None, cwds=None):
    """Expire old router job folders only when ownership, leases and process cwd permit it."""
    now = time.time() if now is None else now
    if cwds is None:
        cwds = process_cwds()
    if cwds is None:
        return {"deleted": [], "errors": ["process cwd scan unavailable"]}
    entries = []
    for path in glob.glob(os.path.join(BASE, "jobs", "*")):
        match = re.fullmatch(r"(\d{14}-[0-9a-f]{4})(?:\.remote)?", os.path.basename(path))
        entries.extend(scanned(path, os.path.basename(path), match[1]) if match else [])
    owners = {}

    def keep(entry):
        if entry.job in {j.get("job") for j in running_jobs(prune=False)}:
            return "skip"
        owners[entry.job] = owner = idle_owner(entry.job, now, lambda state: state not in (
            "reserved", "running", "retiring", "purging"), hold_copy=True)
        return "skip" if owner is None or owner and now - float(owner.get("finished_at") or 0) < max_age_s else "go"

    def remove(one):
        rm_tree(one.found.path)
        owner = owners[one.found.job]
        if owner and copy_collection_pending(owner):
            owner["copy_outputs_pending"] = False
            save_storage(owner)

    swept = reap(entries, Rules(JOB_FOLDER, max_age_s, remove, keep=keep, lock=lambda entry: storage_lock(entry.job),
                                busy=lambda entry: cwd_inside(entry.path, cwds)),
                 reap_probes(), dry=dry, now=now)
    return {"deleted": swept.rows("results age"), "errors": swept.errors}


def removed_owner_has_artifacts(job, owner):
    if owner.get("state") != "removed":
        return True
    paths = [*job_roots(job), detached_dir(job), *[
        os.path.join(BASE, parent, name) for parent, name in (
            ("jobs", job), ("job-caches", job), ("results", job), ("results", job + ".changed"),
            *(("results", job + suffix) for suffix in MAC_RESULT_SUFFIXES),
            ("wt", "ovl-" + job), ("ovl", "ovl-" + job))
    ], owner.get("trash"), owner.get("deleting_root"),
             (owner.get("short_tmp") or {}).get("path"), (owner.get("short_tmp") or {}).get("trash")]
    return any(path and os.path.lexists(path) for path in paths)


def reap_mac_job_artifacts(rule, live, dry=False, now=None):
    """Bound each sweep and reclaim only runner-named disposable artifacts."""
    now = time.time() if now is None else now
    out = {"removed": {}, "bytes": 0, "errors": []}
    for pattern, hours, target in MAC_ARTIFACTS:
        root = os.path.join(BASE, target.kind)
        if os.path.islink(root) or not os.path.isdir(root):
            continue
        opened = process_copy_paths([root], max_age_s=0)
        if opened is None:
            out["errors"].append(target.kind + ": open-file scan unavailable")
            continue
        swept = reap_mac_artifact_dir(root, target, float(rule[hours]) * 3600 if hours else 86400, live,
                                      {path[len(root) + 1:].split("/", 1)[0] for path in opened if path.startswith(root + "/")},
                                      pattern, out, dry, now)
        if swept.removed:
            out["removed"][target.kind] = len(swept.removed)
            out["bytes"] += sum(one.size or 0 for one in swept.removed)
        out["errors"].extend(swept.errors[:max(0, 20 - len(out["errors"]))])
    return out


def reap_mac_artifact_dir(root, target, max_age, live, busy, pattern, out, dry, now):
    with os.scandir(root) as scan:
        entries = [one for entry in scan for match in [re.fullmatch(pattern, entry.name)]
                   if match and match[1] not in live and entry.name not in busy
                   for one in scanned(entry.path, entry.name, match[1])]
    deadline = time.monotonic() + 20
    private = set()

    def bounded():
        for entry in sorted(entries, key=lambda one: one.info.st_mtime_ns):
            if time.monotonic() >= deadline:
                out["more"] = True
                return
            yield entry

    def keep(entry):
        owner = idle_owner(entry.job, now, ENDED_STATES.__contains__)
        if owner is None or now - float(owner.get("finished_at") or 0) < max_age:
            return "skip"
        if target.kind == "owners" and removed_owner_has_artifacts(entry.job, owner):
            return "skip"
        if target.kind == "job-caches":
            with os.scandir(entry.path) as entries:
                if next(entries, None) is not None:
                    identity = owner.get("private_npm") or {}
                    if (identity.get("path"), identity.get("device"), identity.get("inode")) != (entry.path, *entry.identity):
                        return "skip"
                    private.add(entry.path)
        return "go"

    def remove(one):
        if one.found.path in private:
            remove_owned_tree(one.found.path)
        elif target.shape == "dir":
            os.rmdir(one.found.path)
        else:
            os.unlink(one.found.path)

    return reap(bounded(), Rules(target, max_age, remove, keep=keep, size_timeout_s=10,
                                 busy=lambda entry: target.shape == "dir" and copy_has_process(entry.path),
                                 lock=lambda entry: nullcontext() if dry else storage_lock(entry.job)),
                reap_probes(), dry=dry, now=now)


def reap_mac_tool_stages(max_age_s, dry=False, now=None):
    """Expire only private, abandoned downloads in the Mac native runner and toolchain caches."""
    now = time.time() if now is None else now
    home = os.path.realpath(os.path.expanduser("~"))
    native_stage = r"\.(?:download|tool)\.[A-Za-z0-9]{6}"
    native_lock = r"\.(?:runner-\d+\.\d+\.\d+|node-v\d+\.\d+\.\d+|python-\d+\.\d+\.\d+)\.lock"
    toolchain = SITE["runner_pool"]["toolchain_dir"]
    roots = (
        (os.path.join(BASE, "local-agent-cache"), native_stage, native_lock),
        (os.path.join(home, SITE["local_agent"], "cache"), native_stage, native_lock),
    ) + (((os.path.join(home, toolchain), r"\.stage\.[A-Za-z0-9]{6}", r"\.install-lock"),) if toolchain else ())
    out = {"removed": [], "held": [], "errors": []}
    for root, stage_pattern, lock_pattern in roots:
        if os.path.realpath(root) == root and os.path.isdir(root):
            reap_tool_root(root, stage_pattern, lock_pattern, max_age_s, out, dry, now)
    return out


def reap_tool_root(root, stage_pattern, lock_pattern, max_age_s, out, dry, now):
    def held(_=None):
        if not any(re.fullmatch(lock_pattern, name) for name in os.listdir(root)):
            return "go"
        out["held"].extend([] if root in out["held"] else [root])
        return "skip"

    try:
        if held() == "skip":
            return
        with os.scandir(root) as scan:
            entries = [one for entry in scan if re.fullmatch(stage_pattern, entry.name) for one in scanned(entry.path)]
    except OSError as error:
        out["errors"].append("%s: %s" % (root, error))
        return
    swept = reap(entries, Rules(TOOL_STAGE, max_age_s, lambda one: remove_owned_tree(one.found.path, one.found.identity),
                                busy=lambda entry: copy_has_process(entry.path), still=held), reap_probes(), dry=dry, now=now)
    out["removed"].extend({"path": one.found.path, "bytes": one.size} for one in swept.removed)
    out["errors"].extend(swept.errors)


def reap_incoming(max_age_s, dry=False, now=None):
    """Remove old, closed mirror transfer files; fail closed if lsof cannot check a file."""
    now = time.time() if now is None else now
    live = {j.get("job") for j in running_jobs(prune=False)}
    entries = []
    for path in glob.glob(os.path.join(BASE, "mirrors", "incoming", "*")):
        match = re.match(r"^(\d{14}-[0-9a-f]{4})(?:-|\.)", os.path.basename(path))
        entries.extend(scanned(path, os.path.basename(path), match[1] if match else ""))

    def keep(entry):
        if not entry.job:
            return "go"
        held = entry.job in live or idle_owner(entry.job, now, lambda state: state not in ("reserved", "running")) is None
        return "skip" if held else "go"

    swept = reap(entries, Rules(INCOMING, max_age_s, lambda one: os.unlink(one.found.path), keep=keep,
                                busy=lambda entry: files_open([LSOF, "-t", "--"], entry.path, 30)),
                 reap_probes(), dry=dry, now=now)
    return {"deleted": swept.rows("incoming age"), "errors": swept.errors}


def mac_owner_ended(record, now, base):
    """A lost runner must have stopped renewing its detached lease for the full output recovery window."""
    job = record["job"]
    runner = record.get("runner_pid")
    if (type(runner) is not int or runner <= 0 or process_alive(runner, os.kill)
            or group_alive(record.get("pgid")) or os.path.lexists(os.path.join(base, "running", job + ".json"))):
        return False
    directory = os.path.join(base, "jobs", job + ".remote")
    try:
        lease = os.lstat(os.path.join(directory, "lease"))
        owner = os.path.join(base, "owners", job + ".json")
        return (stat.S_ISREG(lease.st_mode) and not os.path.islink(directory)
                and max(lease.st_mtime, os.lstat(owner).st_mtime) <= now - UNACKNOWLEDGED_OUTPUT_RETENTION_S
                and not detached_lease_live(record, now, lambda _: directory)
                and not any(lease_held(os.path.join(directory, key)) for key in ("lock", "alive")))
    except OSError:
        return False


def mac_detached_active(base, now, leases, unmatched_only=False):
    jobs = os.path.join(base, "jobs")
    if not os.path.isdir(jobs):
        return False
    for name in os.listdir(jobs):
        if not name.endswith(".remote"):
            continue
        job = name[:-7]
        if unmatched_only and job in leases:
            continue
        directory = os.path.join(jobs, name)
        record = {"job": job, "lease_s": leases.get(job, 1260)}
        if (os.path.islink(directory) or detached_lease_live(record, now, lambda _: directory)
                or lease_held(os.path.join(directory, "alive")) or lease_held(os.path.join(directory, "lock"))
                or lease_held(os.path.join(base, "owners", job + ".json.lock"))):
            return True
    return False


def mac_jobs_active(bases):
    # A job publishes its record before preparing services. Unknown records also veto a prune.
    roots = {BASE, *(os.path.join(pwd.getpwuid(os.getuid()).pw_dir, passwd_expanduser(base)) for base in bases)}
    now = time.time()
    for base in roots:
        leases = {}
        for row in copy_owner_receipts(base=base):
            if row.get("state") == "running":
                if not mac_owner_ended(row, now, base):
                    return True
            elif row.get("state") not in ENDED_STATES:
                return True
            leases[row["job"]] = row.get("lease_s", 1260)
        if mac_detached_active(base, now, leases):
            return True
    for base in roots:
        folder = os.path.join(base, "running")
        if base != BASE and not os.path.exists(folder):
            continue
        if any(name.endswith(".json") for name in os.listdir(folder)):
            return True
    return False


def mac_docker(socket, method, path, filters=None):
    # Use the local engine directly. A selected buildx context may start a builder or point off-host.
    from urllib.parse import urlencode
    query = "?" + urlencode({"filters": json.dumps(filters)}) if filters else ""
    reply = subprocess.run(["/usr/bin/curl", "-q", "-fsS", "--noproxy", "*", "--unix-socket", socket,
                            "-X", method, "http://localhost" + path + query],
                           capture_output=True, text=True, check=True, timeout=120 if method == "POST" else 30)
    return json.loads(reply.stdout)


def weekly_mac_docker(home, dry, now, bases=()):
    socket = os.path.join(home, ".colima/default/docker.sock")
    stamp = os.path.join(home, "compute-router.noindex", ".docker-prune")
    week = 7 * 86400
    if os.path.lexists(stamp) and now - os.lstat(stamp).st_mtime < week:
        return {"skipped": "already pruned this week"}
    if not os.path.exists(socket) or not stat.S_ISSOCK(os.lstat(socket).st_mode):
        return {"skipped": "no Docker socket"}
    try:
        mac_docker(socket, "GET", "/version")
    except (OSError, subprocess.SubprocessError):
        return {"skipped": "Docker offline"}
    dangling = {"dangling": ["true"]}
    rows = []
    if dry:
        for item in mac_docker(socket, "GET", "/system/df?type=build-cache")["BuildCache"] or []:
            used = item.get("LastUsedAt") or item["CreatedAt"]
            used = re.sub(r"(\.\d{6})\d+", r"\1", used)
            if not item["InUse"] and datetime.datetime.fromisoformat(used.replace("Z", "+00:00")).timestamp() < now - week:
                rows.append(dict(path="docker://build-cache/" + item["ID"], bytes=item["Size"],
                                 reason="unused build cache older than seven days"))
        for item in mac_docker(socket, "GET", "/images/json", dangling):
            if not item.get("RepoTags") and not item.get("RepoDigests"):
                rows.append(dict(path="docker://images/" + item["Id"], bytes=item["Size"], reason="dangling image"))
        return {"dry": True, "candidates": rows}
    # Engine equivalents of docker builder prune --filter until=168h and docker image prune.
    for endpoint, filters in (("/build/prune", {"until": ["168h"]}), ("/images/prune", dangling)):
        if mac_jobs_active(bases):
            return {"skipped": "job arrived", "deferred": endpoint}
        mac_docker(socket, "POST", endpoint, filters)
    write_record(stamp, {"at": now})
    return {"dry": False, "pruned": True}


def df_available(path):
    output = subprocess.check_output(["/bin/df", "-Pk", path], text=True, timeout=10)
    return int(output.splitlines()[-1].split()[3]) * 1024


def mac_maintenance(sweep):
    bases = sweep.req.get("storage_bases") or ()
    trim_below = sweep.req.get("trim_below_gb")
    trim_slack = sweep.req.get("trim_slack_gb")
    deadline = getattr(sweep, "deadline", None)
    if running_jobs(prune=False) or mac_jobs_active(bases):
        # Discarding unused VM blocks can run beside jobs. Pruning and file cleanup cannot.
        trim = maybe_fstrim(sweep.req.get("docker_role"), sweep.dry, bases, trim_below, busy=True,
                            trim_slack_gb=trim_slack, deadline=deadline)
        return {"skipped": "jobs active", **({"fstrim": trim} if trim else {})}
    home = pwd.getpwuid(os.getuid()).pw_dir
    before = df_available(home)
    temp = subprocess.check_output(["/usr/bin/getconf", "DARWIN_USER_TEMP_DIR"], text=True, timeout=5).strip()
    if not os.path.isabs(temp):
        raise ValueError("unknown Darwin user temp directory")
    runner_jobs = native_job_temp_root(sweep.req.get("native_temp_host"))
    sweep.mac_bytecode(home, os.path.realpath(temp))
    after_bytecode = df_available(home)
    if not mac_jobs_active(bases):
        sweep.mac_runner_logs(runner_jobs)
    after = df_available(home)
    try:
        docker = ({"skipped": "job arrived"} if mac_jobs_active(bases)
                  else weekly_mac_docker(home, sweep.dry, sweep.now, bases))
    except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError) as error:
        sweep.errors.append("Docker maintenance: %s" % error)
        docker = {"error": str(error)}
    trim = maybe_fstrim(sweep.req.get("docker_role"), sweep.dry, bases, trim_below,
                        trim_slack_gb=trim_slack, deadline=deadline)
    final = df_available(home)
    result = dict(docker=docker, df_free_bytes_before=before, df_free_bytes_after_bytecode=after_bytecode,
                  df_free_bytes_after_files=after, df_free_bytes_after=final)
    if trim:
        result["fstrim"] = trim
    if not sweep.dry:
        result["df_change_bytes"] = dict(bytecode=after_bytecode - before, runner_logs=after - after_bytecode,
                                         docker=final - after)
    return result


def prune_linux_docker(max_age_h, dry=False):
    """Linux host only: list or prune stopped containers and old build cache; never images or volumes."""
    if not LINUX:
        raise ValueError("Docker pruning is Linux-only")
    hours = float(max_age_h)
    if not math.isfinite(hours) or hours < 24:
        raise ValueError("Docker retention must be at least 24 hours")
    env = dict(os.environ, PATH=SYS_PATH)
    def docker(*args, timeout=120):
        return subprocess.run(["docker", *args], env=env, capture_output=True, text=True, timeout=timeout, check=True).stdout
    result = {"kind": "docker-prune", "dry": dry, "containers": [], "build_cache": []}
    with open(os.path.join(BASE, "tmp", ".docker-prune.lock"), "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        ids = docker("ps", "-a", "--filter", "status=created", "--filter", "status=exited", "--filter", "status=dead", "--format", "{{.ID}}").splitlines()
        if ids:
            details = docker("inspect", "--size", "--format", '{{.Id}} {{.Created}} {{.SizeRw}}', *ids)
            for line in details.splitlines():
                ident, created, size = line.split()
                # Docker timestamps can have nanosecond fractions; datetime accepts six digits.
                created = re.sub(r"(\.\d{6})\d+(Z|[+-])", r"\1\2", created)
                age = time.time() - datetime.datetime.fromisoformat(created.replace("Z", "+00:00")).timestamp()
                if age >= hours * 3600:
                    result["containers"].append({"id": ident, "bytes": int(size)})
        rows = docker("buildx", "du", "--filter", "until=%gh" % hours, "--format", "{{json .}}", timeout=300)
        for line in rows.splitlines():
            item = json.loads(line)
            if item.get("Reclaimable") is True:
                result["build_cache"].append({"id": item.get("ID"), "size": item.get("Size")})
        if not dry:
            result["container_output"] = docker("container", "prune", "--filter", "until=%gh" % hours, "--force", timeout=1800)
            result["cache_output"] = docker("builder", "prune", "--filter", "until=%gh" % hours, "--force", timeout=1800)
    return result


def reap_job_roots(live, dry=False, idle_s=1800, now=None, bases=None, cwds=None, owner_bases=()):
    """Remove job roots that no live job owns: the job is not in
    the host's running records, nothing in the root changed for idle_s (30 min), and no process of this user has its
    cwd inside. The
    job's outputs are in BASE/jobs/<id>, never in the root. -> [{job, root, gb}]."""
    now = time.time() if now is None else now
    if bases is None:
        bases = {job_root_base(), tempfile.gettempdir(), os.path.join(BASE, "job-roots")}
        if LINUX:
            bases.update(("/var/tmp", "/var/tmp/crj"))
    if cwds is None:
        cwds = process_cwds()
        if cwds is None:
            return []
    entries = []
    live_short = {short_job_root_name(job) for job in live} if LINUX else set()
    for base in sorted(bases):
        try:
            names = os.listdir(base)
        except OSError:
            continue
        for name in names:
            m = ROOT_RX.fullmatch(name) or (LINUX_ROOT_RX.fullmatch(name) if LINUX else None)
            if LINUX and not m and SHORT_ROOT_RX.fullmatch(name) and name not in live_short:
                m = re.match(r"(.*)", short_root_job(os.path.join(base, name)) or "unknown")
            if m and m.group(1) not in live:
                entries.extend(scanned(os.path.join(base, name), name, m.group(1)))

    def remove(one):
        remove_owned_tree(one.found.path)
        try:
            with router_log_stream(os.path.join(BASE, "removed.log")) as stream:
                stream.write(json.dumps({"ts": now, "job": one.found.job, "root": one.found.path, "bytes": one.size or 0,
                                         "why": "reap: no live job, idle %d s, no process" % idle_s}) + "\n")
        except OSError:
            pass

    swept = reap(entries, Rules(JOB_ROOT, idle_s, remove, size_timeout_s=60,
                                keep=lambda entry: "go" if job_storage_ended({BASE, *owner_bases}, entry.job) else "skip",
                                busy=lambda entry: cwd_inside(entry.path, cwds)),
                 reap_probes(), dry=dry, now=now)
    return [{"job": one.found.job, "root": one.found.path, "gb": round((one.size or 0) / 1e9, 2)} for one in swept.removed]


def reap_orphans(busy, live, dry=False, min_age_s=120):
    """cleanup: kill daemons left behind by finished jobs. A server a job starts in its own process group
    (`wrangler dev`, a dev server, a detached worker) survives the job's killpg, gets reparented to launchd, keeps
    its port, and later jobs in a fresh copy connect to it and hang. Targets only processes with ppid 1 whose cwd
    (or, when the cwd is outside the router dir, whose command line) is inside a trashed copy, a copy that is gone,
    a copy with no running job, or a finished job's scratch dir; plus their descendants. Never touches anything
    whose cwd is in a busy copy, and never the runner itself."""
    me = os.getuid()
    ps = subprocess.run(["/bin/ps", "-axww", "-o", "pid=,ppid=,uid=,etime=,command="], capture_output=True, text=True).stdout
    P = {}
    for l in ps.splitlines():
        m = re.match(r"\s*(\d+)\s+(\d+)\s+(\d+)\s+(\S+)\s+(.*)", l)
        if m and int(m.group(3)) == me:
            try:
                P[int(m.group(1))] = (int(m.group(2)), _etime_s(m.group(4)), m.group(5))
            except ValueError:
                pass
    cw, pid = {}, None
    o = subprocess.run([LSOF, "-a", "-u", str(me), "-d", "cwd", "-Fpn"], capture_output=True, text=True).stdout
    for x in o.splitlines():
        if x.startswith("p"):
            pid = int(x[1:])
        elif x.startswith("n") and pid:
            cw[pid] = x[1:]
    wt_root, jobs_root = os.path.join(BASE, "wt") + "/", os.path.join(BASE, "jobs") + "/"
    trash = os.path.join(BASE, "tmp", "trash-")

    now, mono_now = time.time(), time.monotonic()

    def verdict(path, fd, age, cmd):
        """None = not router-owned; "" = router-owned but in use or spared; else the reason it is stale."""
        if path.startswith(trash):
            return "trashed copy"
        if path.startswith(wt_root):
            name = path[len(wt_root):].split("/")[0]
            wt = wt_root + name
            if not os.path.isdir(wt):
                return "copy %s gone" % name
            if name in busy or copy_in_use(wt):
                return ""
            if spared_copy_holder_reason(wt, age, [(fd, path)], cmd=cmd, now=now, mono_now=mono_now):
                return ""
            return "copy %s has no running job" % name
        if path.startswith(jobs_root):
            j = path[len(jobs_root):].split("/")[0].split(".")[0]
            return "" if j in live else "job %s finished" % j
        return None
    pat = re.compile(re.escape(BASE) + r"/(?:wt|jobs)/[^/\s]+|" + re.escape(trash) + r"[^/\s]+")
    roots = {}
    for p, (pp, age, cmd) in P.items():
        if pp != 1 or age < min_age_s or "cr_remote.py" in cmd or cmd.startswith("sshd"):
            continue
        v = verdict(cw.get(p, ""), "cwd", age, cmd)
        if v is None:                  # cwd outside the router dir: judge by paths on the command line
            vs = [verdict(x, "<argv>", age, cmd) for x in pat.findall(cmd)]
            if not vs or "" in vs:
                continue
            v = vs[0]
        if v:
            roots[p] = v
    out, victims = [], []
    for r, why in roots.items():
        tree = tree_of([r], P)
        victims.extend(tree)
        out.append({"pid": r, "procs": len(tree), "age_s": P[r][1], "why": why, "cmd": P[r][2][:140]})
    if not dry and victims:
        for p in victims:
            try:
                os.kill(p, signal.SIGTERM)
            except OSError:
                pass
        time.sleep(3)
        for p in victims:
            try:
                os.kill(p, signal.SIGKILL)
            except OSError:
                pass
    return out


def fstrim_event():
    return dict(kind="fstrim", status="error", trigger=None, trimmed_bytes=None,
                datadisk_allocated_bytes_before=None, datadisk_allocated_bytes_after=None,
                internal_free_gib=None, duration_s=0.0, error=None)


def trim_timestamp(path):
    try:
        with open(path) as stream:
            when = float(stream.read())
    except FileNotFoundError:
        return 0
    if not math.isfinite(when) or when < 0:
        raise ValueError("invalid fstrim timestamp")
    return when


def save_trim_timestamp(path, now):
    with open(path + ".tmp", "w") as stream:
        stream.write(repr(now) + "\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(path + ".tmp", path)


SLACK_FSTRIM_TIMEOUT_S = 30
FSTRIM_MIN_BUDGET_S = 5


def _slack_fstrim_script(alloc, logical, slack_limit, dry):
    max_total = logical + 1024 * 1024
    # Validate /mnt/lima-colima mount and numeric bounds inside the guest before calling sudo fstrim.
    guard = (
        "set -eu; "
        "line=$(df -Pk /mnt/lima-colima | awk 'NR==2 && $6==\"/mnt/lima-colima\"{print $2, $3, $4}'); "
        "set -- $line; t=${1:-}; u=${2:-}; a=${3:-}; "
        "echo \"GUEST_DF=$t $u $a\"; "
        "case \"$t$u$a\" in ''|*[!0-9]*) exit 0 ;; esac; "
        "[ -n \"$t\" ] && [ -n \"$u\" ] && [ -n \"$a\" ] && "
        "[ \"$t\" -gt 0 ] && [ \"$u\" -gt 0 ] && [ \"$u\" -le \"$t\" ] && [ $((u + a)) -le \"$t\" ] || exit 0; "
        "tb=$((t * 1024)); ub=$((u * 1024)); "
        "[ \"$tb\" -le %d ] && [ \"$ub\" -le %d ] || exit 0; "
    ) % (max_total, max_total)
    if dry:
        return guard + "echo SLACK_DRY"
    return guard + "if [ $((%d - ub)) -ge %d ]; then sudo -n fstrim -v /mnt/lima-colima; fi" % (alloc, slack_limit)


def maybe_fstrim(docker_role, dry=False, bases=(), trim_below_gb=None, busy=False, trim_slack_gb=None, deadline=None):
    if docker_role is not True or sys.platform != "darwin":
        return None
    started = time.monotonic()
    event = fstrim_event()
    try:
        with nullcontext() if dry else open(os.path.join(BASE, "fstrim-last.lock"), "a") as lease:
            if lease:
                try:
                    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return None
            now = time.time()
            space = os.statvfs("/System/Volumes/Data")
            available = space.f_bavail * space.f_frsize
            event["internal_free_gib"] = round(available / 1024 ** 3, 3)
            stamp = os.path.join(BASE, "fstrim-last")
            last_success = trim_timestamp(stamp)
            attempt = os.path.join(BASE, "fstrim-low-attempt")
            last_attempt = max(last_success, trim_timestamp(attempt))
            if last_attempt > now:
                event.update(status="skipped", error="fstrim timestamp is in the future")
                return event
            datadisk = os.path.expanduser("~/.colima/_lima/_disks/colima/datadisk")
            env = dict(os.environ, PATH=SYS_PATH, LC_ALL="C")
            # Measure after folder cleanup. A partial recovery can still leave the Mac below target.
            low = available < (30 if trim_below_gb is None else trim_below_gb) * 10**9
            slack_limit = int(float(trim_slack_gb) * 10**9) if trim_slack_gb and float(trim_slack_gb) > 0 else 0
            if not low and slack_limit > 0 and now - last_attempt >= 6 * 3600 and os.path.exists(datadisk):
                st = os.stat(datadisk)
                alloc, logical = st.st_blocks * 512, st.st_size
                if alloc >= slack_limit:
                    event["trigger"] = "untrimmed"
                    event["datadisk_allocated_bytes_before"] = alloc
                    event["datadisk_logical_bytes"] = logical
                    if logical <= 0 or alloc > logical + 1024 * 1024:
                        event.update(status="skipped",
                                     error="implausible host datadisk size: alloc=%d logical=%d" % (alloc, logical))
                        return event
                    if deadline is not None and deadline - time.monotonic() < FSTRIM_MIN_BUDGET_S:
                        event.update(status="skipped", error="insufficient remaining time budget")
                        return event
                    ssh_timeout = (SLACK_FSTRIM_TIMEOUT_S if deadline is None
                                   else max(1, min(SLACK_FSTRIM_TIMEOUT_S, int(deadline - time.monotonic()))))
                    try:
                        try:
                            result = subprocess.run(
                                ["colima", "ssh", "--", "sh", "-c", _slack_fstrim_script(alloc, logical, slack_limit, dry)],
                                stdin=subprocess.DEVNULL, capture_output=True, text=True, env=env, timeout=ssh_timeout)
                        except subprocess.TimeoutExpired:
                            if not dry:
                                save_trim_timestamp(attempt, now)
                            event.update(status="error", error="fstrim timed out after %ds" % ssh_timeout)
                            return event
                        if result.returncode:
                            detail = "\n".join(part.strip() for part in (result.stderr, result.stdout) if part and part.strip())
                            if re.search(r"\bcolima (?:is )?not running\b", detail, re.I):
                                event.update(status="skipped", error=("colima is not running: " + detail)[:500])
                                return event
                            if not dry:
                                save_trim_timestamp(attempt, now)
                            raise RuntimeError("fstrim exited %d: %s" % (result.returncode, detail))
                        match = re.search(r"\bGUEST_DF=([0-9]+) ([0-9]+) ([0-9]+)\b", result.stdout)
                        if not match:
                            event.update(status="skipped",
                                         error="implausible guest disk numbers: missing or non-numeric /mnt/lima-colima df output")
                            return event
                        guest_total, guest_used, guest_avail = (int(match.group(i)) * 1024 for i in (1, 2, 3))
                        max_total = logical + 1024 * 1024
                        event.update(guest_total_bytes=guest_total, guest_used_bytes=guest_used,
                                     guest_avail_bytes=guest_avail)
                        if (guest_total <= 0 or guest_used <= 0 or guest_used > guest_total
                                or guest_used + guest_avail > guest_total
                                or guest_total > max_total or guest_used > max_total):
                            event.update(status="skipped",
                                         error="implausible guest disk numbers: total=%d used=%d avail=%d logical=%d"
                                         % (guest_total, guest_used, guest_avail, logical))
                            return event
                        slack_bytes = max(0, alloc - guest_used)
                        event["slack_bytes"] = slack_bytes
                        if slack_bytes >= slack_limit:
                            if dry:
                                event["status"] = "dry-run"
                                return event
                            save_trim_timestamp(attempt, now)
                            counts = re.findall(r"\(([0-9]+) bytes\) trimmed\b", result.stdout)
                            if len(counts) != 1:
                                raise ValueError("fstrim output has no unique byte count")
                            save_trim_timestamp(stamp, now)
                            event.update(status="ok", trimmed_bytes=int(counts[0]))
                            return event
                    finally:
                        event["datadisk_allocated_bytes_after"] = os.stat(datadisk).st_blocks * 512
                    if now - last_success < 7 * 86400:
                        return None
            if low:
                if now - last_attempt < 6 * 3600:
                    return None
                event["trigger"] = "low-disk"
            else:
                if now - last_success < 7 * 86400:
                    return None
                event["trigger"] = "interval"
                if busy or mac_jobs_active(bases):
                    event.update(status="skipped", error="jobs active")
                    return event
            if dry:
                event["status"] = "dry-run"
                return event
            if deadline is not None and deadline - time.monotonic() < FSTRIM_MIN_BUDGET_S:
                event.update(status="skipped", error="insufficient remaining time budget")
                return event
            if low:
                # A failed attempt also consumes the six-hour retry window.
                save_trim_timestamp(attempt, now)
            ssh_timeout = 120 if deadline is None else max(1, min(120, int(deadline - time.monotonic())))
            try:
                event["datadisk_allocated_bytes_before"] = os.stat(datadisk).st_blocks * 512
                # `colima ssh` checks whether the VM is running without starting it; skipping `colima status`
                # avoids a second startup probe that can exceed 10 s when macOS `system_profiler` stalls.
                result = subprocess.run(["colima", "ssh", "--", "sudo", "-n", "fstrim", "-v", "/mnt/lima-colima"],
                                        capture_output=True, text=True, env=env, timeout=ssh_timeout)
                if result.returncode:
                    detail = "\n".join(part.strip() for part in (result.stderr, result.stdout) if part and part.strip())
                    if re.search(r"\bcolima (?:is )?not running\b", detail, re.I):
                        event.update(status="skipped", error=("colima is not running: " + detail)[:500])
                        return event
                    raise RuntimeError("fstrim exited %d: %s" % (result.returncode, detail))
                counts = re.findall(r"\(([0-9]+) bytes\) trimmed\b", result.stdout)
                if len(counts) != 1:
                    raise ValueError("fstrim output has no unique byte count")
                save_trim_timestamp(stamp, now)
                event.update(status="ok", trimmed_bytes=int(counts[0]))
            finally:
                event["datadisk_allocated_bytes_after"] = os.stat(datadisk).st_blocks * 512
    except Exception as error:
        event.update(status="error", error=str(error)[:500])
    finally:
        event["duration_s"] = round(time.monotonic() - started, 3)
    return event


def cmd_fstrim():
    try:
        req = json.loads(sys.stdin.read() or "{}")
        if not isinstance(req, dict) or type(req.get("docker_role", False)) is not bool:
            raise ValueError("docker_role must be a Boolean")
        if not req.get("docker_role", False):
            event = None
        elif type(req.get("dry", False)) is not bool:
            raise ValueError("dry must be a Boolean")
        else:
            event = maybe_fstrim(req["docker_role"], req.get("dry", False), req.get("storage_bases") or (),
                                 req.get("trim_below_gb"), trim_slack_gb=req.get("trim_slack_gb"))
    except Exception as error:
        event = fstrim_event()
        event["error"] = str(error)[:500]
    print(json.dumps(event))


@dataclass(frozen=True)
class SysVSegmentTimes:
    ctime: float
    atime: float
    dtime: float


@dataclass(frozen=True)
class SysVSegment:
    id: int
    key: int
    owner_uid: int
    owner: str
    mode: str
    group: str
    nattch: int
    cpid: int
    lpid: int
    times: Optional[SysVSegmentTimes]

    @property
    def identity(self):
        return (self.id, self.key, self.owner_uid, self.owner, self.mode, self.group, self.cpid, self.lpid)


@dataclass(frozen=True)
class SysVObservation:
    identity: tuple
    first_seen: float
    sightings: int

    def record(self):
        return dict(identity=self.identity, first_seen=self.first_seen, sightings=self.sightings)


def sysv_shm_event():
    return dict(kind="sysv_shm", status="error", trigger=None, removed_ids=[], removed_count=0,
                kept_count=None, observed_count=None, unreadable_count=None, capacity=None, semaphore_count=None,
                semaphore_limit=None, semaphore_status="unknown", semaphore_error=None,
                candidate_ids=[], would_remove_ids=[], duration_s=0.0, error=None)


def sysv_error(event, error):
    event["error"] = ((event["error"] + "; ") if event["error"] else "") + str(error)
    event["error"] = event["error"][:500]


def sysv_semaphore_error(event, error):
    event["semaphore_error"] = ((event["semaphore_error"] + "; ") if event["semaphore_error"] else "") + str(error)
    event["semaphore_error"] = event["semaphore_error"][:500]


def sysv_command(argv):
    result = subprocess.run(argv, capture_output=True, text=True, timeout=10,
                            env=dict(PATH=SYS_PATH, LC_ALL="C"))
    if result.returncode:
        raise RuntimeError("%s exited %d: %s" % (argv[0], result.returncode, result.stderr.strip()[:200]))
    return result.stdout


def sysv_integer(text):
    if not re.fullmatch(r"[0-9]+", text):
        raise ValueError("invalid SysV integer")
    return int(text)


def sysv_table(text, resource):
    required = {"T", "ID", "KEY", "MODE", "OWNER", "GROUP"}
    if resource == "m":
        required |= {"NATTCH", "CPID", "LPID"}
    header, rows, ids = None, [], set()
    for line in text.splitlines():
        fields = line.split()
        if not fields:
            continue
        if fields[0] == "T":
            if header is not None or len(set(fields)) != len(fields) or not required <= set(fields):
                raise ValueError("invalid SysV %s header" % resource)
            header = fields
            continue
        if line.startswith("IPC status ") or line.strip() in ("Shared Memory:", "Semaphores:"):
            continue
        if header is None or len(fields) != len(header) or fields[0] != resource:
            raise ValueError("invalid SysV %s row" % resource)
        row = dict(zip(header, fields))
        identifier = sysv_integer(row["ID"])
        if identifier > 2147483647 or identifier in ids or not re.fullmatch(r"0[xX][0-9a-fA-F]+", row["KEY"]):
            raise ValueError("invalid or duplicate SysV %s identity" % resource)
        ids.add(identifier)
        rows.append(row)
    if header is None:
        raise ValueError("missing SysV %s header" % resource)
    return rows


def sysv_segments():
    segments = []
    for row in sysv_table(sysv_command(["/usr/bin/ipcs", "-m", "-p", "-o"]), "m"):
        owner = row["OWNER"]
        uid = int(owner) if re.fullmatch(r"[0-9]+", owner) else pwd.getpwnam(owner).pw_uid
        try:
            times = SysVSegmentTimes(*sysv_segment_times(sysv_integer(row["ID"])))
        except Exception:
            times = None
        segments.append(SysVSegment(sysv_integer(row["ID"]), int(row["KEY"], 16), uid, owner,
                                    row["MODE"], row["GROUP"], sysv_integer(row["NATTCH"]),
                                    sysv_integer(row["CPID"]), sysv_integer(row["LPID"]), times))
    return segments


def sysv_segment_times(identifier):
    class IpcPerm(ctypes.Structure):
        _fields_ = [("uid", ctypes.c_uint32), ("gid", ctypes.c_uint32),
                    ("cuid", ctypes.c_uint32), ("cgid", ctypes.c_uint32),
                    ("mode", ctypes.c_uint16), ("seq", ctypes.c_uint16), ("key", ctypes.c_int32)]

    class ShmidDs(ctypes.Structure):
        _pack_ = 4
        _fields_ = [("perm", IpcPerm), ("segsz", ctypes.c_size_t),
                    ("lpid", ctypes.c_int32), ("cpid", ctypes.c_int32),
                    ("nattch", ctypes.c_uint16), ("atime", ctypes.c_int64),
                    ("dtime", ctypes.c_int64), ("ctime", ctypes.c_int64),
                    ("internal", ctypes.c_void_p)]

    if sys.platform != "darwin":
        raise RuntimeError("SysV metadata is supported only on macOS")
    function = ctypes.CDLL(None, use_errno=True).shmctl
    function.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.POINTER(ShmidDs)]
    function.restype = ctypes.c_int
    record = ShmidDs()
    if function(identifier, 2, ctypes.byref(record)) != 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    return float(record.ctime), float(record.atime), float(record.dtime)


def sysv_process_start(pid):
    class ProcBsdInfo(ctypes.Structure):
        _fields_ = [(name, ctypes.c_uint32) for name in (
            "flags", "status", "xstatus", "pid", "ppid", "uid", "gid", "ruid", "rgid",
            "svuid", "svgid", "reserved")]
        _fields_ += [("comm", ctypes.c_char * 16), ("name", ctypes.c_char * 32)]
        _fields_ += [(name, ctypes.c_uint32) for name in ("nfiles", "pgid", "pjobc", "tdev", "tpgid")]
        _fields_ += [("nice", ctypes.c_int32), ("start_sec", ctypes.c_uint64), ("start_usec", ctypes.c_uint64)]

    if sys.platform != "darwin":
        raise RuntimeError("process start metadata is supported only on macOS")
    function = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True).proc_pidinfo
    function.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64, ctypes.c_void_p, ctypes.c_int]
    function.restype = ctypes.c_int
    info = ProcBsdInfo()
    size = ctypes.sizeof(info)
    result = function(pid, 3, 0, ctypes.byref(info), size)
    if result != size or info.pid != pid or info.start_usec >= 1000000 or info.start_sec <= 0:
        raise OSError(ctypes.get_errno() or errno.ESRCH, "could not read process start time")
    return info.start_sec + info.start_usec / 1000000.0


def sysv_limit(name):
    value = sysv_integer(sysv_command(["/usr/sbin/sysctl", "-n", "kern.sysv." + name]).strip())
    if value <= 0:
        raise ValueError("invalid SysV %s capacity" % name)
    return value


def sysv_boot_marker():
    value = sysv_command(["/usr/sbin/sysctl", "-n", "kern.boottime"]).strip()
    match = re.fullmatch(r"\{\s*sec\s*=\s*([0-9]+),\s*usec\s*=\s*([0-9]+)\s*\}(?:[ \t]+[^\n]*)?", value)
    if not match or int(match[1]) <= 0 or int(match[2]) >= 1000000:
        raise ValueError("invalid kernel boot marker")
    return "%d:%d" % (int(match[1]), int(match[2]))


def sysv_time(value, now):
    return type(value) in (int, float) and math.isfinite(value) and 0 <= value <= now


def load_sysv_state(path, uid, boot, now):
    try:
        with open(path) as stream:
            state = json.load(stream)
    except FileNotFoundError:
        return None, {}, None
    except (OSError, ValueError) as error:
        return None, {}, "invalid SysV state: %s" % error
    try:
        if (not isinstance(state, dict) or type(state.get("schema")) is not int or state["schema"] != 1
                or type(state.get("uid")) is not int or state["uid"] != uid or state.get("boot") != boot
                or type(state.get("in_progress")) is not bool):
            raise ValueError("schema, UID, boot, or transaction changed")
        last = state["last_attempt"]
        if last is not None and not sysv_time(last, now):
            raise ValueError("invalid attempt time")
        records = state["observations"]
        if not isinstance(records, dict):
            raise ValueError("invalid observations")
        observations = {}
        for key, record in records.items():
            identity = record["identity"]
            first, sightings = record["first_seen"], record["sightings"]
            if (not isinstance(identity, list) or len(identity) != 8
                    or any(type(identity[i]) is not int or identity[i] < 0 for i in (0, 1, 2, 6, 7))
                    or identity[2] != uid or not identity[6] or not identity[7]
                    or any(not isinstance(identity[i], str) or not identity[i] for i in (3, 4, 5))
                    or key != str(identity[0]) or not sysv_time(first, now) or last is None or first > last
                    or type(sightings) is not int or sightings < 1):
                raise ValueError("invalid observation")
            observations[key] = SysVObservation(tuple(identity), first, sightings)
        if state["in_progress"]:
            return last, {}, "interrupted SysV invocation"
        return last, observations, None
    except (KeyError, TypeError, ValueError) as error:
        return None, {}, "invalid SysV state: %s" % error


def save_sysv_state(path, uid, boot, last_attempt, observations, in_progress):
    record = dict(schema=1, uid=uid, boot=boot, last_attempt=last_attempt, in_progress=in_progress,
                  observations={key: row.record() for key, row in observations.items()})
    fd, stage = tempfile.mkstemp(prefix=".sysv-shm-", dir=os.path.dirname(path))
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(record, stream, allow_nan=False)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(stage, path)
    finally:
        if os.path.exists(stage):
            os.unlink(stage)


def sysv_pid_dead(pid, not_after):
    if pid <= 0 or not_after <= 0:
        return False
    try:
        os.kill(pid, 0)
    except OSError as error:
        return error.errno == errno.ESRCH
    try:
        return math.floor(sysv_process_start(pid)) > not_after + 1
    except Exception:
        return False


def sysv_orphan(segment, uid):
    times = segment.times
    if times is None:
        return False
    return (segment.owner_uid == uid and segment.nattch == 0 and segment.cpid > 0 and segment.lpid > 0
            and sysv_pid_dead(segment.cpid, times.ctime)
            and sysv_pid_dead(segment.lpid, max(times.atime, times.dtime)))


def surviving_sysv_observations(observations, segments, uid):
    current = {str(row.id): row for row in segments}
    return {key: old for key, old in observations.items()
            if key in current and old.identity == current[key].identity and sysv_orphan(current[key], uid)}


def maybe_sysv_shm(dry=False):
    started = time.monotonic()
    event = sysv_shm_event()
    try:
        with open(os.path.join(BASE, "sysv-shm-state.lock"), "a") as lease:
            try:
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                event.update(status="skipped", trigger="lock-busy")
                return event
            now = time.monotonic()
            if not sysv_time(now, now):
                raise ValueError("invalid monotonic time")
            uid, boot = os.geteuid(), sysv_boot_marker()
            path = os.path.join(BASE, "sysv-shm-state.json")
            last, previous, warning = load_sysv_state(path, uid, boot, now)
            if warning:
                sysv_error(event, warning)
            due = last is None or now - last >= 900
            attempt = now if due else last
            if not dry:
                save_sysv_state(path, uid, boot, attempt, {}, True)
            try:
                event["semaphore_count"] = len(sysv_table(sysv_command(["/usr/bin/ipcs", "-s"]), "s"))
                event["semaphore_limit"] = sysv_limit("semmni")
                if event["semaphore_count"] > event["semaphore_limit"]:
                    raise ValueError("semaphore count exceeds capacity")
                event["semaphore_status"] = ("unsupported-safety-fields" if 2 * event["semaphore_count"] > event["semaphore_limit"]
                                             else "counts-only")
                if event["semaphore_status"] == "unsupported-safety-fields":
                    sysv_semaphore_error(event, "semaphore cleanup lacks NATTCH, CPID, and LPID safety fields")
            except Exception as error:
                event["semaphore_status"] = "error"
                sysv_semaphore_error(event, error)
            segments = sysv_segments()
            event.update(observed_count=len(segments), kept_count=len(segments),
                         unreadable_count=sum(segment.times is None for segment in segments))
            event["capacity"] = sysv_limit("shmmni")
            if len(segments) > event["capacity"]:
                raise ValueError("shared-memory count exceeds capacity")
            pressure = 4 * max(event["capacity"] - len(segments), 0) < event["capacity"]
            event["trigger"] = "pressure" if pressure else "interval" if due else "rate-limit"
            if pressure and not due:
                attempt = now
                if not dry:
                    save_sysv_state(path, uid, boot, attempt, {}, True)
            observations, candidates = {}, []
            wall_now = time.time()
            for segment in segments:
                times = segment.times
                if times is None or not sysv_orphan(segment, uid):
                    continue
                event["candidate_ids"].append(segment.id)
                key = str(segment.id)
                old = previous.get(key)
                if old is not None and old.identity == segment.identity:
                    observation = SysVObservation(segment.identity, old.first_seen, old.sightings + 1)
                    spaced = observation.sightings >= 2 and now - observation.first_seen >= 900
                else:
                    observation = SysVObservation(segment.identity, now, 1)
                    spaced = False
                observations[key] = observation
                if wall_now - max(times.ctime, times.atime, times.dtime) >= 600 or spaced:
                    candidates.append(segment)
            event["would_remove_ids"] = [segment.id for segment in candidates]
            should_run = due or pressure
            if not should_run and not dry:
                observations = surviving_sysv_observations(previous, segments, uid)
                event["status"] = "skipped"
            else:
                if not dry:
                    uncertain = False
                    for segment in candidates:
                        fresh = sysv_segments()
                        if len(fresh) > event["capacity"]:
                            raise ValueError("revalidated shared-memory count exceeds capacity")
                        observations = surviving_sysv_observations(observations, fresh, uid)
                        current = next((row for row in fresh if row.id == segment.id), None)
                        if (current is None or current.times is None or str(segment.id) not in observations
                                or not sysv_orphan(current, uid)):
                            observations.pop(str(segment.id), None)
                            continue
                        old = previous.get(str(segment.id))
                        times = current.times
                        aged = wall_now - max(times.ctime, times.atime, times.dtime) >= 600
                        spaced = (old is not None and old.identity == current.identity
                                  and old.sightings >= 1 and now - old.first_seen >= 900)
                        if not aged and not spaced:
                            continue
                        try:
                            sysv_command(["/usr/bin/ipcrm", "-m", str(segment.id)])
                        except Exception as error:
                            uncertain = True
                            event["kept_count"] = None
                            sysv_error(event, error)
                            observations.pop(str(segment.id), None)
                            continue
                        event["removed_ids"].append(segment.id)
                        event["removed_count"] = len(event["removed_ids"])
                        if not uncertain:
                            event["kept_count"] = len(segments) - event["removed_count"]
                        observations.pop(str(segment.id), None)
                event["status"] = "dry-run" if dry else "ok"
            if not dry:
                save_sysv_state(path, uid, boot, attempt, observations, False)
            if event["error"]:
                event["status"] = "error"
    except Exception as error:
        event["status"] = "error"
        sysv_error(event, error)
    finally:
        event["duration_s"] = round(time.monotonic() - started, 3)
    return event


def cmd_sysv_shm():
    try:
        request = json.loads(sys.stdin.read() or "{}")
        if not isinstance(request, dict) or set(request) - {"dry"} or type(request.get("dry", False)) is not bool:
            raise ValueError("sysv-shm requires a Boolean dry option")
        event = maybe_sysv_shm(request.get("dry", False))
    except Exception as error:
        event = sysv_shm_event()
        sysv_error(event, error)
    print(json.dumps(event))


CLEANUP_TOOLS = CleanupTools(contains_mount, size_bytes, du_gb, rm_tree)


def cmd_cleanup(req=None):
    """stdin JSON: gone, sources, busy (wt names), idle_h, min_free_gb, nm_idle_days, dry.
    Prints one JSON object: deletions (reason, GB) and df free before/after."""
    if req is None:
        req = json.loads(sys.stdin.read() or "{}")
    req["wt_min_idle_s"] = max(1800, float(req.get("wt_min_idle_s", 0)))
    ensure_dirs()
    dry = req.get("dry", False)
    now = time.time()
    df0 = free_gb()
    jobs = running_jobs(prune=not dry)
    budget = req.get("storage_budget") if not LINUX else None
    runner_gc = (reap_runner_bundles(os.path.dirname(RUNNER_DIR), dry)
                 if BUNDLED and not req.get("budget_only") else {"removed": [], "errors": []})
    expired_runners = [dict(kind="runner-bundle", name=name, reason="unused for seven days")
                       for name in runner_gc["removed"]]
    if budget and req.get("budget_only"):
        overlays = {}
        if not req.get("measure_only"):
            overlays = reap_overlays({j.get("job") for j in jobs}, dry,
                                     overlay_rule({"overlay": req.get("overlay") or {"enabled": True}}), now,
                                     trim_trees=False, expire_reservation=True)
        print(json.dumps(dict(host=HOSTLABEL, overlays=overlays, storage_budget=trim_mac_storage(budget, req, jobs, dry))))
        return
    if req.get("job_temp_only"):
        result = reap_job_temp({j.get("job") for j in jobs}, dry, now)
        result["deleted"].extend(expired_runners)
        result["errors"].extend(runner_gc["errors"])
        print(json.dumps(dict(result, host=HOSTLABEL, df_free_gb_before=df0, df_free_gb_after=free_gb())))
        return
    claims = claimed_copies()
    busy = set(req.get("busy", [])) | {j.get("wt_name") for j in jobs} | claims
    caller_busy = set(req.get("busy", []))
    busy_rule = copy_busy_rule(req)
    busy_rule["min_age_s"] = max(busy_rule["min_age_s"], 120.0)   # the reaper's age rule (reap_orphans)
    live = {j.get("job") for j in jobs}
    gone = set(req.get("gone", []))
    idle_s = float(req.get("idle_h", 24)) * 3600
    min_free = float(req.get("min_free_gb", 25))
    out = {"host": HOSTLABEL, "df_free_gb_before": round(df0, 1), "deleted": [], "kept_busy": [], "errors": []}
    out["deleted"].extend(expired_runners)
    out["errors"].extend(runner_gc["errors"])
    sweep = CleanupPass(out["deleted"], out["errors"], req, dry, claims, now, CLEANUP_TOOLS)
    budget_s = float(req.get("sweep_timeout_s") or 1800)
    sweep.deadline = time.monotonic() + (budget_s - 30 if budget_s > 60 else budget_s)
    delete = sweep.delete

    def absorb(result):
        out["deleted"].extend(result["deleted"])
        out["errors"].extend(result["errors"])
        return result

    def guarded(key, label, run):
        try:
            out[key] = run()
        except Exception as e:
            out["errors"].append("%s: %s" % (label, e))

    if LINUX and req.get("reap_docker_stale", True):  # existing per-job resource cleanup
        for stale in docker_stale_jobs(live):
            out.setdefault("docker_stale", []).append(dict(docker_job_cleanup(stale, dry=dry), job=stale))
    copies = []
    cwds = process_copy_paths([os.path.join(BASE, "wt")])
    for wt in glob.glob(os.path.join(BASE, "wt", "*")):
        if os.path.islink(wt) or not os.path.isdir(wt):
            continue
        name = os.path.basename(wt)
        if budget and name in (req.get("wt_prerequisites") or {}):
            out["kept_busy"].append(name)
            continue
        if overlay_copy_name(name):
            busy.add(name)          # per-job overlay copies are released by reap_overlays, never deleted here
            continue
        if not known_router_copy(wt):
            out.setdefault("kept_unknown", []).append(name)
            busy.add(name)  # An unknown folder also cannot authorize killing its processes.
            continue
        if cwds is None or copy_has_process(wt, cwds):
            out["kept_busy"].append(name)
            busy.add(name)  # Keep untracked live processes through the later orphan-reaper phase.
            if cwds is not None and busy_rule["enabled"] and name not in caller_busy and name not in claims:
                # That rule also kept the processes of ENDED jobs (test servers hours old held the shared --ref
                # copies "busy"). With the copy's flock free no job runs there: end them.
                try:
                    ended = reap_copy_holders(wt, busy_rule, dry)
                except Exception as error:
                    out["errors"].append("copy holders %s: %s" % (name, error))
                    ended = []
                if ended:
                    out.setdefault("ended_copy_holders", []).append({"copy": name, "ended": ended})
            continue
        prerequisite = (req.get("wt_prerequisites") or {}).get(name)
        if prerequisite and not os.path.exists(passwd_expanduser(prerequisite)):
            out["kept_busy"].append(name)
            continue
        try:
            src = open(os.path.join(wt, ".heavy", "source")).read().strip()
        except OSError:
            src = req.get("sources", {}).get(name, "")
        owner = copy_owner(wt)
        if name in busy or copy_in_use(wt):
            out["kept_busy"].append(name)
            continue
        lu = cleanup_last_used(wt)
        info = {"source": src, "idle_h": round((now - lu) / 3600, 1), "owner_host": owner}
        if now - lu < float(req.get("wt_min_idle_s", 0)):
            continue
        # Only the owner host can see whether the source worktree is gone. A caller that names its own
        # host (req "owner") gets "gone" only for copies it owns; an older caller (no "owner") keeps the old rule.
        if not budget and name in gone and (not req.get("owner") or owner == req["owner"]):
            delete(wt, "source worktree gone on the Pro", "copy", info)
        elif not budget and now - lu >= idle_s:
            delete(wt, "idle >= %dh" % (idle_s / 3600), "copy", info)
        elif not budget:
            copies.append((lu, wt, info))
    for lu, wt, info in sorted(copies):      # LRU while free disk is under the floor
        if not dry and free_gb() >= min_free:
            break
        if dry and df0 + sum(d["gb"] for d in out["deleted"]) >= min_free:
            break
        if copy_in_use(wt):
            continue
        delete(wt, "LRU: free disk under %d GB" % min_free, "copy", info)
    cache_root = os.path.join(BASE, "nmcache")
    reap_cache = req.get("reap_nmcache", True) and (LINUX or not os.path.islink(cache_root))
    used = nm_hashes_in_use() if reap_cache and not budget else set()
    nm_idle = float(req.get("nm_idle_days", 7)) * 86400
    for c in (glob.glob(os.path.join(cache_root, "*")) if reap_cache else []):
        h = os.path.basename(c)
        if h in used or os.path.islink(c) or not os.path.isdir(c):
            continue
        if ".tmp" in h:
            # <hash>.tmp-<pid> / .tmp-old-<pid>: a cache build or swap whose runner died.
            builder = re.fullmatch(r"[0-9a-f]{20}\.tmp(?:-old)?-(\d+)", h)
            try:
                stale = now - os.path.getmtime(c) >= 3600
            except OSError:
                continue
            if builder and stale and not pid_alive(int(builder.group(1))):
                delete(c, "nmcache build left by a dead runner (pid %s)" % builder.group(1), "nmcache",
                       {"idle_d": round((now - os.path.getmtime(c)) / 86400, 1)})
            continue
        if budget or not dependency_cache_entry(h):
            continue
        try:
            lu = cache_last_used(c)
        except OSError:
            continue
        if now - lu >= nm_idle:
            delete(c, "nmcache orphan (no copy uses this lock hash), idle >= %dd" % (nm_idle / 86400), "nmcache",
                   {"idle_d": round((now - lu) / 86400, 1)})
    if req.get("reap_orphans", True):
        guarded("reaped_orphans", "reap_orphans", lambda: reap_orphans(busy, live, dry))
    if job_containment_rule(req)["enabled"] and req.get("reap_job_scopes", True):
        guarded("reaped_job_pids", "reap_job_pids", lambda: reap_job_pids(live, dry))
    if budget and req.get("failed_output_disposals"):
        absorb(dispose_failed_outputs(req["failed_output_disposals"], dry, now))
    if os.path.isdir(OVERLAY_DIR) or os.path.isdir(TREES_DIR) or glob.glob(os.path.join(BASE, "wt", OVERLAY_PREFIX + "*")):
        has_caller_busy = isinstance(req.get("busy"), list)
        guarded("overlays", "reap_overlays", lambda: reap_overlays(   # also after the switch went off: the last overlays drain
            live, dry, overlay_rule(dict(req, overlay=dict(req.get("overlay") or {}, enabled=True))), now,
            trim_trees=not budget and not req.get("trees_trimmed", False),
            expire_reservation=bool(budget) or bool(has_caller_busy and req.get("owner")),
            caller_owner=req.get("owner") if has_caller_busy else None,
            caller_busy=caller_busy if has_caller_busy else None))
    if req.get("reap_job_temp", True):
        wt_scratch = absorb(reap_wt_job_scratch(
            dry=dry, now=now, min_idle_s=float(req.get("wt_min_idle_s", 1800)),
            projects=req.get("wt_scratch_projects") or (),
            unit_batch_prefix=req.get("unit_batch_prefix")))
        if wt_scratch["kept_busy"]:
            out["kept_busy"].extend(wt_scratch["kept_busy"])
        if "kept_unknown" in out and wt_scratch["deleted"]:
            reaped_scratch = {r["name"] for r in wt_scratch["deleted"]}
            out["kept_unknown"] = [name for name in out["kept_unknown"] if name not in reaped_scratch]
    if budget:
        out["storage_budget"] = absorb(trim_mac_storage(budget, req, jobs, dry))
        retired = {os.path.basename(r["name"]) for r in out["storage_budget"]["deleted"] if r["kind"] == "copy"}
        out["kept_busy"] = [name for name in out["kept_busy"] if name not in retired]
        if "kept_unknown" in out:
            removed = {os.path.basename(r["name"]) for r in out["storage_budget"]["deleted"] if r["kind"] == "failed-input"}
            out["kept_unknown"] = [name for name in out["kept_unknown"] if name not in removed]
    if req.get("reap_job_roots", True):
        guarded("reaped_job_roots", "reap_job_roots", lambda: reap_job_roots(
            live, dry, float(req.get("root_idle_s", 1800)), now, owner_bases=req.get("storage_bases") or ()))
    if req.get("reap_job_temp", True):
        bases = {SHORT_TMP_BASE, tempfile.gettempdir(), os.path.join(BASE, "tmp")} if LINUX else None
        out["kept_busy"].extend(absorb(reap_job_temp(live, dry, now, bases, native_host=req.get("native_temp_host")))["kept_busy"])
    if req.get("results_max_h") is not None:
        absorb(reap_old_job_folders(float(req["results_max_h"]) * 3600, dry, now))
    if not LINUX and req.get("job_artifact_retention"):
        out["job_artifacts"] = reap_mac_job_artifacts(req["job_artifact_retention"], live, dry=dry, now=now)
    if not LINUX and req.get("tool_stage_h") is not None:
        out["tool_stages"] = reap_mac_tool_stages(float(req["tool_stage_h"]) * 3600, dry=dry, now=now)
    if not LINUX and req.get("mac_audit_log_mb") is not None:
        out["audit_logs"] = rotate_mac_audit_logs(int(req["mac_audit_log_mb"]) * 1024**2, dry=dry)
    if req.get("incoming_max_h") is not None:
        absorb(reap_incoming(float(req["incoming_max_h"]) * 3600, dry, now))
    if not LINUX and req.get("mac_maintenance"):
        guarded("mac_maintenance", "Mac maintenance", lambda: mac_maintenance(sweep))
    if req.get("docker_prune_h") is not None:
        try:
            out["docker_prune"] = prune_linux_docker(req["docker_prune_h"], dry)
        except (OSError, ValueError, TypeError, subprocess.SubprocessError) as error:
            out["errors"].append("docker prune: %s" % error)
    if not dry and req.get("purge_trash", True):
        for p in glob.glob(os.path.join(BASE, "tmp", "trash-*")):   # leftovers from an interrupted delete
            try:
                if contains_mount(p):
                    raise RuntimeError("Trash contains a mount")
                subprocess.run(RM_TREE + [p], timeout=60, check=True)
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                out["errors"].append("Trash purge deferred: %s: %s" % (p, error))
                break  # One slow folder must not hold the host cleanup lock indefinitely.
    if req.get("router_trash_h") is not None:
        absorb(reap_router_trash(float(req["router_trash_h"]) * 3600, dry, now))
    if not dry and req.get("reap_e2e", True):
        guarded("reaped_e2e_containers", "reap", reap_e2e_services)
    out["df_free_gb_after"] = round(free_gb(), 1)
    out["remaining_copies"] = len(glob.glob(os.path.join(BASE, "wt", "*")))
    print(json.dumps(out))


def reap_router_trash(min_age_s, dry=False, now=None):
    """Expire CI Trash and interrupted copy removals inside the router base."""
    now = time.time() if now is None else now
    entries = []
    for folder, pattern in (("trash", "*"), ("tmp", "trash-*")):
        root = os.path.join(BASE, folder)
        if not os.path.islink(root) and os.path.realpath(root) == os.path.join(os.path.realpath(BASE), folder):
            entries.extend(one for path in sorted(glob.glob(os.path.join(root, pattern)))
                           for one in scanned(path, os.path.relpath(path, BASE)))

    def remove(one):
        if not LINUX and one.found.info.st_uid == os.getuid():
            remove_owned_tree(one.found.path, one.found.identity)
        else:
            remove_runner_directory(one.found.path)

    swept = reap(entries, Rules(ROUTER_TRASH, min_age_s, remove,
                                busy=lambda entry: lower_in_use(entry.path) or copy_has_process(entry.path)),
                 reap_probes(), dry=dry, now=now)
    return {"deleted": swept.rows("router Trash age"), "errors": swept.errors}


def remove_runner_directory(path):
    """Remove a private, unmounted router directory, including root-owned container output."""
    if not os.path.realpath(path).startswith(os.path.realpath(BASE) + os.sep) or contains_mount(path):
        raise RuntimeError("unsafe runner directory")
    try:
        shutil.rmtree(path)
    except PermissionError:
        if not LINUX or contains_mount(path):
            raise
        root_helper(["rm", real_parent(path)], timeout=300).check_returncode()


def cmd_cleanup_serialized():
    """Serialize each host cleanup phase across the two callers."""
    req = json.loads(sys.stdin.read() or "{}")
    ensure_dirs()
    with open(os.path.join(BASE, "tmp", ".cleanup-pass.lock"), "a") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(json.dumps({"host": HOSTLABEL, "skipped": "host cleanup already running", "deleted": []}))
            return
        cmd_cleanup(req)


# ---------------- cross-mini e2e services (per-job Postgres/Redis in Docker, reachable over Tailscale) ----------------
SVC_DIR = os.path.join(BASE, "svc")


def _docker(*a, **kw):
    env = dict(os.environ, PATH=SYS_PATH)
    kw.setdefault("timeout", 120)
    return subprocess.run(["docker"] + list(a), env=env, capture_output=True, text=True, **kw)


def cmd_svc_up():
    print(json.dumps(svc_up(json.load(sys.stdin))))


def svc_up(req):
    storage_path(req["job"])
    os.makedirs(SVC_DIR, exist_ok=True)
    with open(os.path.join(SVC_DIR, req["job"] + ".start.lock"), "a") as lease:
        deadline = time.monotonic() + 180
        while True:
            try:
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise RuntimeError("service startup lease timed out")
                time.sleep(0.1)
        identity = dict(job=req["job"], bind_ip=req["bind_ip"], allow=sorted(req["allow"]))
        path = os.path.join(SVC_DIR, req["job"] + ".request.json")
        if os.path.exists(path):
            with open(path) as stream:
                if json.load(stream) != identity:
                    raise RuntimeError("service request changed")
        else:
            fd, stage = tempfile.mkstemp(prefix=".request-", dir=SVC_DIR)
            with os.fdopen(fd, "w") as stream:
                json.dump(identity, stream)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(stage, path)
        return _svc_up_locked(req)


def _service_container(job, name, image, args, labels):
    found = _docker("inspect", "--format", "{{json .}}", name)
    if found.returncode == 0:
        record = json.loads(found.stdout)
        config = record["Config"]
        if (config.get("Labels", {}).get("cr.job") != job or config.get("Labels", {}).get("cr.e2e") != "1"
                or config.get("Image") != image):
            raise RuntimeError("container ownership mismatch: " + name)
        if record["State"]["Running"]:
            return
        result = _docker("start", name)
    else:
        result = _docker("run", "-d", "--name", name, *labels, *args)
    if result.returncode:
        raise RuntimeError("service container start failed: " + name)


def _svc_up_locked(req):
    """stdin {job, bind_ip, allow:[ip], docker_start:[...]} -> per-job postgres:16 + redis:7 containers (127.0.0.1 only on
    this host) and a relay bound to bind_ip that only accepts the allowed peers. Prints {"pg": ip:port, "redis": ip:port}."""
    job, bind, allow = req["job"], req["bind_ip"], req["allow"]
    if _docker("info", "--format", "{{.ServerVersion}}").returncode != 0:
        if not req.get("docker_start"):   # another service on the mini owns Colima starts
            raise RuntimeError("docker daemon not running on this mini; the router does not start Colima")
        subprocess.run(req["docker_start"], env=dict(os.environ, PATH=SYS_PATH), stdout=sys.stderr, check=True)
    name = "cr-e2e-" + job
    lab = ["--label", "cr.e2e=1", "--label", "cr.job=" + job, "--label", "cr.created=%d" % time.time()]
    t0 = time.time()
    _service_container(job, name + "-pg", "postgres:16-alpine", ["-e", "POSTGRES_USER=test", "-e", "POSTGRES_PASSWORD=test",
                 "-e", "POSTGRES_DB=" + SITE["e2e_db"], "--tmpfs", "/var/lib/postgresql/data:rw", "-p", "127.0.0.1::5432",
                 "postgres:16-alpine", "-c", "fsync=off", "-c", "max_connections=200"], lab)
    _service_container(job, name + "-redis", "redis:7-alpine", ["-p", "127.0.0.1::6379", "redis:7-alpine",
                 "redis-server", "--save", "", "--appendonly", "no"], lab)
    pg_local = _docker("port", name + "-pg", "5432/tcp").stdout.split()[0]
    rd_local = _docker("port", name + "-redis", "6379/tcp").stdout.split()[0]
    for _ in range(240):
        if _docker("exec", name + "-pg", "pg_isready", "-h", "127.0.0.1", "-U", "test", "-d", SITE["e2e_db"]).returncode == 0:
            break
        time.sleep(0.25)
    else:
        raise SystemExit("postgres did not become ready")
    info = os.path.join(SVC_DIR, job + ".json")
    ready = None
    try:
        with open(info) as stream:
            ready = json.load(stream)
        os.kill(ready["pid"], 0)
    except (OSError, ValueError, KeyError):
        ready = None
    relay_pid = ready["pid"] if ready else None
    if ready is None:
        with open(os.path.join(SVC_DIR, job + ".log"), "a") as errors:
            relay = subprocess.Popen(["/usr/bin/python3", os.path.abspath(__file__), "relay", job, bind, ",".join(allow), pg_local, rd_local],
                                     stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=errors, start_new_session=True)
            relay_pid = relay.pid
    for _ in range(100):
        if os.path.exists(info):
            with open(info) as stream:
                j = json.load(stream)
            if j.get("pid") != relay_pid:
                try:
                    with open(os.path.join(SVC_DIR, job + ".relay.lock")) as stream:
                        if int(stream.read()) != j["pid"]:
                            raise ValueError("relay ownership changed")
                    os.kill(j["pid"], 0)
                except (OSError, ValueError, KeyError):
                    time.sleep(0.1)
                    continue
            return {"pg": "%s:%d" % (bind, j["ports"][0]), "redis": "%s:%d" % (bind, j["ports"][1]),
                              "pg_local": pg_local, "redis_local": rd_local,
                              "ready_s": round(time.time() - t0, 1), "containers": [name + "-pg", name + "-redis"]}
        time.sleep(0.1)
    raise SystemExit("relay did not start")


# ====================== warm Git mirrors ======================
# <BASE>/mirrors/<owner>__<repo>.git is a bare, shallow-grafted mirror that heavy on the caller fills on demand:
#   ensure   -> has the commit? else (first time) hash an existing copy of the same repo into the object store
#               (no Wi-Fi bytes), then report which of the commit's objects are missing
#   ingest   -> index the pack of missing objects heavy rsynced to mirrors/incoming/, keep a ref, graft shallow
#   checkout -> materialise the commit into wt/<name> with a persistent index in <copy>/.heavy/git-index, so a
#               reused copy only rewrites the paths that changed; the caller then rsyncs only the uncommitted delta
GIT_SEED_REF_KEEP = 60
GIT_SEED_STATE = "git-seed"
GIT_SEED_INDEX = "git-index"


def git_seed_mirror_path(key):
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,80}__[A-Za-z0-9._-]{1,120}", key) or ".." in key:
        raise ValueError("invalid mirror key")
    return os.path.join(BASE, "mirrors", key + ".git")


def git_seed_mirror(key):
    path = git_seed_mirror_path(key)
    if not os.path.isdir(path):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        subprocess.run(["git", "init", "-q", "--bare", path], check=True, capture_output=True, timeout=120)
        for key, value in (("gc.auto", "2000"), ("core.checkStat", "minimal"), ("core.trustctime", "false")):
            subprocess.run(["git", "--git-dir=" + path, "config", key, value], check=True, capture_output=True, timeout=60)
    return path


def git_seed_run(mirror, args, timeout=900, env=None, work_tree=None, **kw):
    command = ["git", "--git-dir=" + mirror] + (["--work-tree=" + work_tree] if work_tree else []) + list(args)
    full = dict(os.environ, GIT_OPTIONAL_LOCKS="0", GIT_TERMINAL_PROMPT="0")
    full.update(env or {})
    result = subprocess.run(command, capture_output=True, timeout=timeout, env=full, **kw)
    if result.returncode:
        raise RuntimeError("git %s failed (%d): %s" % (args[0], result.returncode, " ".join(result.stderr.decode("utf-8", "replace").split())[-300:]))
    return result


def git_seed_missing(mirror, shas):
    if not shas:
        return []
    out = git_seed_run(mirror, ["cat-file", "--batch-check=%(objectname) %(objecttype)"], input=("\n".join(shas) + "\n").encode(), timeout=600).stdout
    return [line.split()[0] for line in out.decode("ascii", "replace").splitlines() if line.endswith(" missing")]


def git_seed_copy_candidates(sources):
    """Copies in wt/ whose .heavy/source is one of the caller worktrees of the same repo, newest first."""
    found = []
    for path in glob.glob(os.path.join(BASE, "wt", "*")):
        try:
            src = open(os.path.join(path, ".heavy", "source")).read().strip()
        except OSError:
            continue
        if src in sources and os.path.isdir(path):
            found.append((last_used(path), path))
    return [p for _, p in sorted(found, reverse=True)]


def git_seed_rel_ok(rel):
    parts = rel.split("/")
    return bool(rel) and not rel.startswith("/") and ".." not in parts and "" not in parts and parts[0] not in (".heavy", ".git")


# ====================== --remote-ref ======================
# heavy --remote-ref has no tree on the laptop. The copy wt/<repo>-rr-<hash> only ever holds checkouts of commits:
#   checkout (remote_ref) -> remove the copy's .git and the last job's inputs, check the commit out (as for a seed),
#               remove files that are not in the commit and not ignored (node_modules and .heavy stay), then
#               rr_checkout_tree: the tree id of the files as they lie in the copy, or the paths that differ
#   remote-ref-inputs     -> write each input at its path (no link out of the copy), check its SHA-256 in the tree
#   run (header remote_ref) -> the same SHA-256 check just before the command; a failure prints
#               HEAVY-REMOTE-REF-REFUSED reason=<reason> and ends with 75 before the command
RR_INPUTS_LIST = "remote-ref-inputs.json"


class RemoteRefRefused(Exception):
    def __init__(self, reason, path=""):
        super().__init__("%s %s" % (reason, path))
        self.reason, self.path = reason, path


def rr_rel_ok(rel):
    if not isinstance(rel, str) or not rel or rel.startswith("/") or any(c in rel for c in "\0\n\r"):
        return False
    parts = rel.split("/")
    return all(part not in ("", ".", "..") for part in parts) and ".git" not in parts and parts[0] != ".heavy"


def rr_inside(root, path):
    return path == root or path.startswith(root + os.sep)


def rr_input_target(wt, rel, create=True):
    """-> the path of input rel in the copy wt. Missing parent folders are made (create). RemoteRefRefused
    input_path when a parent is not a folder or resolves outside the copy (a link out of the tree), or when the
    path itself is a link or a folder."""
    if not rr_rel_ok(rel):
        raise RemoteRefRefused("input_path", str(rel)[:200])
    root = os.path.realpath(wt)
    current = root
    parts = rel.split("/")
    for part in parts[:-1]:
        current = os.path.join(current, part)
        if not os.path.lexists(current):
            if not create:
                raise RemoteRefRefused("input_path", rel)
            os.mkdir(current)
        elif not os.path.isdir(current):
            raise RemoteRefRefused("input_path", rel)
        current = os.path.realpath(current)
        if not rr_inside(root, current):
            raise RemoteRefRefused("input_path", rel)
    target = os.path.join(current, parts[-1])
    if os.path.islink(target) or os.path.isdir(target):
        raise RemoteRefRefused("input_path", rel)
    return target


def rr_file_sha256(path):
    """SHA-256 of the regular file at path (a link is not followed), or None."""
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    except OSError:
        return None
    digest = hashlib.sha256()
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            return None
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def rr_write_input(target, data):
    tmp = "%s.heavy-input-%d" % (target, os.getpid())
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o644)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
        os.replace(tmp, target)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def rr_verify_inputs(wt, inputs):
    """-> None, or (reason, path) for the first input that is not in the copy with its SHA-256."""
    for item in inputs or []:
        rel = item.get("path") if isinstance(item, dict) else None
        try:
            target = rr_input_target(wt, rel, create=False)
        except RemoteRefRefused as refusal:
            return refusal.reason, refusal.path
        except OSError:
            return "input_path", str(rel)
        if rr_file_sha256(target) != item.get("sha256"):
            return "input_mismatch", rel
    return None


def rr_remove_path(path):
    if os.path.islink(path) or (os.path.lexists(path) and not os.path.isdir(path)):
        os.unlink(path)
    elif os.path.isdir(path):
        shutil.rmtree(path)


def rr_prepare_copy(dest, keep_git=False):
    """Before the checkout: the copy has no .git (a job's own `git init` stays out of the next job), and the inputs
    of the last job are gone even when they lie in an ignored folder. -> count of removed paths."""
    removed = 0
    if not keep_git and os.path.lexists(os.path.join(dest, ".git")):
        rr_remove_path(os.path.join(dest, ".git"))
        removed += 1
    listing = os.path.join(dest, ".heavy", RR_INPUTS_LIST)
    try:
        with open(listing) as stream:
            previous = json.load(stream)
    except (OSError, ValueError):
        previous = []
    root = os.path.realpath(dest)
    for rel in previous if isinstance(previous, list) else []:
        if not rr_rel_ok(rel):
            continue
        path = os.path.join(dest, rel)
        if not rr_inside(root, os.path.realpath(os.path.dirname(path))):
            continue
        if os.path.islink(path) or os.path.isfile(path):
            os.unlink(path)
            removed += 1
            parent = os.path.dirname(path)
            while os.path.realpath(parent) != root:
                try:
                    os.rmdir(parent)
                except OSError:
                    break
                parent = os.path.dirname(parent)
    try:
        os.unlink(listing)
    except OSError:
        pass
    return removed


def rr_clean_copy(mirror, dest, index, legacy_dependencies=True, keep_git=False):
    """Remove the files of the copy that are not in its index and not ignored (outputs of earlier jobs). Ignored
    files stay (node_modules, build output), as in every copy; .heavy and every node_modules folder stay always."""
    excludes = ["-e", "/.git"] if keep_git else []
    for pattern in copy_git_excludes(dest, legacy_dependencies):
        excludes += ["-e", pattern]
    git_seed_run(mirror, ["-c", "core.excludesFile=/dev/null", "clean", "-ffdq"] + excludes, work_tree=dest,
                 env={"GIT_INDEX_FILE": index}, timeout=900)


RR_HASH_WORKERS = 8       # parallel `git hash-object` readers of the tree check (one Git hashes one file at a time)


def rr_parallel_match(mirror, dest, sha, timeout=600):
    """True only when each entry of the commit's tree lies in dest with its object ID, type and executable bit:
    regular files hashed by `git hash-object` (the same attribute conversion as `update-index --refresh`) in up
    to RR_HASH_WORKERS processes at once, links compared by their target. False on any difference, a submodule,
    a path that `--stdin-paths` cannot carry, or an error; the caller then runs the serial check, which names the
    changed paths. Files that are not in the commit are the caller's own check."""
    try:
        listing = git_seed_run(mirror, ["ls-tree", "-r", "-z", "--full-tree", sha], timeout=120).stdout
        mode_bit = subprocess.run(["git", "--git-dir=" + mirror, "config", "--bool", "core.fileMode"],
                                  capture_output=True, timeout=30).stdout.strip() != b"false"
        files = []
        folders = set()
        root = os.path.realpath(dest)
        for entry in listing.split(b"\0"):
            if not entry:
                continue
            fields, name = entry.split(b"\t", 1)
            mode, kind, oid = fields.split(b" ")
            if kind != b"blob" or b"\n" in name or name.startswith(b"/"):
                return False
            folder = os.path.dirname(os.fsdecode(name))
            if folder and folder not in folders:
                if os.path.realpath(os.path.join(root, folder)) != os.path.join(root, folder):
                    return False                          # a link on the way: Git sees the path as gone
                folders.add(folder)
            path = os.path.join(os.fsencode(root), name)
            st = os.lstat(path)
            if mode == b"120000":
                target = os.readlink(path)
                header = b"blob %d\0" % len(target)
                if not stat.S_ISLNK(st.st_mode) or hashlib.sha1(header + target).hexdigest().encode() != oid:
                    return False
                continue
            if mode not in (b"100644", b"100755") or not stat.S_ISREG(st.st_mode):
                return False
            if mode_bit and bool(st.st_mode & 0o100) != (mode == b"100755"):
                return False
            files.append((name, oid))
        if not files:
            return True
        groups = [files[i::RR_HASH_WORKERS] for i in range(min(RR_HASH_WORKERS, len(files)))]
        command = ["git", "--git-dir=" + mirror, "--work-tree=" + dest, "hash-object", "--stdin-paths"]
        env = dict(os.environ, GIT_OPTIONAL_LOCKS="0", GIT_TERMINAL_PROMPT="0")
        results = [False] * len(groups)

        def hash_group(number):
            group = groups[number]
            try:
                result = subprocess.run(command, cwd=dest, env=env, input=b"".join(name + b"\n" for name, _ in group),
                                        capture_output=True, timeout=timeout)
            except (OSError, subprocess.SubprocessError):
                return
            results[number] = result.returncode == 0 and result.stdout.split() == [oid for _, oid in group]
        threads = [threading.Thread(target=hash_group, args=(number,), daemon=True) for number in range(len(groups))]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout + 5)
        return all(results) and not any(thread.is_alive() for thread in threads)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        return False


def rr_checkout_tree(mirror, dest, sha, timeout=1500, legacy_dependencies=True, keep_git=False):
    """The tree id of the files in dest, read from the files themselves: every file hashed in parallel against the
    commit's tree (rr_parallel_match), else a new index from the commit (no stat data, so `update-index --refresh`
    hashes every file) and no difference between the index and the files (diff-files); then no file that is not in
    the commit and not ignored (ls-files --others). Only then write-tree.
    -> (tree or None, changed paths, extra paths); the path lists are complete."""
    index = os.path.join(dest, ".heavy", "rr-verify.index")
    for name in (index, index + ".lock"):
        try:
            os.unlink(name)
        except OSError:
            pass
    env = {"GIT_INDEX_FILE": index}
    try:
        git_seed_run(mirror, ["read-tree", sha], env=env, timeout=300)
        if rr_parallel_match(mirror, dest, sha):
            changed = []
        else:
            subprocess.run(["git", "--git-dir=" + mirror, "--work-tree=" + dest, "update-index", "-q", "--refresh"],
                           capture_output=True, timeout=timeout, env=dict(os.environ, GIT_INDEX_FILE=index, GIT_OPTIONAL_LOCKS="0"))
            changed = [p.decode("utf-8", "surrogateescape") for p in git_seed_run(
                mirror, ["diff-files", "--name-only", "-z"], work_tree=dest, env=env, timeout=600).stdout.split(b"\0") if p]
        excludes = ["--exclude=" + pattern for pattern in copy_git_excludes(dest, legacy_dependencies)]
        if keep_git:
            excludes.append("--exclude=/.git")
        extra = [p.decode("utf-8", "surrogateescape") for p in git_seed_run(
            mirror, ["-c", "core.excludesFile=/dev/null", "ls-files", "--others", "--exclude-standard", "-z"] + excludes,
            work_tree=dest, env=env, timeout=600).stdout.split(b"\0") if p]
        if changed or extra:
            return None, changed, extra
        tree = git_seed_run(mirror, ["write-tree"], env=env, timeout=300).stdout.decode("ascii").strip()
        return tree, [], []
    finally:
        for name in (index, index + ".lock"):
            try:
                os.unlink(name)
            except OSError:
                pass


def cmd_remote_ref_inputs():
    """stdin {"wt_name", "inputs": [{"path", "sha256", "data" (base64)}]} -> one JSON line: status ok and the
    count written, or status refused with reason (input_path, input_mismatch) and path."""
    req = json.load(sys.stdin)
    ensure_dirs()
    with checkout_copy_lock(req):
        return write_remote_ref_inputs(req)


def write_remote_ref_inputs(req):
    name = str(req.get("wt_name") or "")
    if not re.fullmatch(r"[A-Za-z0-9._-]+", name) or name.startswith("."):
        raise ValueError("invalid copy name")
    print(json.dumps(rr_write_inputs(os.path.join(BASE, "wt", name), req.get("inputs"))))


def rr_write_inputs(wt, items):
    """Write each input {"path", "sha256", "data" (base64)} into the copy wt and check its SHA-256 there.
    -> {"status": "ok", "written": n} or {"status": "refused", "reason", "path"}. ValueError for a missing copy."""
    heavy_dir = os.path.join(wt, ".heavy")
    if os.path.islink(heavy_dir) or not os.path.isdir(wt):
        raise ValueError("copy missing")
    os.makedirs(heavy_dir, exist_ok=True)
    items = items or []
    with open(os.path.join(heavy_dir, RR_INPUTS_LIST + ".tmp"), "w") as stream:     # first: the next job removes them
        json.dump([item.get("path") for item in items if isinstance(item, dict) and rr_rel_ok(item.get("path"))], stream)
    os.replace(os.path.join(heavy_dir, RR_INPUTS_LIST + ".tmp"), os.path.join(heavy_dir, RR_INPUTS_LIST))
    out = {"status": "ok", "written": 0}
    try:
        for item in items:
            rel = item.get("path")
            try:
                data = base64.b64decode(item.get("data") or "", validate=True)
            except (ValueError, TypeError):
                raise RemoteRefRefused("input_mismatch", str(rel))
            if hashlib.sha256(data).hexdigest() != item.get("sha256"):
                raise RemoteRefRefused("input_mismatch", str(rel))
            try:
                target = rr_input_target(wt, rel)
                rr_write_input(target, data)
            except OSError:
                raise RemoteRefRefused("input_path", str(rel))
            if rr_file_sha256(target) != item.get("sha256"):
                raise RemoteRefRefused("input_mismatch", str(rel))
            out["written"] += 1
    except RemoteRefRefused as refusal:
        out.update(status="refused", reason=refusal.reason, path=refusal.path)
    return out


# ---- per-job copies ----
# A job copy wt/ovl-<job> is an APFS clone of the clean tree of the commit (trees/<key>/<sha>, checked out once from
# the host mirror and never written again). The copy is removed when heavy acknowledges the job's outputs, or by the
# cleanup reaper. Off unless the caller sends overlay.enabled true for this host and repository.
OVERLAY_PREFIX = "ovl-"
OVERLAY_DIR = os.path.join(BASE, "ovl")
TREES_DIR = os.path.join(BASE, "trees")
OVERLAY_LOG = os.path.join(BASE, "overlay.jsonl")
OVERLAY_DEFAULTS = {"trees_cap_gb": 10.0, "tree_idle_h": 1.0, "release_after_s": 600.0}


class OverlayError(RuntimeError):
    pass


def overlay_rule(source=None):
    """{enabled, trees_cap_gb, tree_idle_h, release_after_s} from the request/header key `overlay`. Off unless
    sent with enabled true, and never off macOS."""
    given = (source or {}).get("overlay") if isinstance(source, dict) else None
    rule = dict(OVERLAY_DEFAULTS, enabled=False)
    if isinstance(given, dict):
        rule["enabled"] = given.get("enabled") is True and sys.platform == "darwin"
        for key in ("trees_cap_gb", "tree_idle_h", "release_after_s"):
            value = given.get(key)
            if isinstance(value, (int, float)) and not isinstance(value, bool) and 0 <= value <= 10000:
                rule[key] = float(value)
    return rule


def overlay_copy_name(name):
    return bool(re.fullmatch(r"ovl-[A-Za-z0-9._-]+", str(name or "")))


@contextmanager
def router_log_lock(path, nonblocking=False):
    fd = os.open(path + ".lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | (fcntl.LOCK_NB if nonblocking else 0))
        yield


@contextmanager
def router_log_stream(path):
    with nullcontext() if LINUX else router_log_lock(path):
        with open(path, "a") as stream:
            yield stream


def rotate_mac_audit_logs(max_bytes, dry=False):
    """Cap router telemetry and retain one complete previous file per stream."""
    out = {"rotated": [], "errors": []}
    for path in (OVERLAY_LOG, CONTAIN_LOG, os.path.join(BASE, "removed.log"),
                 os.path.join(BASE, "storage-warm.jsonl")):
        try:
            if os.lstat(path).st_size < max_bytes:
                continue
            with nullcontext() if dry else router_log_lock(path, nonblocking=True):
                current = os.lstat(path)
                archive = path + ".1"
                if not stat.S_ISREG(current.st_mode) or current.st_uid != os.getuid() or current.st_size < max_bytes:
                    continue
                if os.path.lexists(archive):
                    previous = os.lstat(archive)
                    if not stat.S_ISREG(previous.st_mode) or previous.st_uid != os.getuid():
                        continue
                if contains_mount(path) or contains_mount(archive):
                    continue
                opened = process_copy_paths([path, archive])
                if opened is None or opened:
                    continue
                if not dry:
                    os.replace(path, archive)
                out["rotated"].append({"name": os.path.basename(path), "bytes": current.st_size})
        except (FileNotFoundError, BlockingIOError):
            continue
        except (OSError, ValueError, subprocess.SubprocessError) as error:
            out["errors"].append("%s: %s" % (path, error))
    return out


def overlay_log(row):
    row = dict(row, ts=time.time(), host=HOSTLABEL)
    try:
        with router_log_stream(OVERLAY_LOG) as stream:
            stream.write(json.dumps(row) + "\n")
    except OSError:
        pass


def mountinfo():
    """[(mount point, fstype, super options)] of the host mount namespace (this process's view)."""
    out = []
    try:
        with open("/proc/self/mountinfo") as stream:
            for line in stream:
                left, _, right = line.partition(" - ")
                fields, tail = left.split(), right.split()
                if len(fields) < 5 or len(tail) < 3:
                    continue
                point = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), fields[4])
                out.append((point, tail[0], tail[2]))
    except OSError:
        pass
    return out


def mounts_under(path):
    """Mount points at or under path, deepest first."""
    path = os.path.realpath(path).rstrip("/")
    found = [m[0] for m in mountinfo() if m[0] == path or m[0].startswith(path + "/")]
    return sorted(set(found), key=lambda p: -p.count("/"))


def lower_in_use(path):
    """True while an overlay mount names path (or a folder in it) in its lowerdir."""
    path = os.path.realpath(path).rstrip("/")
    for _, fstype, options in mountinfo():
        if fstype != "overlay":
            continue
        for option in options.split(","):
            # lowerdir=a:b from mount(8); lowerdir+=a, one per layer, from a mount made with layer file descriptors
            if option.startswith("lowerdir="):
                lowers = option[len("lowerdir="):].split(":")
            elif option.startswith("lowerdir+="):
                lowers = [option[len("lowerdir+="):]]
            else:
                continue
            for lower in lowers:
                if lower == path or lower.startswith(path + "/"):
                    return True
    return False


# The runner's only privileged file operations go through one root-owned helper (heavy_root_helper.py, installed at
# ROOT_HELPER with a root-owned config and one sudoers line). The helper checks each path itself and opens it without
# symlinks. With no helper installed, Linux refuses these operations (no raw sudo rm).
ROOT_HELPER = "/usr/local/libexec/heavy/root-helper"


def root_helper_ready(path=None):
    """The helper is a root-owned executable file that no other user can write."""
    try:
        st = os.stat(path or ROOT_HELPER)
    except OSError:
        return False
    return stat.S_ISREG(st.st_mode) and st.st_uid == 0 and not st.st_mode & 0o022 and bool(st.st_mode & 0o100)


def root_helper(args, timeout=120):
    """Run `sudo -n ROOT_HELPER args...` -> CompletedProcess; returncode 127 when the helper is not installed."""
    if not root_helper_ready():
        message = "root helper %s is not installed; refusing privileged %s" % (ROOT_HELPER, args[0])
        log(message)
        return subprocess.CompletedProcess(["/usr/bin/sudo", "-n", ROOT_HELPER] + list(args), 127, "", message)
    return subprocess.run(["/usr/bin/sudo", "-n", ROOT_HELPER] + list(args), capture_output=True, text=True,
                          timeout=timeout, stdin=subprocess.DEVNULL)


def real_parent(path):
    """path with its folder resolved and its last component kept (the helper refuses a symlink there)."""
    path = os.path.abspath(path)
    return os.path.join(os.path.realpath(os.path.dirname(path)), os.path.basename(path))


def overlay_path_ok(*paths):
    """Every overlay path lies in the router base (by its own name: nmcache may be a link to another volume) and
    has no character that the mount options would read as a separator."""
    for path in paths:
        here, real = os.path.abspath(path), os.path.realpath(path)
        if not here.startswith(os.path.abspath(BASE) + "/") or any(c in p for p in (here, real) for c in ",:\\"):
            raise OverlayError("unsafe overlay path %s" % path)


def clone_base_tree(mirror, sha, folder, part, index):
    """Reuse the latest immutable tree in the same mirror for an exact checkout."""
    candidates = [(overlay_tree_used(entry.path), entry)
                  for entry in os.scandir(folder)
                  if re.fullmatch(r"[0-9a-f]{40}", entry.name) and entry.is_dir(follow_symlinks=False)]
    if not candidates:
        return False
    _, source = max(candidates, key=lambda row: (row[0], row[1].name))
    try:
        # Checkout attributes can alter even files with unchanged object IDs.
        attrs = git_seed_run(mirror, ["diff-tree", "--no-commit-id", "--name-only", "-r", source.name, sha,
                                     "--", ".gitattributes", ":(glob)**/.gitattributes"], timeout=30)
        if attrs.stdout:
            return False
        subprocess.run(clone_tree_cmd(preserve=True) + [source.path + "/", part], capture_output=True,
                       timeout=120, check=True)
        env = {"GIT_INDEX_FILE": index}
        git_seed_run(mirror, ["read-tree", source.name], env=env, timeout=30)
        git_seed_run(mirror, ["update-index", "-q", "--refresh"], work_tree=part, env=env, timeout=120)
        git_seed_run(mirror, ["read-tree", "-m", "-u", source.name, sha], work_tree=part, env=env, timeout=120)
        overlay_log({"event": "clone-base", "tree": os.path.basename(folder) + "/" + sha, "from": source.name})
        return True
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        overlay_log({"event": "clone-base-fallback", "reason": str(error)[-200:]})
        shutil.rmtree(part, ignore_errors=True)
        for path in (index, index + ".lock"):
            if os.path.lexists(path):
                os.unlink(path)
        return False


def ensure_tree(mirror, key, sha, *, lock_wait=None):
    """trees/<key>/<sha>: the commit's files, checked out once from the host mirror (the same read-tree and
    checkout-index as a copy, so attributes and modes match), then only read. -> (path, seconds built or 0)."""
    if not re.fullmatch(r"[0-9a-f]{40}", sha) or not re.fullmatch(r"[A-Za-z0-9._-]+__[A-Za-z0-9._-]+", key):
        raise OverlayError("invalid tree key")
    folder = os.path.join(TREES_DIR, key)
    dest = os.path.join(folder, sha)
    os.makedirs(folder, exist_ok=True)
    stamp = dest + ".used"
    if os.path.isdir(dest):
        touch(stamp)
        return dest, 0.0
    t0 = time.time()
    with open(os.path.join(folder, "." + sha + ".lock"), "a") as lock:
        before_lock = time.monotonic()
        fcntl.flock(lock, fcntl.LOCK_EX)
        if lock_wait is not None:
            lock_wait.append(time.monotonic() - before_lock)
        if os.path.isdir(dest):
            touch(stamp)
            return dest, 0.0
        part = dest + ".part-%d" % os.getpid()
        index = part + ".index"
        shutil.rmtree(part, ignore_errors=True)
        try:
            env = {"GIT_INDEX_FILE": index}
            if not STORAGE_PRESSURE_POLICY.get("storage_budget") or not clone_base_tree(mirror, sha, folder, part, index):
                os.makedirs(part)
                git_seed_run(mirror, ["read-tree", sha], env=env, timeout=300)
                git_seed_run(mirror, ["checkout-index", "-a", "-f"], work_tree=part, env=env, timeout=1500)
            # the index with the stat data of these files: a copy mounted on the tree starts from it, so its seed
            # checkout compares stat data (mirror core.checkStat minimal) instead of hashing every file again
            subprocess.run(["git", "--git-dir=" + mirror, "--work-tree=" + part, "update-index", "-q", "--refresh"],
                           capture_output=True, timeout=1500, env=dict(os.environ, GIT_INDEX_FILE=index, GIT_OPTIONAL_LOCKS="0"))
            os.replace(index, dest + ".index")
            os.rename(part, dest)
        finally:
            for name in (index, index + ".lock"):
                try:
                    os.unlink(name)
                except OSError:
                    pass
            shutil.rmtree(part, ignore_errors=True)
        touch(stamp)
    return dest, round(time.time() - t0, 2)


def clone_job_copy(name, tree):
    """macOS form of a per-job copy: wt/<name> is an APFS clone (cp -c) of the clean tree of
    the commit; the job writes into its own clone, which is removed at the outputs acknowledgment or by the reaper."""
    if not overlay_copy_name(name):
        raise OverlayError("not an overlay copy name")
    dest = os.path.join(BASE, "wt", name)
    overlay_path_ok(tree, dest)
    if os.path.lexists(dest):
        raise OverlayError("copy %s exists" % name)
    t0 = time.time()
    part = dest + ".part-%d" % os.getpid()
    result = subprocess.run(["/bin/cp", "-cRp", tree + "/", part], capture_output=True, text=True, timeout=900)
    if result.returncode:
        shutil.rmtree(part, ignore_errors=True)
        raise OverlayError("clone failed (%d): %s" % (result.returncode, " ".join(result.stderr.split())[-200:]))
    os.rename(part, dest)
    overlay_log({"event": "clone", "copy": name, "tree": os.path.relpath(tree, TREES_DIR), "s": round(time.time() - t0, 3)})


def du_bytes(path):
    total = 0
    for root, dirs, files in os.walk(path):
        for name in files:
            try:
                total += os.lstat(os.path.join(root, name)).st_blocks * 512
            except OSError:
                pass
    return total


def overlay_release(name, why, dry=False):
    """Unmount an idle overlay copy (node_modules mounts first), then remove its layers
    and the empty mount point. A per-job copy that never got a mount (fallback) is removed too. -> row."""
    if not overlay_copy_name(name):
        raise OverlayError("not an overlay copy name")
    dest = os.path.join(BASE, "wt", name)
    layers = os.path.join(OVERLAY_DIR, name)
    row = {"event": "release", "copy": name, "why": why, "dry": dry}
    if os.path.isdir(layers):
        row["upper_bytes"] = du_bytes(layers)
    if not LINUX and contains_mount(dest):
        row["error"] = "copy contains a mount"
        return row
    if dry:
        row["mounts"] = mounts_under(dest)
        return row
    if mounts_under(dest):
        row["error"] = "still mounted"
        overlay_log(row)
        return row
    if os.path.lexists(dest):
        if os.path.islink(dest):
            os.unlink(dest)
        else:
            remove_runner_directory(dest)
    if os.path.isdir(layers):
        remove_runner_directory(layers)
    overlay_log(row)
    if not LINUX and STORAGE_PRESSURE_POLICY.get("storage_budget"):
        try:
            touch(os.path.join(BASE, "tmp", "mac-storage-release"))
        except OSError:
            pass
    return row


def overlay_release_for_record(record, why):
    name = (record or {}).get("wt_name")
    if overlay_copy_name(name) and name == "ovl-" + record.get("job", ""):
        try:
            release_idle_overlay(name, why)
        except Exception as error:
            log("overlay release %s: %s" % (name, error))


def overlay_runner_gone(job, record):
    runner = record.get("runner_pid")
    if not isinstance(runner, int) or runner <= 0 or pid_alive(runner) or group_alive(record.get("pgid")):
        return False
    return not detached_lease_live(record, time.time(), detached_dir)


def release_idle_overlay(name, why, dry=False, due=None, expire_reservation=False, ended_only=False,
                         caller_owner=None, caller_busy=None):
    """Serialize removal with reservation and output acknowledgment. Keep active mounts and files."""
    job = name[len(OVERLAY_PREFIX):]
    dest = os.path.join(BASE, "wt", name)
    layers = os.path.join(OVERLAY_DIR, name)
    with ExitStack() as locks:
        if dry:
            if lease_held(copy_lock_path(name)) or lease_held(storage_path(job) + ".lock"):
                return None
        else:
            locks.enter_context(copy_reservation_lock(name))
            locks.enter_context(storage_lock(job, wait_s=1 if due is None else 0))
        try:
            with open(storage_path(job)) as stream:
                record = json.load(stream)
        except FileNotFoundError:
            record = None
        if record and record.get("wt_name", name) != name:
            return None
        if ended_only and (not record or record.get("state") not in ("finished", "removed")):
            return None
        if any(row.get("wt_name") == name or row.get("job") == job for row in running_jobs(prune=False)):
            return None
        if record and record.get("state") == "reserved":
            expired = expire_reservation and expired_copy_reservation(
                job, dest, record=record, caller_owner=caller_owner, caller_busy=caller_busy)
            if not expired:
                return None
            if not dry:
                record.update(state="cancelled", finish_reason="copy-in lease expired")
                save_storage(record)
            why = "expired copy-in reservation"
            due = None
        if record and record.get("state") == "running":
            if (due is None or not overlay_runner_gone(job, record) or copy_in_use(dest)
                    or copy_has_process(dest) or (os.path.isdir(layers) and copy_has_process(layers))):
                return None
            # Start the same output grace period as a normal finish. The periodic sweep
            # can recover a killed runner without retiring roots outside BASE.
            if not dry:
                record.update(state="finished", finished_at=time.time(), finish_reason="dead-runner")
                save_storage(record)
            return None
        if due is not None:
            if not due(record):
                return None
        elif not record or copy_collection_pending(record):
            return None
        if not os.path.lexists(dest) and not os.path.lexists(layers):
            return None
        if copy_in_use(dest) or copy_has_process(dest) or (os.path.isdir(layers) and copy_has_process(layers)):
            return None
        result = overlay_release(name, why, dry)
        if not dry and record and copy_collection_pending(record) and not result.get("error"):
            record["copy_outputs_pending"] = False
            save_storage(record)
        return result


FAILED_OUTPUT_TTL_S = 15 * 60
FAILED_OUTPUT_GRACE_S = 12 * 3600


def dispose_failed_outputs(evidence, dry, now):
    """Retire proven superseded copies under the existing ownership and copy leases."""
    result = {"deleted": [], "errors": []}
    for item in evidence:
        if not isinstance(item, dict):
            continue
        job = item.get("job", "")
        kind = item.get("kind")
        witness = item.get("witness", "")
        at = item.get("at")
        expected = item.get("exit")
        if (not isinstance(job, str) or not re.fullmatch(r"[0-9]{14}-[0-9a-f]{4}", job)
                or kind not in ("landed", "rerun") or not isinstance(witness, str)
                or not re.fullmatch(r"[1-9][0-9]*" if kind == "landed" else r"[0-9]{14}-[0-9a-f]{4}", witness)
                or witness == job or type(expected) is not int or expected == 0
                or type(at) not in (float, int) or not 0 < at <= now - FAILED_OUTPUT_TTL_S):
            continue
        name = "ovl-" + job
        path = os.path.join(BASE, "wt", name)
        exit_path = os.path.join(detached_dir(job), "exit")
        source = dict(kind=kind, witness=witness, at=at)
        size = 0

        def due(record):
            nonlocal size
            if (not record or record.get("job") != job or record.get("wt_name") != name
                    or record.get("state") != "finished" or record.get("outputs_saved") is True
                    or not 0 < (record.get("finished_at") or 0) < at
                    or not (copy_collection_pending(record) or record.get("output_disposition") == source)
                    or not os.path.isdir(path) or os.path.islink(path) or contains_mount(path)
                    or not overlay_runner_gone(job, record) or copy_in_use(path) or copy_has_process(path)):
                return False
            flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
            with os.fdopen(os.open(exit_path, flags)) as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode) or int(stream.read(32)) != expected:
                    return False
            size = size_bytes([path], timeout_s=30) or 0
            if not dry:
                record.update(output_disposition=source, copy_outputs_pending=False)
                save_storage(record)
            return True

        try:
            row = release_idle_overlay(name, "superseded failed outputs (%s %s)" % (kind, witness), dry, due)
            if row and not row.get("error"):
                result["deleted"].append(dict(kind="failed-output-copy", name=name, bytes=size,
                                              reason=row["why"], disposition=source))
        except FileNotFoundError:
            continue
        except (OSError, RuntimeError, TypeError, ValueError) as error:
            result["errors"].append("failed output disposition %s: %s" % (job, type(error).__name__))
    return result


COPY_IN_IDLE_S = 3600
CANCELLED_RESERVATION_IDLE_S = 120


def reservation_owner(dest, record=None):
    """Explicit caller host for a reserved copy (record owner_host or regular .heavy/owner_host); never guesses."""
    owner = (record or {}).get("owner_host")
    if isinstance(owner, str) and owner.strip():
        return owner.strip()
    meta = os.path.join(dest, ".heavy")
    tag = os.path.join(meta, "owner_host")
    if os.path.islink(meta) or os.path.islink(tag):
        return None
    try:
        st = os.lstat(tag)
        if not stat.S_ISREG(st.st_mode):
            return None
        with open(tag) as stream:
            value = stream.read().strip()
        return value or None
    except OSError:
        return None


def expired_copy_reservation(job, dest, record=None, caller_owner=None, caller_busy=None):
    """Under both copy locks, retire abandoned copy-ins after the lease interval (or sooner once the owning caller confirms the job is gone)."""
    now = time.time()
    name = os.path.basename(dest)
    owner_confirmed_gone = (isinstance(caller_owner, str) and bool(caller_owner)
                            and caller_busy is not None and name not in caller_busy
                            and reservation_owner(dest, record) == caller_owner)
    idle_s = CANCELLED_RESERVATION_IDLE_S if owner_confirmed_gone else COPY_IN_IDLE_S
    if now - os.lstat(storage_path(job)).st_mtime < idle_s or os.path.islink(dest):
        return False
    if os.path.isdir(dest):
        if (now - cleanup_last_used(dest) < idle_s or copy_in_use(dest) or copy_has_process(dest)
                or contains_mount(dest)):
            return False
    else:
        return False
    return not any(os.path.lexists(path) for path in (*job_roots(job), detached_dir(job)))


def reap_overlays(live, dry=False, rule=None, now=None, trim_trees=True, expire_reservation=False,
                  caller_owner=None, caller_busy=None):
    """cleanup: overlay copies of jobs that are not running, once their outputs are saved or they ended more than
    release_after_s ago (or have no record), are released; layer folders without a copy are removed; trees that no
    mount uses and that were not used for tree_idle_h (or above the cap, oldest first) are removed."""
    rule = rule or overlay_rule({"overlay": {"enabled": True}})
    now = time.time() if now is None else now
    out = {"released": [], "trees_removed": []}
    names = set()
    for folder in (os.path.join(BASE, "wt"), OVERLAY_DIR):
        try:
            names.update(n for n in os.listdir(folder) if overlay_copy_name(n))
        except OSError:
            pass
    running = {j.get("wt_name") for j in running_jobs(prune=False)}
    for name in sorted(names):
        stage = re.fullmatch(r"(ovl-\d{14}-[0-9a-f]{4})\.part-(\d+)", name)
        if not LINUX and stage:
            copy, builder = stage.groups()
            path = os.path.join(BASE, "wt", name)
            try:
                with copy_reservation_lock(copy):
                    if (not os.path.islink(path) and os.path.isdir(path) and copy not in running
                            and not copy_claimed(copy) and now - os.lstat(path).st_mtime >= 3600
                            and not pid_alive(int(builder)) and not contains_mount(path)
                            and not copy_has_process(path)):
                        if not dry:
                            remove_runner_directory(path)
                        out["released"].append({"copy": name, "why": "abandoned APFS clone", "dry": dry})
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
                out.setdefault("errors", []).append("%s: %s" % (name, error))
            continue
        if name in running:
            continue
        job = name[len(OVERLAY_PREFIX):]
        if job in live:
            continue
        try:
            age = now - os.path.getmtime(os.path.join(OVERLAY_DIR, name) if os.path.isdir(os.path.join(OVERLAY_DIR, name))
                                         else os.path.join(BASE, "wt", name))
        except OSError:
            age = 0
        def due(record):
            if record is None:
                return age >= max(1800, rule["release_after_s"])
            if record.get("state") == "cancelled":
                return age >= 60
            ended = record.get("finished_at")
            if copy_collection_pending(record):
                return ended and now - ended >= FAILED_OUTPUT_GRACE_S and not detached_lease_live(record, now, detached_dir)
            return record.get("outputs_saved") or (ended and now - ended >= rule["release_after_s"])
        try:
            result = release_idle_overlay(name, "reaper", dry, due, expire_reservation=expire_reservation,
                                          caller_owner=caller_owner, caller_busy=caller_busy)
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
            out.setdefault("errors", []).append("%s: %s" % (name, error))
            continue
        if result is not None:
            out["released"].append(result)
    if trim_trees:
        out.update(trim_overlay_trees(rule, dry, now))
    return out


def background_disk_command(command):
    if not LINUX and os.path.isfile("/usr/bin/taskpolicy"):
        return ["/usr/bin/taskpolicy", "-b", *command]
    return command


def mac_storage_sizes(paths, timeout=45):
    sizes = {}
    deadline = time.monotonic() + timeout

    def scan(pending):
        remaining = deadline - time.monotonic()
        if not pending or remaining <= 0:
            return
        try:
            result = subprocess.run(background_disk_command(["/usr/bin/du", "-skx", *pending]),
                                    capture_output=True, text=True, timeout=remaining)
            lines = result.stdout.splitlines()
        except subprocess.TimeoutExpired as error:
            output = error.output or b""
            if isinstance(output, bytes):
                output = output.decode(errors="replace")
            # A stopped scan can still report complete sizes for earlier paths.
            lines = output[:output.rfind("\n") + 1].splitlines()
        known = set(pending)
        for row in lines:
            fields = row.split(maxsplit=1)
            if len(fields) == 2 and fields[1] in known and fields[0].isdigit():
                sizes[fields[1]] = int(fields[0]) * 1024

    scan(paths)
    remaining = [path for path in paths if path not in sizes and os.path.lexists(path)]
    for start in range(0, len(remaining), 8):
        scan(remaining[start:start + 8])
    return sizes


def mac_mirror_used_ns(path):
    try:
        return max(os.lstat(path).st_mtime_ns, os.lstat(path + ".used").st_mtime_ns)
    except FileNotFoundError:
        return os.lstat(path).st_mtime_ns


def mac_mirror_has_borrowers():
    if claimed_copies() or running_jobs(prune=False):
        return True
    # A finished copy can retain its Git alternates after the job pin is dropped.
    for copy in glob.glob(os.path.join(BASE, "wt", "*")):
        if not overlay_copy_name(os.path.basename(copy)) and not known_router_copy(copy):
            continue
        if os.path.islink(copy):
            continue
        git = os.path.join(copy, ".git")
        if os.path.lexists(git) and (not os.path.isdir(git) or os.path.realpath(git) != git
                                  or os.path.lexists(os.path.join(git, "objects", "info", "alternates"))):
            return True
    return False


def cmd_mac_mirror_candidates():
    """Dry candidate inventory for a caller with an independent Git source."""
    req = json.load(sys.stdin)
    receipt = verified_mac_storage()
    if (available_storage_bytes() >= int(req["min_free_gb"] * 1e9)
            and receipt.get("used_bytes", 0) <= req["cap_gib"] * 2**30):
        print("{}")
        return
    candidates = {}
    if not mac_mirror_has_borrowers():
        for key in req["keys"]:
            try:
                path = git_seed_mirror_path(key)
                if time.time() - mac_mirror_used_ns(path) / 1e9 < max(1800, req["min_idle_s"]):
                    continue
                snapshot = mac_mirror_snapshot(path, git_seed_run)
                if snapshot is not None:
                    candidates[key] = snapshot
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
                continue
    print(json.dumps(candidates))


@contextmanager
def mac_cleanup_lock(path, dry):
    if dry:
        yield not lease_held(path)
        return
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "a") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        yield True


def retire_mac_mirror(path, used, expected, dry, over_cap):
    disposable = disposable_mirror_name(os.path.basename(path))
    if disposable and not over_cap:
        return False
    with mac_cleanup_lock(path + ".lock", dry) as acquired:
        if not acquired:
            return False
        if mac_mirror_used_ns(path) != used:
            return False
        if disposable:
            if claimed_copies() or running_jobs(prune=False) or copy_borrows_mirror(BASE, path):
                return False
        elif mac_mirror_has_borrowers():
            return False
        if contains_mount(path) or copy_has_process(path):
            return False
        snapshot = mac_mirror_snapshot(path, git_seed_run, inventory=not disposable)
        if snapshot is None or (not disposable and snapshot["fingerprint"] != expected):
            return False
        if not dry:
            _rm_tree_locked(path)
        return True


MAC_STORAGE_REUSE_S = 300
MAC_COPY_IDLE_S = 25 * 3600  # Keep daily jobs warm across small start-time shifts.


def mac_copy_receipts():
    return index_copy_receipts(copy_owner_receipts())


def refresh_mac_copy_size():
    """Refresh a bounded batch of ended copies at low I/O priority, even during work."""
    root = os.path.join(BASE, "wt")
    device = os.stat(BASE).st_dev
    if not os.path.isdir(root) or os.path.islink(root) or os.stat(root).st_dev != device:
        return
    now = time.time()
    receipts, busy = mac_copy_receipts()
    busy.update(job.get("wt_name") for job in running_jobs(prune=False))
    attempts = 0
    ordered = sorted(receipts.items(), key=lambda item: (item[1].get("copy_size_checked_at", 0), item[1]["job"]))
    for name, receipt in ordered:
        finished = mac_copy_finished_at(receipt, now)
        if (name in busy or os.path.basename(name) != name or name.startswith(".")
                or (receipt.get("sizes") or {}).get("copy") is not None or finished is None
                or now - finished < MAC_STORAGE_REUSE_S):
            continue
        path = os.path.join(root, name)
        if (os.path.islink(path) or not os.path.isdir(path)
                or not (overlay_copy_name(name) or known_router_copy(path)) or copy_in_use(path)):
            continue
        before = file_identity(path)
        if before is None or before[0] != device:
            continue
        try:
            used = last_used(path)
            if now - used < MAC_STORAGE_REUSE_S:
                continue
            attempts += 1
            size = mac_storage_sizes([path], timeout=5).get(path)
            job = receipt["job"]
            with storage_lock(job):
                with os.fdopen(os.open(storage_path(job), os.O_RDONLY | os.O_NOFOLLOW)) as stream:
                    current = json.load(stream)
                if (current.get("job") == job and current.get("wt_name") == name
                        and mac_copy_finished_at(current, now) == finished
                        and file_identity(path) == before and last_used(path) == used):
                    current["copy_size_checked_at"] = now
                    sizes = current["sizes"] = current.get("sizes") or {}
                    if sizes.get("copy") is None:
                        sizes["copy"] = size
                    save_storage(current)
        except (OSError, ValueError):
            pass
        if attempts >= 12:
            break


@dataclass(frozen=True)
class MacStorageCandidate:
    kind: str
    path: str
    used: int
    eligible: bool
    size: Optional[int] = None


def mac_copy_owners(names):
    """An unassigned live job prevents safe attribution of an otherwise ownerless copy."""
    owners = {}
    assigned = {}
    for row in copy_owner_receipts(base=BASE):
        name = row.get("wt_name")
        if name:
            assigned[row["job"]] = row.get("lease_s", 1260)
        if name in names:
            owners.setdefault(name, []).append(row)
        elif not name and row.get("state") not in ENDED_STATES:
            raise ValueError("owner without a copy name")
    if mac_detached_active(BASE, time.time(), assigned, unmatched_only=True):
        raise ValueError("detached job without a copy owner")
    for path in glob.glob(os.path.join(BASE, "running", "*.json")):
        try:
            with open(path) as stream:
                record = json.load(stream)
        except FileNotFoundError:
            continue
        if not isinstance(record, dict) or not record.get("wt_name"):
            raise ValueError("running job without a copy name")
        if record["wt_name"] in names:
            owners.setdefault(record["wt_name"], []).append(dict(record, state="reserved"))
    return owners


def mac_copy_activity(records, now):
    """Last completed use, zero for an unclaimed copy, or None for a protected copy."""
    last = 0
    for record in records:
        if record.get("state") == "reserved":
            return None
        job = record["job"]
        directory = detached_dir(job)
        if (detached_lease_live(record, now, detached_dir) or lease_held(storage_path(job) + ".lock")
                or lease_held(os.path.join(directory, "alive")) or lease_held(os.path.join(directory, "lock"))
                or os.path.lexists(os.path.join(BASE, "running", job + ".json"))):
            return None
        if record.get("state") == "running" and mac_owner_ended(record, now, BASE):
            continue
        if record.get("state") == "cancelled":
            last = max(last, os.lstat(storage_path(job)).st_mtime)
            continue
        finished = mac_copy_finished_at(record, now)
        if finished is None:
            if not copy_collection_pending(record):
                return None
            finished = record.get("finished_at")
            if type(finished) not in (int, float) or not 0 < finished <= now - UNACKNOWLEDGED_OUTPUT_RETENTION_S:
                return None
        last = max(last, finished)
    return last


def close_abandoned_claim(record):
    """The caller holds the copy reservation lock. Close expired claims before allowing reuse of this name."""
    job = record["job"]
    with storage_lock(job), open(storage_path(job)) as stream:
        if json.load(stream) != record or detached_lease_live(record, time.time(), detached_dir):
            raise RuntimeError("copy owner changed")
        if record["state"] == "running":
            if not mac_owner_ended(record, time.time(), BASE):
                raise RuntimeError("runner still active")
            record.update(state="finished", finish_reason="dead-runner", finished_at=time.time())
        record["copy_outputs_pending"] = False
        save_storage(record)


def copy_lock_path(name):
    key = hashlib.sha256(name.encode("utf-8", "surrogateescape")).hexdigest()
    return os.path.join(BASE, "owners", ".copy-locks", key + ".lock")


def mac_birth(info):
    return getattr(info, "st_birthtime", 0)


def interrupted_copy(path, start, locks, now, records):
    """A pre-execution failure cannot produce outputs. Prove the directory came from that reservation."""
    root = os.lstat(path)
    born = mac_birth(root)
    if not (stat.S_ISDIR(root.st_mode) and root.st_uid == os.getuid() and root.st_dev == os.stat(BASE).st_dev
            and start <= born <= start + 600 and now - born >= COPY_IN_IDLE_S):
        return False
    if any(not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != root.st_uid
           or info.st_dev != root.st_dev for info in locks):
        return False
    name_lock, job_lock = map(mac_birth, locks)
    if not (0 < name_lock <= job_lock and max(start, born - 5) <= job_lock <= born):
        return False
    # Reservation keeps a stable lock across generations. For an older lock require receipts
    # from the previous generation, all finished and collected before this transfer began.
    if records:
        if mac_copy_activity(records, now) is None:
            return False
        for record in records:
            finished = mac_copy_finished_at(record, now)
            if (not finished or record.get("outputs_saved") is not True or not name_lock <= finished < start
                    or now - os.lstat(storage_path(record["job"])).st_mtime < COPY_IN_IDLE_S):
                return False
    elif job_lock - name_lock > 1:
        return False
    cutoff = min(born + 600, now - COPY_IN_IDLE_S)
    if max(root.st_ctime, root.st_mtime) > cutoff:
        return False
    pending = [path]
    while pending:
        with os.scandir(pending.pop()) as entries:
            for entry in entries:
                info = entry.stat(follow_symlinks=False)
                if (info.st_dev != root.st_dev or info.st_uid != root.st_uid or entry.name.casefold() == ".git"
                        or max(info.st_ctime, info.st_mtime) > cutoff):
                    return False
                if entry.name.casefold() == ".heavy":
                    # A source can itself include copied metadata. Only inert nested markers from
                    # this transfer qualify. Never accept root metadata, a lease, or a lock.
                    if (os.path.dirname(entry.path) == path or not stat.S_ISDIR(info.st_mode)
                            or set(os.listdir(entry.path)) != {"last_used", "source"}):
                        return False
                    for marker in ("source", "last_used"):
                        meta = os.lstat(os.path.join(entry.path, marker))
                        if not stat.S_ISREG(meta.st_mode) or not born <= meta.st_ctime <= cutoff:
                            return False
                if stat.S_ISDIR(info.st_mode):
                    pending.append(entry.path)
                elif not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    return False
    return os.path.samestat(root, os.lstat(path))


def failed_input_matches(path, failure, now, records):
    job, start = failure
    owner = storage_path(job)
    if os.path.lexists(owner) or os.path.lexists(detached_dir(job)):
        return False
    try:
        locks = [os.lstat(copy_lock_path(os.path.basename(path))), os.lstat(owner + ".lock")]
        return interrupted_copy(path, start, locks, now, records)
    except OSError:
        return False


def retire_failed_input(path, failure, dry):
    """Hold the same two locks as reserve_copy_storage without ever creating missing evidence."""
    job, start = failure
    name = os.path.basename(path)
    owner = storage_path(job)
    if (os.path.dirname(path) != os.path.join(BASE, "wt") or os.path.islink(os.path.dirname(path))
            or os.path.islink(os.path.dirname(owner)) or os.path.islink(os.path.dirname(copy_lock_path(name)))):
        return False
    with ExitStack() as stack:
        locks = []
        for key in (copy_lock_path(name), owner + ".lock"):
            try:
                fd = os.open(key, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                lock = stack.enter_context(os.fdopen(fd, "rb"))
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except (FileNotFoundError, BlockingIOError):
                return False
            locks.append(os.fstat(lock.fileno()))
        before = os.lstat(path)
        if (os.path.lexists(owner) or os.path.lexists(detached_dir(job)) or contains_mount(path)
                or not interrupted_copy(path, start, locks, time.time(), mac_copy_owners({name}).get(name, ()))
                or copy_has_process(path) or not os.path.samestat(before, os.lstat(path))):
            return False
        if dry:
            return True
        trash = os.path.join(BASE, "tmp", "trash-%s-%d" % (name, os.getpid()))
        if os.path.lexists(trash):
            raise RuntimeError("retired copy path occupied")
        os.rename(path, trash)
    subprocess.run(RM_TREE + [trash], check=True)
    return True


def mac_storage_candidates(now, req, jobs, out):
    """Measure generated warm storage. CIQ separately reserves space for live jobs."""
    busy = set(req.get("busy", ()))
    busy.update(job.get("wt_name") for job in jobs)
    protected = req.get("wt_prerequisites") or {}
    roots = [os.path.join(BASE, name) for name in ("wt", "trees", "nmcache", "mirrors")]
    device = os.stat(BASE).st_dev

    def directories(root):
        if not os.path.isdir(root) or os.path.islink(root) or os.stat(root).st_dev != device:
            return
        for entry in os.scandir(root):
            try:
                if entry.is_dir(follow_symlinks=False) and entry.stat(follow_symlinks=False).st_dev == device:
                    yield entry
            except FileNotFoundError:
                continue

    copies = list(directories(roots[0]))
    owners = mac_copy_owners({entry.name for entry in copies})
    for entry in copies:
        stage = re.fullmatch(r"(ovl-[0-9]{14}-[0-9a-f]{4})\.part-[1-9]\d*", entry.name)
        overlay = overlay_copy_name(entry.name)
        if not (stage or overlay or known_router_copy(entry.path)):
            failure = (req.get("failed_copy_inputs") or {}).get(entry.name)
            if (failure and entry.name not in busy and entry.name not in protected
                    and now - entry.stat().st_ctime >= COPY_IN_IDLE_S
                    and failed_input_matches(entry.path, failure, now, owners.get(entry.name, ()))):
                yield MacStorageCandidate("failed-input", entry.path, entry.stat().st_ctime_ns, True)
                continue
            out["held"]["protected_or_unknown"] += 1
            continue
        records = owners.get(entry.name, ())
        receipt = max(records, key=lambda row: row["job"], default={})
        size = (receipt.get("sizes") or {}).get("copy")
        if type(size) is not int or size < 0:
            size = None
        finished = mac_copy_activity(records, now)
        if entry.name in busy or entry.name in protected or stage or finished is None or (overlay and not records):
            out["held"]["job_copies"] += 1
            yield MacStorageCandidate("held-copy", entry.path, 0, False, size)
            continue
        used = max(finished, cleanup_last_used(entry.path))
        minimum = max(1800, float(req.get("wt_min_idle_s", 0)))
        if not records or (req.get("mac_maintenance") and not overlay):
            minimum = max(minimum, MAC_COPY_IDLE_S)
        yield MacStorageCandidate("copy", entry.path, int(used * 1e9),
                                  now - used >= minimum and not copy_in_use(entry.path), size)
    for repo in directories(roots[1]):
        if not re.fullmatch(r"[A-Za-z0-9._-]{1,80}__[A-Za-z0-9._-]{1,120}", repo.name) or ".." in repo.name:
            continue
        for entry in directories(repo.path):
            if re.fullmatch(r"[0-9a-f]{40}(?:\.old-\d+)?", entry.name):
                used = overlay_tree_used(entry.path)
                yield MacStorageCandidate("tree", entry.path, used, now - used / 1e9 >= MAC_STORAGE_REUSE_S)
            elif re.fullmatch(r"[0-9a-f]{40}\.part-[1-9]\d*", entry.name):
                yield MacStorageCandidate("tree-stage", entry.path, entry.stat(follow_symlinks=False).st_mtime_ns, True)
    for entry in directories(roots[2]):
        if dependency_cache_entry(entry.name):
            used = cache_last_used(entry.path)
            yield MacStorageCandidate("nmcache", entry.path, int(used * 1e9), now - used >= MAC_STORAGE_REUSE_S)
    for entry in directories(roots[3]):
        if re.fullmatch(r"[A-Za-z0-9._-]{1,80}__[A-Za-z0-9._-]{1,120}\.git", entry.name):
            used = mac_mirror_used_ns(entry.path)
            eligible = disposable_mirror_name(entry.name) or os.path.splitext(entry.name)[0] in (req.get("verified_mirrors") or {})
            yield MacStorageCandidate("mirror", entry.path, used,
                                      eligible and now - used / 1e9 >= max(1800, float(req.get("wt_min_idle_s", 0))))


def retire_mac_copy(path, reason, dry, ended_before, min_idle_s):
    name = os.path.basename(path)
    if overlay_copy_name(name):
        def due(record):
            finished = mac_copy_finished_at(record or {}, time.time())
            return (finished is not None and finished <= ended_before
                    and cleanup_last_used(path) <= ended_before and not os.path.islink(path))
        release = release_idle_overlay(name, reason, dry, due=due, ended_only=True)
        if release and release.get("error"):
            raise RuntimeError(release["error"])
        return bool(release)
    if copy_has_process(path):
        return False
    if dry:
        records = mac_copy_owners({name}).get(name, [])
        finished = mac_copy_activity(records, time.time())
        return (finished is not None and max(finished, cleanup_last_used(path)) <= ended_before
                and known_router_copy(path) and not copy_in_use(path)
                and not lease_held(copy_lock_path(name))
                and not contains_mount(path))
    rm_tree(path, min_idle_s=min_idle_s, ended_before=ended_before)
    return True


def trim_mac_storage(budget, req, jobs, dry=False):
    """One LRU for generated Mac storage. APFS clones make du an upper bound on physical use."""
    now = time.time()
    cap = int(budget["warm_gib"] * 2**30)
    floor = int(float(req.get("min_free_gb", 0)) * 1e9)
    dependency_floor = int(float(req.get("dependency_floor_gb", req.get("min_free_gb", 0))) * 1e9)
    if floor and STORAGE_PRESSURE_POLICY.get("enabled"):
        dependency_floor = max(dependency_floor, int(storage_admission_floor(STORAGE_PRESSURE_POLICY, jobs) * 1e9))
    floor = max(floor, dependency_floor)
    initial_free = available_storage_bytes()
    out = {"cap_bytes": cap, "floor_bytes": floor, "free_bytes_before": initial_free,
           "held": {"protected_or_unknown": 0, "job_copies": 0}, "allocated_bytes": {}, "deleted": [], "errors": []}
    cached = verified_mac_storage() if not dry else None
    if (cached and not req.get("mac_maintenance") and initial_free >= floor
            and cached.get("cap_bytes") == cap and now - cached["at"] < MAC_STORAGE_REUSE_S):
        return dict(out, reading=cached, cached=True, free_bytes_after=initial_free)
    rows, ineligible_bytes, tree_bytes_by_repo = [], {}, {}
    try:
        candidates = list(mac_storage_candidates(now, req, jobs, out))
        by_kind = {}
        for candidate in candidates:
            if candidate.kind not in ("copy", "held-copy"):
                by_kind.setdefault(candidate.kind, []).append(candidate.path)
        sizes = {}
        deadline = time.monotonic() + 90
        by_kind["copy"] = [c.path for c in candidates if c.kind == "copy" and c.eligible and c.size is None
                           and now - c.used / 1e9 >= MAC_COPY_IDLE_S]
        for kind in ("tree", "tree-stage", "nmcache", "mirror", "copy", "failed-input"):
            remaining = deadline - time.monotonic()
            if by_kind.get(kind) and remaining > 0:
                sizes.update(mac_storage_sizes(by_kind[kind], timeout=min(45, remaining)))
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        out["errors"].append("budget inventory: %s" % error)
        return dict(out, free_bytes_after=available_storage_bytes())
    inventory_complete = True
    recent_tree_bytes = unknown_copies = 0
    for candidate in candidates:
        kind, path = candidate.kind, candidate.path
        copy = kind in ("copy", "held-copy")
        size = candidate.size if copy and candidate.size is not None else sizes.get(path)
        if copy and size is None:
            unknown_copies += 1
        elif size is None:
            if not os.path.lexists(path):
                continue
            out["errors"].append("size unavailable: %s" % path)
            inventory_complete = False
            if kind != "nmcache":
                continue
        measured = size or 0
        out["allocated_bytes"][kind] = out["allocated_bytes"].get(kind, 0) + measured
        if kind in ("tree", "tree-stage"):
            repo = os.path.basename(os.path.dirname(path))
            tree_bytes_by_repo[repo] = tree_bytes_by_repo.get(repo, 0) + measured
        if kind == "tree" and not candidate.eligible:
            recent_tree_bytes += measured
        if candidate.eligible:
            rows.append((kind, path, candidate.used, size))
        else:
            ineligible_bytes[kind] = ineligible_bytes.get(kind, 0) + measured
    remaining_bytes = dict(out["allocated_bytes"])
    total = sum(out["allocated_bytes"].values())
    out["allocated_bytes_before"] = total
    measured_copies = [c.size for c in candidates if c.kind in ("copy", "held-copy") and c.size is not None]
    copy_estimate = median_low(measured_copies) if measured_copies else 0
    out["estimated_bytes_before"] = total + unknown_copies * copy_estimate
    min_idle_s = max(1800, float(req.get("wt_min_idle_s", 0)))
    used_hashes = None
    open_trees = None
    scanned_trees = False
    deadline = time.monotonic() + 45
    idle_s = max(min_idle_s, MAC_COPY_IDLE_S)
    cache_cap = float(req.get("nm_cap_gb", 8)) * 1e9
    # Prefer rebuilding a source copy to reinstalling its dependencies.
    for kind, path, used, size in sorted(rows, key=lambda row: (row[0] == "nmcache", row[2], row[1])):
        free = initial_free if dry else available_storage_bytes()
        over_cap = total + unknown_copies * copy_estimate > cap
        if req.get("measure_only") or time.monotonic() >= deadline:
            break
        idle = kind == "copy" and not overlay_copy_name(os.path.basename(path)) and now - used / 1e9 >= idle_s
        cache_over = kind == "nmcache" and remaining_bytes[kind] > cache_cap
        if not (kind == "failed-input" or idle or cache_over or over_cap or free < floor):
            continue
        if kind == "copy" and size is None and not idle and not over_cap and free >= dependency_floor:
            continue
        reason = "Mac storage budget" if over_cap and (kind != "nmcache" or size is not None) else "CIQ disk headroom"
        if idle:
            reason = "idle copy >= %g h" % (idle_s / 3600)
        elif cache_over:
            reason = "dependency cache over budget"
        try:
            if kind == "nmcache":
                if free >= dependency_floor and not over_cap and not cache_over:
                    break
                if used_hashes is None:
                    used_hashes = nm_hashes_in_use(req.get("wt_prerequisites") or {}, owned_only=True)
                if (size is None and free >= dependency_floor) or os.path.basename(path) in used_hashes:
                    continue
                lock = os.path.join(os.path.dirname(path), "." + os.path.basename(path) + ".lock")
                if lease_held(lock):
                    continue
                if dry:
                    if contains_mount(path) or copy_has_process(path) or lower_in_use(path):
                        continue
                else:
                    rm_tree(path, cache_scan_started=now - MAC_STORAGE_REUSE_S)
            elif kind == "mirror":
                key = os.path.splitext(os.path.basename(path))[0]
                expected = (req.get("verified_mirrors") or {}).get(key)
                if not retire_mac_mirror(path, used, expected, dry, over_cap):
                    continue
            elif kind.startswith("tree"):
                if not scanned_trees:
                    open_trees = process_copy_paths([TREES_DIR])
                    scanned_trees = True
                builder = int(path.rsplit("-", 1)[1]) if kind == "tree-stage" else None
                if builder is not None and now - used / 1e9 < 3600:
                    continue
                if not retire_overlay_tree(path, os.path.basename(os.path.dirname(path)),
                                           used, builder, open_trees, dry,
                                           used_before=now if builder is not None else now - MAC_STORAGE_REUSE_S):
                    continue
            elif kind == "failed-input":
                reason = "interrupted copy-in idle >= %g h" % (COPY_IN_IDLE_S / 3600)
                if not retire_failed_input(path, req["failed_copy_inputs"][os.path.basename(path)], dry):
                    continue
            elif not retire_mac_copy(path, reason, dry, now - (idle_s if idle else min_idle_s),
                                     idle_s if idle else min_idle_s):
                continue
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
            out["errors"].append("%s: %s" % (path, error))
            continue
        measured = size or 0
        total -= measured
        remaining_bytes[kind] -= measured
        if kind == "copy" and size is None:
            unknown_copies -= 1
        if kind in ("tree", "tree-stage"):
            tree_bytes_by_repo[os.path.basename(os.path.dirname(path))] -= size
        out["deleted"].append({"kind": kind, "name": os.path.relpath(path, BASE), "bytes": size,
                               "gb": round(measured / 1e9, 2), "reason": reason})
    out["allocated_bytes_after"] = total
    out["estimated_bytes_after"] = total + unknown_copies * copy_estimate
    out["free_bytes_after"] = available_storage_bytes()
    complete = inventory_complete and unknown_copies == 0
    out["warm_working_set"] = {"recent_tree_bytes": recent_tree_bytes, "unmeasured_copies": unknown_copies,
                               "nmcache_bytes": out["allocated_bytes"].get("nmcache", 0),
                               "allocated_bytes": out["allocated_bytes"],
                               "remaining_bytes": remaining_bytes, "ineligible_bytes": ineligible_bytes,
                               "remaining_tree_bytes_by_repo": tree_bytes_by_repo,
                               "measure_only": bool(req.get("measure_only")),
                               "running_jobs": len(jobs), "complete": complete}
    reading = {"at": time.time(), "inventory_at": now, "used_bytes": total, "cap_bytes": cap,
               "inventory_complete": inventory_complete, "unmeasured_copies": unknown_copies,
               "free_bytes": out["free_bytes_after"], "complete": complete}
    previous = mac_storage_reading()
    out["reading"] = mac_budget_episode(previous, reading, attempted=not dry and not req.get("measure_only"))
    if not complete and (verified := last_complete_mac_storage(previous)):
        reading["last_complete"] = verified
    if not dry:
        path = os.path.join(BASE, "tmp", "mac-storage-budget.json")
        with open(path + ".new", "w") as stream:
            json.dump(out["reading"], stream)
        os.replace(path + ".new", path)
        try:
            with router_log_stream(os.path.join(BASE, "storage-warm.jsonl")) as stream:
                stream.write(json.dumps(dict(out["warm_working_set"], at=reading["at"],
                                             free_bytes=out["free_bytes_after"])) + "\n")
        except OSError:
            pass
    return out


def mac_budget_episode(previous, reading, attempted):
    """Count distinct eligible cleanup receipts. Partial scans and release holds do not add a pass."""
    if reading["complete"] and reading["used_bytes"] <= reading["cap_bytes"]:
        return reading
    if previous.get("cap_bytes") == reading["cap_bytes"]:
        if "episode_start" in previous:
            for field in ("episode_start", "cleanup_passes", "legacy_episode"):
                reading[field] = previous[field]
        elif previous.get("complete") and previous.get("used_bytes", 0) > reading["cap_bytes"]:
            # A continuing episode from a runner that did not yet count cleanup passes.
            reading.update(episode_start=previous["at"], cleanup_passes=0, legacy_episode=True)
    if reading["complete"]:
        reading.setdefault("episode_start", reading["at"])
        reading.setdefault("cleanup_passes", 0)
        reading.setdefault("legacy_episode", False)
        if attempted:
            reading["cleanup_passes"] += 1
    return reading


def available_storage_bytes():
    info = os.statvfs(BASE)
    return info.f_bavail * info.f_frsize


def overlay_tree_used(path, builder=None):
    if builder is None and ".old-" in os.path.basename(path):
        return 0
    if builder is None and os.path.isfile(path + ".used"):
        return os.lstat(path + ".used").st_mtime_ns
    return os.lstat(path).st_mtime_ns


def retire_overlay_tree(entry, key, used, builder, open_trees, dry, used_before=None):
    # Checkout and clone already hold the mirror lock. Keep the lock file stable.
    lock_path = os.path.join(BASE, "mirrors", key + ".git.lock")
    with mac_cleanup_lock(lock_path, dry) as acquired:
        if not acquired:
            return False
        current = overlay_tree_used(entry, builder)
        if (current != used or used_before is not None and current / 1e9 >= used_before
                or builder is not None and pid_alive(builder)
                or os.path.islink(entry) or lower_in_use(entry) or contains_mount(entry)
                or open_trees is None or any(p == entry or p.startswith(entry + os.sep) for p in open_trees)):
            return False
        if not dry:
            # An interrupted remove never exposes a partial base tree to checkout.
            trash = entry if builder is not None or ".old-" in os.path.basename(entry) else entry + ".old-%d" % os.getpid()
            if trash != entry:
                if os.path.lexists(trash):
                    raise RuntimeError("retired tree path occupied")
                with suppress(FileNotFoundError):
                    os.rmdir(entry + ".refs")
                os.rename(entry, trash)
            markers = (".index", ".index.lock") if builder is not None else (".used", ".index")
            for path in (entry + suffix for suffix in markers):
                if os.path.lexists(path):
                    os.unlink(path)
            subprocess.run(["/bin/rm", "-rf", trash], timeout=60, check=True, capture_output=True)
    return True


def _trim_overlay_trees(rule, dry=False, now=None):
    """Trim only generated base trees. The mirror lock protects old and new checkouts through clone/mount.
    APFS allocated bytes are a conservative cache cap, never a claim of bytes reclaimed; report statvfs too."""
    now = time.time() if now is None else now
    out = {"trees_removed": [], "trees_kept_busy": [], "errors": [],
           "trees_cap_gib": rule["trees_cap_gb"], "tree_idle_h": rule["tree_idle_h"]}
    def free_bytes():
        st = os.statvfs(BASE)
        return st.f_bavail * st.f_frsize
    out["free_bytes_before"] = free_bytes()
    trees = []
    staging_bytes = 0
    if os.path.isdir(TREES_DIR) and not os.path.islink(TREES_DIR):
        for key in os.scandir(TREES_DIR):
            if (not key.is_dir(follow_symlinks=False) or ".." in key.name
                    or not re.fullmatch(r"[A-Za-z0-9._-]{1,80}__[A-Za-z0-9._-]{1,120}", key.name)):
                continue
            for entry in os.scandir(key.path):
                part = re.fullmatch(r"[0-9a-f]{40}\.part-([1-9]\d*)", entry.name)
                final = re.fullmatch(r"[0-9a-f]{40}(?:\.old-\d+)?", entry.name)
                if not (part or final) or not entry.is_dir(follow_symlinks=False):
                    continue
                try:
                    size = du_bytes(entry.path)
                    if part:
                        used = entry.stat(follow_symlinks=False).st_mtime_ns
                        staging_bytes += size
                        if now - used / 1e9 >= 3600 and not pid_alive(int(part[1])):
                            trees.append((used, entry.path, key.name, size, int(part[1])))
                    else:
                        used = (0 if ".old-" in entry.name else
                                os.lstat(entry.path + ".used").st_mtime_ns if os.path.isfile(entry.path + ".used")
                                else entry.stat(follow_symlinks=False).st_mtime_ns)
                        trees.append((used, entry.path, key.name, size, None))
                except OSError as error:
                    out["errors"].append(str(error))
    total = sum(row[3] for row in trees if row[4] is None)
    open_trees = [] if LINUX else None
    scanned = LINUX
    out["allocated_bytes_before"] = total
    os.makedirs(os.path.join(BASE, "mirrors"), exist_ok=True)
    out["staging_bytes_before"] = staging_bytes
    for used, entry, key, size, builder in sorted(trees):
        if builder is None and now - used / 1e9 < rule["tree_idle_h"] * 3600 and total <= rule["trees_cap_gb"] * 2**30:
            continue
        if not scanned:
            open_trees = process_copy_paths([TREES_DIR])
            scanned = True
        try:
            if not retire_overlay_tree(entry, key, used, builder, open_trees, dry):
                out["trees_kept_busy"].append(os.path.relpath(entry, TREES_DIR))
                continue
            if builder is None:
                total -= size  # Also advance the simulated LRU in dry-run.
            else:
                staging_bytes -= size
            out["trees_removed"].append(os.path.relpath(entry, TREES_DIR))
        except subprocess.TimeoutExpired as error:
            out["errors"].append("tree removal deferred: %s: %s" % (entry, error))
            break  # Do not spend another minute on each tree of a stalled volume.
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
            out["errors"].append("%s: %s" % (entry, error))
    out["allocated_bytes_after"] = total
    out["staging_bytes_after"] = staging_bytes
    out["free_bytes_after"] = free_bytes()
    overlay_log(dict(out, event="trim-trees", dry=dry))
    return out


def trim_overlay_trees(rule, dry=False, now=None):
    os.makedirs(os.path.join(BASE, "tmp"), exist_ok=True)
    with open(os.path.join(BASE, "tmp", ".tree-trim.lock"), "a") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"trees_removed": [], "skipped": "tree trim already running"}
        return _trim_overlay_trees(rule, dry, now)


def cmd_trim_trees():
    """Independent of the general cleanup lock and its potentially slow legacy Trash purge."""
    req = json.loads(sys.stdin.read() or "{}")
    ensure_dirs()
    rule = overlay_rule(dict(req, overlay=dict(req.get("overlay") or {}, enabled=True)))
    print(json.dumps(trim_overlay_trees(rule, bool(req.get("dry")))))


def mirror_lock_turn(mirror):
    return mirror + ".turn"


def mirror_lock_take(lock, turn_path, mode, deadline, poll_s=0.2):
    """flock the mirror lock in mode (LOCK_SH / LOCK_EX) with a turnstile so a writer is not starved by readers.
    Every taker
    first holds the turnstile (LOCK_EX); a reader drops it as soon as it has its shared lock, a writer keeps it while
    it waits for the readers in flight to finish, so new readers queue behind it. -> None; RuntimeError("mirror busy")
    after the deadline (time.monotonic())."""
    def take(handle, how):
        while True:
            try:
                fcntl.flock(handle, how | fcntl.LOCK_NB)
                return
            except BlockingIOError:
                if time.monotonic() > deadline:
                    raise RuntimeError("mirror busy")
                time.sleep(poll_s)
    with open(turn_path, "a") as turn:
        take(turn, fcntl.LOCK_EX)
        try:
            take(lock, mode)
        finally:
            fcntl.flock(turn, fcntl.LOCK_UN)


@contextmanager
def seed_checkout_lease(req, name):
    mac = not LINUX and overlay_copy_name(name) and STORAGE_PRESSURE_POLICY.get("storage_budget")
    if req.get("action") != "checkout" or not mac:
        yield
        return
    job = name[len(OVERLAY_PREFIX):]
    with storage_lock(job, shared=True, wait_s=5):
        with open(storage_path(job)) as stream:
            record = json.load(stream)
        if record.get("state") != "reserved" or record.get("wt_name") != name:
            raise RuntimeError("copy-in reservation expired")
        yield


def cmd_git_seed():
    req = json.load(sys.stdin)
    ensure_dirs()
    started = time.time()
    action = req.get("action")
    if action == "checkout":
        policy = read_copy_hygiene_policy(BASE)
        if policy is not None:
            if policy.get("git_state") == "required" and (req.get("copy_policy_protocol") != 1 or not req.get("commit_git")):
                raise RuntimeError("copy checkout needs a fresh caller Git descriptor; old .git was not touched")
            req["copy_hygiene"] = policy
    sha = str(req.get("sha") or "")
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise ValueError("invalid commit")
    mirror = git_seed_mirror_path(req["key"])
    os.makedirs(os.path.dirname(mirror), exist_ok=True)
    out = {"action": action, "sha": sha}
    lock_path = mirror + ".lock"
    ovl = overlay_rule(req)
    name0 = str(req.get("wt_name") or "")
    phases = {}
    lock_started = time.monotonic()
    # Copy before mirror: the running job can need the mirror while it holds
    # its copy. Taking these locks in reverse order would deadlock checkout.
    # A fresh per-job overlay copy is this job's alone; its lock file is made inside the copy.
    with seed_checkout_lease(req, name0), ExitStack() as stack:
        fresh_overlay = (action == "checkout" and ovl["enabled"] and overlay_copy_name(name0)
                         and not os.path.lexists(os.path.join(BASE, "wt", name0)))
        if action == "checkout":
            if not fresh_overlay:
                stack.enter_context(checkout_copy_lock(req))
            stack.enter_context(git_seed_checkout_slot(BASE, float(req.get("lock_wait_s", 600))))
        lock = stack.enter_context(open(lock_path, "a"))
        deadline = time.monotonic() + float(req.get("lock_wait_s", 600))
        # A checkout only reads the mirror, so checkouts share its lock (with an exclusive lock, 41 seed processes
        # queued behind one); ingest and an ensure with objects write it and stay exclusive. A first ensure (no
        # objects) only reads the mirror too.
        read_only = action == "checkout" or (action == "ensure" and not req.get("objects"))
        mode = fcntl.LOCK_SH if read_only else fcntl.LOCK_EX
        mirror_lock_take(lock, mirror_lock_turn(mirror), mode, deadline)
        phases["lock_wait_s"] = time.monotonic() - lock_started
        if not os.path.isdir(mirror):
            if mode == fcntl.LOCK_SH:
                # Initialization and retirement use the same exclusive mirror lock.
                fcntl.flock(lock, fcntl.LOCK_UN)
                with time_phase(phases, "lock_wait_s"):
                    mirror_lock_take(lock, mirror_lock_turn(mirror), fcntl.LOCK_EX, deadline)
            git_seed_mirror(req["key"])
        if not LINUX and STORAGE_PRESSURE_POLICY.get("storage_budget"):
            with os.fdopen(os.open(mirror + ".used", os.O_CREAT | os.O_WRONLY | os.O_NOFOLLOW, 0o600), "ab") as used:
                os.utime(used.fileno(), None)
        out["lock_wait_s"] = round(time.time() - started, 1)
        present = (subprocess.run(["git", "--git-dir=" + mirror, "cat-file", "-e", sha + "^{commit}"], capture_output=True, timeout=60).returncode == 0 and
                   subprocess.run(["git", "--git-dir=" + mirror, "cat-file", "-e", sha + "^{tree}"], capture_output=True, timeout=60).returncode == 0)
        if action == "ensure":
            if present:
                out["status"] = "present"
            else:
                objects = req.get("objects") or []
                empty = not glob.glob(os.path.join(mirror, "objects", "pack", "*.pack")) and not glob.glob(os.path.join(mirror, "objects", "??"))
                if objects and empty:                       # first fill: hash a local copy of the repo instead of shipping 1.7 GB
                    for copy in git_seed_copy_candidates(req.get("sources") or [])[:1]:
                        index = os.path.join(mirror, "heavy-import.index")
                        try:
                            git_seed_run(mirror, ["add", "-A", "--ignore-errors", "--", "."], work_tree=copy,
                                         env={"GIT_INDEX_FILE": index}, timeout=1500)
                            out["imported_from"] = os.path.basename(copy)
                        except (subprocess.SubprocessError, OSError) as error:
                            out["import_error"] = str(getattr(error, "stderr", b"") or error)[-200:]
                        finally:
                            for name in (index, index + ".lock"):
                                try:
                                    os.unlink(name)
                                except OSError:
                                    pass
                out["missing"] = git_seed_missing(mirror, objects) if objects else None
                out["status"] = "missing"
        elif action == "ingest":
            pack = os.path.join(BASE, "mirrors", "incoming", os.path.basename(str(req.get("pack") or "")))
            if not present:
                if not os.path.isfile(pack):
                    raise RuntimeError("pack not found")
                with open(pack, "rb") as stream:
                    git_seed_run(mirror, ["index-pack", "--stdin"], stdin=stream, timeout=1800)
            try:
                os.unlink(pack)
            except OSError:
                pass
            still = git_seed_missing(mirror, req.get("objects") or [sha])
            if still:
                raise RuntimeError("%d objects still missing after ingest" % len(still))
            parents = [line.split()[1] for line in git_seed_run(mirror, ["cat-file", "-p", sha], timeout=60).stdout.decode().splitlines()
                       if line.startswith("parent ")]
            if git_seed_missing(mirror, parents):
                shallow = os.path.join(mirror, "shallow")
                known = open(shallow).read().split() if os.path.exists(shallow) else []
                if sha not in known:
                    with open(shallow, "a") as stream:
                        stream.write(sha + "\n")
            git_seed_run(mirror, ["update-ref", "refs/heavy/" + sha, sha], timeout=60)
            refs = git_seed_run(mirror, ["for-each-ref", "--sort=-committerdate", "--format=%(refname)", "refs/heavy/"], timeout=60).stdout.decode().split()
            for ref in refs[GIT_SEED_REF_KEEP:]:
                subprocess.run(["git", "--git-dir=" + mirror, "update-ref", "-d", ref], capture_output=True, timeout=60)
            subprocess.Popen(["git", "--git-dir=" + mirror, "gc", "--auto", "-q"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
            out["status"] = "ingested"
        elif action == "checkout":
            if not present:
                raise RuntimeError("commit not in mirror")
            name = str(req.get("wt_name") or "")
            if not re.fullmatch(r"[A-Za-z0-9._-]+", name) or name.startswith("."):
                raise ValueError("invalid copy name")
            dest = os.path.join(BASE, "wt", name)
            heavy_dir = os.path.join(dest, ".heavy")
            if fresh_overlay:
                try:
                    lock_wait = []
                    with time_phase(phases, "base_checkout_s"):
                        tree, built = ensure_tree(mirror, req["key"], sha, lock_wait=lock_wait)
                    if lock_wait:
                        phases["base_checkout_s"] -= lock_wait[0]
                        phases["lock_wait_s"] += lock_wait[0]
                    with time_phase(phases, "apfs_clone_s"):
                        clone_job_copy(name, tree)
                    out["overlay"] = {"tree_built_s": built}
                    if os.path.isfile(tree + ".index") and req.get("paths") is None:
                        # start as a copy that already holds this commit: the next step is a cheap stat compare
                        os.makedirs(heavy_dir, exist_ok=True)
                        shutil.copyfile(tree + ".index", os.path.join(heavy_dir, GIT_SEED_INDEX))
                        with open(os.path.join(heavy_dir, GIT_SEED_STATE), "w") as stream:
                            json.dump({"sha": sha, "mirror": os.path.basename(mirror), "t": time.time()}, stream)
                except Exception as error:              # a plain per-job copy in the same folder (released the same way)
                    out["overlay_error"] = " ".join(str(error).split())[-200:]
                    overlay_log({"event": "fallback", "copy": name, "error": out["overlay_error"]})
            checkout_started = time.monotonic()
            os.makedirs(heavy_dir, exist_ok=True)
            remote_ref = bool(req.get("remote_ref"))          # a full checkout, then the tree id
            if remote_ref:
                if req.get("paths") is not None:
                    raise ValueError("remote_ref checkout has no paths")
                out["prepared"] = rr_prepare_copy(dest, bool(req.get("commit_git")))
            index = os.path.join(heavy_dir, GIT_SEED_INDEX)
            state_path = os.path.join(heavy_dir, GIT_SEED_STATE)
            env = {"GIT_INDEX_FILE": index}
            try:
                previous = json.load(open(state_path)).get("sha")
            except (OSError, ValueError):
                previous = None
            paths = req.get("paths")                       # snapshot: only these paths are materialised
            if paths is not None:
                paths = [p for p in paths if git_seed_rel_ok(p)]
            if previous and os.path.exists(index) and paths is None:
                mode = "update" if previous != sha else "same"
                git_seed_run(mirror, ["read-tree", "--reset", "-u", sha], work_tree=dest, env=env, timeout=900)
                changed = None
            elif paths is not None:
                mode = "sparse"
                git_seed_run(mirror, ["read-tree", sha], env=env, timeout=300)
                subprocess.run(["git", "--git-dir=" + mirror, "--work-tree=" + dest, "update-index", "-q", "--refresh"],
                               capture_output=True, timeout=1500, env=dict(os.environ, GIT_INDEX_FILE=index, GIT_OPTIONAL_LOCKS="0"))
                stale = git_seed_run(mirror, ["diff-files", "--name-only", "-z", "--", *paths] if len(paths) < 2000 else ["diff-files", "--name-only", "-z"],
                                     work_tree=dest, env=env, timeout=600).stdout
                wanted = set(paths)
                todo = [p for p in stale.split(b"\0") if p and p.decode("utf-8", "surrogateescape") in wanted]
                changed = len(todo)
                if todo:
                    git_seed_run(mirror, ["checkout-index", "-f", "-z", "--stdin"], work_tree=dest, env=env, input=b"\0".join(todo), timeout=1500)
            else:
                mode = "full"
                git_seed_run(mirror, ["read-tree", sha], env=env, timeout=300)
                subprocess.run(["git", "--git-dir=" + mirror, "--work-tree=" + dest, "update-index", "-q", "--refresh"],
                               capture_output=True, timeout=1500, env=dict(os.environ, GIT_INDEX_FILE=index, GIT_OPTIONAL_LOCKS="0"))
                paths = git_seed_run(mirror, ["diff-files", "--name-only", "-z"], work_tree=dest, env=env, timeout=600).stdout
                changed = len([p for p in paths.split(b"\0") if p])
                if changed:
                    git_seed_run(mirror, ["checkout-index", "-f", "-z", "--stdin"], work_tree=dest, env=env, input=paths, timeout=1500)
                subprocess.run(["git", "--git-dir=" + mirror, "--work-tree=" + dest, "update-index", "-q", "--refresh"],
                               capture_output=True, timeout=900, env=dict(os.environ, GIT_INDEX_FILE=index, GIT_OPTIONAL_LOCKS="0"))
            removed = 0
            for rel in list(req.get("remove") or []) + list(req.get("deleted") or []):
                with suppress(ValueError, OSError):
                    os.unlink(copy_path(dest, rel if git_seed_rel_ok(rel) else ""))
                    removed += 1
            phases["base_checkout_s"] = phases.get("base_checkout_s", 0) + time.monotonic() - checkout_started
            if remote_ref:
                proof_started = time.monotonic()
                # Outputs of earlier jobs out, then the tree id of the files as they lie in the copy. This
                # runs before the inputs are written and before the command; heavy compares it with the commit's tree.
                legacy_dependencies = (req.get("copy_hygiene") or {}).get("mode") != "enforce"
                if not legacy_dependencies:
                    # Strict exclusions must use THIS commit, never the prior
                    # manifest's lock files. No shadow/off file-write change.
                    paths = git_seed_run(mirror, ["ls-tree", "-r", "--name-only", "-z", sha], timeout=60).stdout
                    manifest_path = copy_meta(dest, "manifest")
                    fd, stage = tempfile.mkstemp(prefix="manifest-", dir=heavy_dir)
                    with os.fdopen(fd, "w") as stream:
                        json.dump({"files": [os.fsdecode(p) for p in paths.split(b"\0") if p]}, stream)
                    os.replace(stage, manifest_path)
                rr_clean_copy(mirror, dest, index, legacy_dependencies, bool(req.get("commit_git")))
                t_tree = time.time()
                tree, tree_changed, tree_extra = rr_checkout_tree(mirror, dest, sha, legacy_dependencies=legacy_dependencies, keep_git=bool(req.get("commit_git")))
                if tree is None and tree_changed and not tree_extra:
                    # A file that a job changed but whose size and mtime second stayed (core.checkStat=minimal) is
                    # not rewritten by read-tree, and checkout-index -f skips it too (its stat data matches): remove
                    # these files, write them from the commit once and read the tree again.
                    root = os.path.realpath(dest)
                    for rel in tree_changed:
                        path = os.path.join(dest, rel)
                        if git_seed_rel_ok(rel) and rr_inside(root, os.path.realpath(os.path.dirname(path))) and \
                                (os.path.islink(path) or os.path.isfile(path)):
                            os.unlink(path)
                    git_seed_run(mirror, ["checkout-index", "-f", "-z", "--stdin"], work_tree=dest, env=env,
                                 input=b"\0".join(p.encode("utf-8", "surrogateescape") for p in tree_changed), timeout=1500)
                    out["repaired"] = len(tree_changed)
                    tree, tree_changed, tree_extra = rr_checkout_tree(mirror, dest, sha, legacy_dependencies=legacy_dependencies, keep_git=bool(req.get("commit_git")))
                phases["tree_proof_s"] = time.monotonic() - proof_started
                out.update(tree=tree, tree_changed=tree_changed[:5], tree_extra=tree_extra[:5], tree_s=round(time.time() - t_tree, 2))
                if tree is not None and isinstance(req.get("inputs"), list):
                    # the inputs in the same call (no second SSH call and copy-lock scan); after the tree check,
                    # so they are never part of it. heavy still compares the tree id and refuses a mismatch.
                    out["inputs_answer"] = rr_write_inputs(dest, req["inputs"])
                if legacy_dependencies:
                    paths = git_seed_run(mirror, ["ls-tree", "-r", "--name-only", "-z", sha], timeout=60).stdout
                    with open(os.path.join(heavy_dir, "manifest"), "w") as stream:
                        json.dump({"files": [os.fsdecode(p) for p in paths.split(b"\0") if p]}, stream)
            with open(state_path + ".tmp", "w") as stream:
                json.dump({"sha": sha, "mirror": os.path.basename(mirror), "t": time.time()}, stream)
            os.replace(state_path + ".tmp", state_path)
            try:
                open(os.path.join(heavy_dir, "last_used"), "w").write(str(time.time()))
            except OSError:
                pass
            out.update(status="ok", mode=mode, changed=changed, removed=removed, previous=previous)
        else:
            raise ValueError("unknown git-seed action")
    out["s"] = round(time.time() - started, 2)
    out["copy_in_phases"] = {key: round(value, 3) for key, value in phases.items()}
    print(json.dumps(out))


def cmd_relay():
    with open(os.path.join(SVC_DIR, sys.argv[2] + ".relay.lock"), "a+") as lease:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        lease.seek(0)
        lease.truncate()
        lease.write(str(os.getpid()))
        lease.flush()
        _relay_locked()


def _relay_locked():
    import socket
    job, bind, allow = sys.argv[2], sys.argv[3], set(sys.argv[4].split(","))
    targets = [(t.rsplit(":", 1)[0], int(t.rsplit(":", 1)[1])) for t in sys.argv[5:]]
    socks = []
    for _ in targets:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((bind, 0))
        s.listen(64)
        socks.append(s)
    tmp = os.path.join(SVC_DIR, job + ".json.tmp")
    json.dump({"pid": os.getpid(), "ports": [s.getsockname()[1] for s in socks], "started": time.time()}, open(tmp, "w"))
    os.rename(tmp, os.path.join(SVC_DIR, job + ".json"))

    def pipe(a, b):
        try:
            while True:
                d = a.recv(65536)
                if not d:
                    break
                b.sendall(d)
        except OSError:
            pass
        for x in (a, b):
            try:
                x.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def serve(ls, tgt):
        while True:
            c, peer = ls.accept()
            if peer[0] not in allow:
                sys.stderr.write("refused %s\n" % peer[0]); c.close(); continue
            try:
                u = socket.create_connection(tgt, timeout=10)
                u.settimeout(None)
            except OSError:
                c.close(); continue
            threading.Thread(target=pipe, args=(c, u), daemon=True).start()
            threading.Thread(target=pipe, args=(u, c), daemon=True).start()

    for ls, t in zip(socks, targets):
        threading.Thread(target=serve, args=(ls, t), daemon=True).start()
    start = time.time()
    while time.time() - start < 6 * 3600:          # hard cap; svc-down normally ends us much sooner
        time.sleep(20)
        if _docker("inspect", "-f", "{{.State.Running}}", "cr-e2e-%s-pg" % job).stdout.strip() != "true":
            break
    os._exit(0)


def cmd_svc_down():
    req = json.loads(sys.stdin.read())
    job = req["job"]
    info = os.path.join(SVC_DIR, job + ".json")
    try:
        os.kill(json.load(open(info))["pid"], signal.SIGTERM)
    except Exception:
        pass
    r = _docker("rm", "-f", "-v", "cr-e2e-%s-pg" % job, "cr-e2e-%s-redis" % job)
    for p in (info, os.path.join(SVC_DIR, job + ".log")):
        try:
            os.unlink(p)
        except OSError:
            pass
    print(json.dumps({"removed": r.stdout.split(), "rc": r.returncode}))


def reap_e2e_services(max_age_s=6 * 3600):
    """cleanup: per-job e2e containers whose job is long gone (caller died before svc-down)."""
    out = []
    r = _docker("ps", "-a", "--filter", "label=cr.e2e=1", "--format", '{{.Names}} {{.Label "cr.created"}}')
    for line in r.stdout.splitlines():
        try:
            n, created = line.split()
            if time.time() - int(created) > max_age_s:
                _docker("rm", "-f", "-v", n)
                out.append(n)
        except ValueError:
            pass
    return out


PGSHIM = r'''#!/usr/bin/python3
# compute-router e2e service shim: the suite's LocalTestServices starts "initdb/postgres/pg_isready/createdb" and
# "redis-server" from PG_BINDIR/PATH. Here they become local forwarders (127.0.0.1:<port the suite chose>) to the
# per-job Postgres/Redis containers on the services mini (CR_PG_ADDR / CR_REDIS_ADDR). Nothing runs a real server here.
import os, sys, socket, threading
name = os.path.basename(sys.argv[0]); a = sys.argv[1:]
def opt(*keys):
    for i, x in enumerate(a):
        if x in keys and i + 1 < len(a):
            return a[i + 1]
    return None
def addr(env):
    h, p = os.environ[env].rsplit(":", 1); return h, int(p)
def forward(host, port, target):
    ls = socket.socket(); ls.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); ls.bind((host, port)); ls.listen(64)
    def pipe(x, y):
        try:
            while True:
                d = x.recv(65536)
                if not d: break
                y.sendall(d)
        except OSError: pass
        for s in (x, y):
            try: s.shutdown(socket.SHUT_RDWR)
            except OSError: pass
    while True:
        c, _ = ls.accept()
        try: u = socket.create_connection(target, timeout=10); u.settimeout(None)
        except OSError: c.close(); continue
        threading.Thread(target=pipe, args=(c, u), daemon=True).start()
        threading.Thread(target=pipe, args=(u, c), daemon=True).start()
if name == "initdb":
    d = opt("-D"); d and os.makedirs(d, exist_ok=True); sys.exit(0)
if name == "createdb":
    sys.exit(0)          # the per-job container already has app_test (POSTGRES_DB), owned by test/test
if name == "pg_isready":
    try:
        socket.create_connection(("127.0.0.1", int(opt("-p") or 5432)), timeout=2).close()
        socket.create_connection(addr("CR_PG_ADDR"), timeout=3).close(); sys.exit(0)
    except (OSError, KeyError): sys.exit(2)
if name == "postgres":
    forward(opt("-h") or "127.0.0.1", int(opt("-p")), addr("CR_PG_ADDR"))
if name == "redis-server":
    forward(opt("--bind") or "127.0.0.1", int(opt("--port")), addr("CR_REDIS_ADDR"))
sys.exit("pgshim: unknown role %s" % name)
'''


def ensure_pgshim():
    d = os.path.join(BASE, "pgshim")
    os.makedirs(d, exist_ok=True)
    main = os.path.join(d, "pgshim.py")
    current = None
    with suppress(FileNotFoundError):
        with open(main) as stream:
            current = stream.read()
    with tempfile.TemporaryDirectory(dir=d) as stage:
        if current != PGSHIM:
            script = os.path.join(stage, "pgshim.py")
            with open(script, "w") as stream:
                stream.write(PGSHIM)
            os.chmod(script, 0o755)
            os.rename(script, main)
        for n in ("initdb", "postgres", "pg_isready", "createdb", "redis-server"):
            p = os.path.join(d, n)
            if not os.path.islink(p):
                link = os.path.join(stage, n)
                os.symlink(main, link)
                os.rename(link, p)
    return d


PORT_RANGE_COUNT = 20
_PORT_LOCKS = []


def job_port_range(count=PORT_RANGE_COUNT, first=21000, last=29980):
    """A range of `count` TCP ports for one job that no other heavy job on this mini has:
    (base, count) or None. One lock file for each range under BASE/ports; this runner process holds the lock until
    it ends, so the range is free again when the job ends. The ports are checked free at this moment (bind on
    127.0.0.1). 21000 to 29999 is outside the ephemeral ranges of macOS and Linux. Two runs of one project on one
    mini reached each other's test server on a fixed port."""
    import socket
    folder = os.path.join(BASE, "ports")
    try:
        os.makedirs(folder, exist_ok=True)
        for base in range(first, last, count):
            handle = open(os.path.join(folder, "%d.lock" % base), "a")
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                handle.close()
                continue
            free = True
            for port in range(base, base + count):
                probe = socket.socket()
                try:
                    probe.bind(("127.0.0.1", port))
                except OSError:
                    free = False
                finally:
                    probe.close()
                if not free:
                    break
            if free:
                _PORT_LOCKS.append(handle)
                return base, count
            handle.close()
    except OSError:
        pass
    return None


def free_port():
    import socket
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def apply_e2e(e, env):
    """Mini3 side: route the suite's local services to the services mini, inject the test-only env file, pick free ports."""
    d = ensure_pgshim()
    env["PG_BINDIR"] = d
    env["PATH"] = d + ":" + env["PATH"]
    env["CR_PG_ADDR"], env["CR_REDIS_ADDR"] = e["pg"], e["redis"]
    names = []
    ef = os.path.expanduser(e.get("env_file", ""))
    if ef and os.path.isfile(ef):
        for line in open(ef):
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip()
            if k not in env:
                env[k] = v.strip().strip('"').strip("'")
                names.append(k)
    ports = []
    for k in ("E2E_BACKEND_PORT", "E2E_FRONTEND_PORT", "E2E_OIDC_PORT", "E2E_PROVIDERS_PORT", "E2E_QUEUE_PORT"):
        if not env.get(k):
            env[k] = str(free_port())
            ports.append("%s=%s" % (k.split("_")[1].lower(), env[k]))
    log("e2e services: %s via postgres %s, redis %s (per-job containers); env file %s (%d keys: %s); ports %s"
        % (e.get("services", "?"), e["pg"], e["redis"], e.get("env_file"), len(names), ",".join(names), " ".join(ports)))

def cmd_nested_heavy():
    try:
        sys.exit(nested_shim(sys.argv[2], sys.argv[3:]))
    except (OSError, ValueError, KeyError) as error:
        sys.stderr.write("heavy: %s\n" % error)
        sys.exit(75)


if __name__ == "__main__":
    if "--disk-guard" in sys.argv:
        # This mode requires a disk guard installed alongside the runner.
        program = os.path.join(os.path.dirname(os.path.realpath(__file__)), "disk_guard.py")
        os.execv(sys.executable, [sys.executable, "-B", program] +
                 [arg for arg in sys.argv[1:] if arg != "--disk-guard"])
    {"probe": cmd_probe, "detached": cmd_detached, "detached-stream": cmd_detached_stream, "proof-stream": cmd_proof_stream, "supervise": cmd_supervise, "run": cmd_run, "storage": cmd_storage, "cleanup": cmd_cleanup_serialized, "trim-trees": cmd_trim_trees, "mac-mirror-candidates": cmd_mac_mirror_candidates, "pressure-cleanup": cmd_pressure_cleanup, "pressure-watch": cmd_pressure_watch, "fstrim": cmd_fstrim, "sysv-shm": cmd_sysv_shm, "svc-up": cmd_svc_up, "svc-down": cmd_svc_down, "preland-guard": cmd_preland_guard,
     "relay": cmd_relay, "git-seed": cmd_git_seed, "remote-ref-inputs": cmd_remote_ref_inputs, "cap-refresh": cmd_cap_refresh,
     "base-usage-refresh": cmd_base_usage_refresh, "probe-details": cmd_probe_details, "sample": cmd_sample,
     "nested-heavy": cmd_nested_heavy, "pull-rsync": cmd_pull_rsync}[sys.argv[1]]()
