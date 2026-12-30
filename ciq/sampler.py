"""sampler: one measured sample of each mini each 2 s.

The queue holds one ssh session to each mini in `policy.minis`. The session wraps heavy's installed legacy runner,
`<base>/bin/cr_remote.py sample --every 2`, and reads one JSON line each 2 s. The wrapper selects the newest
cached verdict per capability name. On CI Macs it also runs a passive disk and Mach VM reader. The existing
cost counter includes that work and its subprocesses. Fast host frames reuse the process snapshot for 15 s
or until the running-job list changes. Read the snapshot time in `process_sample_at`. Intermediate frames use
the current Mach CPU reading for `cpu_busy`. When a session ends, the next one starts `Sampler.restart_s` (5 s) later.
The runner leaves storage maintenance to a healthy local watcher and reports the active maintenance process in
`storage_pressure_owner`. It runs its normal maintenance fallback if the watcher stops reporting.

The remote loop ends when its reader is gone, so a restart of this service leaves no old loop on a mini:
- ssh gets a pipe on stdin. A dead service closes it; ssh sends EOF; the remote loop ends at once.
- This side writes a newline to stdin each HEARTBEAT_S. The remote loop ends after 30 s with no input: this covers
  an ssh link that died without a FIN.
- `heavy` installs a new runner by a rename over the old file; the remote loop sees it and ends; the next session
  runs the new version.
Turning `sampler` off, removing a mini from `policy.minis`, or stopping the service kills the ssh children.

Limits for a shared mini (mini1): `policy.sampler_limits.<mini>` =
`{"max_self_pct": 2.0, "max_other_cpu": 4.0, "pause_s": 600, "every_s": 5}`. A mini with no entry has no limit.
A missing or bad value (not a finite number >= 0) takes its default; pause_s is at least 15 s and every_s at least 1 s.
A session ends at its next line when its entry changes, so the next one runs with the new limits.
- `every_s` is its sample period.
- Cost cap: each line carries the loop's own CPU (`self_cpu_s`) and age (`self_s`). When the loop is at least
  COST_MIN_AGE_S old and 100 x self_cpu_s / self_s is above max_self_pct, switch to lightweight frames every 15 s.
  These frames use host counters only. Retry the full sampler after pause_s.
- Other CPU load: other = the line's `other_cpu` (CPU of processes of no job of heavy and not of the loop, all by ps).
  An older remote script has no `other_cpu`: then other = cpu_busy - the CPU of heavy's jobs in the sample (this
  overstates interactive load: cpu_busy counts kernel work and short processes that ps does not show). When other
  is above max_other_cpu in OTHER_STREAK samples in a row, the session ends and the next one starts after pause_s.
A pause is logged as `sampler_backoff` and shown in status.json (session.paused, why, value, paused_until).

Host reservation: `policy.placement.reserve_by_host.<mini>.hold_file` is the path of the hold file on
the mini. Each line of that mini then carries `hold`: true while the file's mtime is less than HOLD_FRESH_S from the
mini's clock (one lstat a line; the file is never opened). A session ends at its next line when the path changes.

The queue does not import heavy. It reads `machines.<mini>` of heavy's routing.json for `runtime_dir` and `ssh_opts`, and
`hosts.<mini>` of the system.json beside it for `base_dir` (default `compute-router.noindex` in the mini user's home
folder, as `heavy` does) and `ssh` (default: the host name).
No decision reads the samples in this package; `Queue.sample` gives a sample or None ("no sample").

Disk data is under status.json and socket status `disk_latency.<host>`. Each row has `at` (Unix seconds),
`period_s`, `window_s`, `stale`, `swapin_mib_s`, and `devices`. Device roles are `internal` and, where
present, `civol`. Each device has a whole-disk `bsd` name, a 60-second `busy_pct`, and `read` and `write` rows with `ops`,
`mean_ms`, `state`, `baseline_ms`, `busy_ms`, and `waiting_ms`. The direction states are `ok`, `busy`,
`waiting`, `idle`, and `insufficient_data`.

Python 3.9, standard library only.
"""
import asyncio
import collections
import json
import math
import os
import ciq_site
import re
import runpy
import shlex
import subprocess
import sys
import threading
import time
from functools import lru_cache
from pathlib import Path
from typing import NamedTuple, Optional

REAL_HOME = ciq_site.REAL_HOME
ROUTING = os.environ.get("CIQ_ROUTING") or os.path.join(REAL_HOME, ".config", "compute", "routing.json")
SSH = os.environ.get("CIQ_SAMPLER_SSH") or "/usr/bin/ssh"
SSH_CONFIG = os.path.join(REAL_HOME, ".ssh", "config")
SSH_G = os.environ.get("CIQ_SSH_G") or "/usr/bin/ssh"      # reads the config (ssh -G): it connects nowhere
DEFAULT_BASE = "compute-router.noindex"
HEARTBEAT_S = 5.0
ALREADY_FINISHED = 42
LINE_LIMIT = 1 << 20
LOG_GAP_S = 60.0
COST_MIN_AGE_S = 60.0
LIGHTWEIGHT_EVERY_S = 15
OTHER_STREAK = 5


def number(value):
    """A finite number >= 0, or None (as ciq.number, which this module cannot import)."""
    if isinstance(value, bool):
        return None
    try:
        value = float(value)
    except (OverflowError, TypeError, ValueError):
        return None
    return value if value == value and 0 <= value < float("inf") else None


def period(value, default):
    """A sample period of at least 1 s for the remote command line, or the default when the value is bad."""
    value = number(value)
    value = default if value is None else max(1.0, value)
    return int(value) if value == int(value) else value


def limit_entry(entry):
    """A `sampler_limits.<mini>` entry with every value valid (see the module text), or None for no entry."""
    if not isinstance(entry, dict):
        return None

    def value(key, default, floor=0.0):
        found = number(entry.get(key))
        return max(floor, default if found is None else found)
    return {"max_self_pct": value("max_self_pct", 2.0), "max_other_cpu": value("max_other_cpu", 4.0),
            "pause_s": value("pause_s", 600.0, LIGHTWEIGHT_EVERY_S), "every_s": period(entry.get("every_s"), 5)}


def routing(path=ROUTING):
    """heavy's routing.json ({} when unreadable) with ssh_host, cores and base_dir of each host of the system file."""
    try:
        with open(path) as stream:
            data = json.load(stream)
        fleet = ciq_site.system(path)
    except (OSError, ValueError):
        return {}
    if not isinstance(data, dict):
        return {}
    for name, host in (fleet["hosts"] if fleet else {}).items():
        machine = data.setdefault("machines", {}).setdefault(name, {})
        machine.update(ssh_host=host.get("ssh", name), cores=host["cores"])
        if "base_dir" in host:
            machine["base_dir"] = host["base_dir"]
    return data


_JUMPS = {}


def own_connection(host, ssh=None, config=SSH_CONFIG):
    """ssh options for a connection of this process's own. The host aliases share one
    connection (ControlMaster auto, ControlPersist): a session of this service that became the master would end every
    other user's session on it at the service's stop, and the service's own time limits would not act on another
    process's master. A ProxyJump hop does not get command-line options (ssh runs `ssh -W ... <jump>` with the config
    only, and that hop becomes a master too): it is replaced by a ProxyCommand with the same options."""
    opts = ["-o", "ControlMaster=no", "-o", "ControlPath=none"]
    ssh = ssh or SSH
    try:
        key = (ssh, config, host, os.path.getmtime(config))
    except OSError:
        key = (ssh, config, host, None)
    if key not in _JUMPS:
        jump = None
        try:
            out = subprocess.run([SSH_G, "-F", config, "-G", "--", host], stdin=subprocess.DEVNULL, capture_output=True,
                                 timeout=10, text=True)
            for line in out.stdout.splitlines() if out.returncode == 0 else []:
                word, _, value = line.partition(" ")
                if word.lower() == "proxyjump" and value.strip() and value.strip().lower() != "none":
                    jump = value.strip()
        except (OSError, ValueError, subprocess.SubprocessError):
            jump = None
        _JUMPS[key] = jump
    jump = _JUMPS[key]
    if jump:
        hops = jump.split(",")
        inner = [ssh, "-F", config, "-o", "BatchMode=yes", "-o", "ControlMaster=no", "-o", "ControlPath=none",
                 "-o", "ConnectTimeout=15", "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=3"]
        if len(hops) > 1:
            inner += ["-J", ",".join(hops[:-1])]
        inner += ["-W", "[%h]:%p", "--", hops[-1]]
        opts += ["-o", "ProxyCommand=" + " ".join(shlex.quote(part) if part != "[%h]:%p" else part for part in inner)]
    return opts


# Disk latency baselines by host role:
# (site key, index in a host list or None, device baselines, extra mounts of the civol role).
DISK_AUDIT = (
    ("hosts.legacy_caller", None, {"internal": (0.267, 0.026)}, ()),
    ("hosts.minis", 0, {"internal": (0.178, 0.023), "civol": (0.153, None)}, ()),
    ("hosts.minis", 1, {"internal": (0.145, 0.022), "civol": (0.238, 0.846)}, ("/Volumes/EXT",)),
    ("hosts.minis", 2, {"internal": (0.176, 0.019)}, ()),
)


def site_disk_audit():
    """({host: baselines}, {host: extra mounts}) of DISK_AUDIT with the host names of the site file."""
    devices, extra = {}, {}
    for key, index, baselines, mounts in DISK_AUDIT:
        value = ciq_site.get(key)
        host = value if index is None else (value[index] if index < len(value) else None)
        if host:
            devices[host] = baselines
            if mounts:
                extra[host] = mounts
    return devices, extra


@lru_cache(maxsize=1)
def mac_sampler_source():
    # Keep the SSH payload independent of the queue-only imports and host configuration.
    source = Path(__file__).read_text(encoding="utf-8")
    _, marker, body = source.partition("\n# ---- Mac disk sampler ----\n")
    if not marker:
        raise RuntimeError("sampler is missing the Mac disk collector")
    return ("import collections, json, math, os, re, runpy, subprocess, sys, threading, time\n"
            "from functools import lru_cache\n"
            "from typing import NamedTuple, Optional\n" + body)


def command(mini, every=2, path=ROUTING, ssh=None, *, lightweight=False, hold=None, cancel=None):
    """The ssh argv for one mini, or None when routing.json forbids the host. hold is the host hold file path or None."""
    every = period(every, 2)
    config = routing(path)
    machine = (config.get("machines") or {}).get(mini) or {}
    host = machine.get("ssh_host", mini)
    if host in (config.get("never_use_hosts") or []):
        return None
    base = machine.get("base_dir") or DEFAULT_BASE
    runtime = machine.get("runtime_dir") or base
    script = os.path.join(runtime, "bin", "cr_remote.py")
    env = "CR_REMOTE_BASE=%s " % shlex.quote(base) if runtime != base else ""
    if cancel is not None:
        if not machine:
            return None
        # A paused sampler has no job list. Check the runner's exit and never cancel an absent job.
        record = os.path.join(base, "running", cancel + ".json")
        finished = os.path.join(base, "jobs", cancel + ".remote", "exit")
        remote = "test -f %s && exit %d; test -f %s && %s/usr/bin/python3 -B %s detached" % (
            shlex.quote(finished), ALREADY_FINISHED, shlex.quote(record), env, shlex.quote(script))
    else:
        # The source is a process argument on the mini, and other tools there match process arguments by name: the
        # path goes as hex, so the process list never shows it.
        signal = "" if hold is None else ", hold=%r" % hold.encode().hex()
        if lightweight:
            source = mac_sampler_source() + "\nrun_sampler(%r, %r, lightweight=True%s)\n" % (mini, every, signal)
        else:
            source = mac_sampler_source() + "\nrun_sampler(%r, %r, %r, %r%s)\n" % (
                mini, every, CI_DISK_DEVICES.get(mini), EXTRA_MOUNTS.get(mini, ()), signal)
        remote = "%s/usr/bin/python3 -B -c %s %s sample --every %s" % (
            env, shlex.quote(source), shlex.quote(script), shlex.quote(str(every)))
    return ([ssh or SSH, "-F", SSH_CONFIG] + own_connection(host, ssh) + [str(x) for x in machine.get("ssh_opts", [])] +
            ["-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=5",
             "-o", "ServerAliveCountMax=3", "-T", "--", host, remote])


class Sampler:
    """Starts, reads and stops the ssh sessions. Samples go to queue.samples, session facts to queue.sessions."""

    restart_s = 5                    # pause between two sessions of one mini

    def __init__(self, queue, log=None, path=ROUTING, ssh=None, on_sample=None):
        self.queue = queue
        self.log = log or (lambda record: None)
        self.path, self.ssh = path, ssh
        self.on_sample = on_sample or (lambda: None)
        self.cancellations = set()
        self.tasks = {}              # mini -> the task that runs its sessions
        self.logged = {}             # mini -> (time, text) of the last end record

    def cancel(self, job):
        def send():
            argv = command(job.host, path=self.path, ssh=self.ssh, cancel=job.id)
            if argv:
                return subprocess.run(argv, timeout=12, text=True, input=json.dumps({"action": "cancel", "job": job.id}),
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode

        async def request():
            try:
                rc = await asyncio.to_thread(send)
            except (OSError, ValueError, subprocess.TimeoutExpired):
                rc = None
            now = time.time()
            self.log({"t": now, "ev": "worker_cancel", "host": job.host, "job": job.id, "rc": rc})
            if rc == ALREADY_FINISHED:
                self.queue.restored_drop(job, now, "runner exit recorded")

        task = asyncio.create_task(request())
        self.cancellations.add(task)
        task.add_done_callback(self.cancellations.discard)

    def wanted(self, policy):
        if not policy.get("sampler"):
            return []
        return [str(mini) for mini in policy.get("minis") or []]

    def sync(self, policy):
        """Make the running sessions match the policy. Called on each tick of the service."""
        want = self.wanted(policy)
        changed = False
        for mini in list(self.tasks):
            if mini not in want:
                self.tasks.pop(mini).cancel()
                self.queue.samples.pop(mini, None)
                self.queue.sessions.pop(mini, None)
                changed = True
        for mini in want:
            task = self.tasks.get(mini)
            if task is None or task.done():
                self.tasks[mini] = asyncio.ensure_future(self.run(mini))
                changed = changed or task is None
        if changed:
            self.log({"t": time.time(), "ev": "sampler", "minis": sorted(self.tasks)})

    async def stop(self):
        tasks = list(self.tasks.values()) + list(self.cancellations)
        self.tasks.clear()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def limits(self, mini):
        limits = self.queue.policy.get("sampler_limits")
        return limit_entry(limits.get(mini) if isinstance(limits, dict) else None)

    def hold_file(self, mini):
        import ciq_rules
        return ciq_rules.hold_file(self.queue.policy, mini)

    def over_limit(self, mini, limit, data, state):
        """None, or (why, value) when a host needs a lightweight sampler or a pause for other CPU load."""
        cost = None
        try:
            age, used = float(data.get("self_s") or 0), float(data.get("self_cpu_s") or 0)
            if age >= COST_MIN_AGE_S:
                pct = 100.0 * used / age
                if pct > limit["max_self_pct"]:
                    cost = ("cost", round(pct, 2))
        except (TypeError, ValueError):
            pass
        process_at = None
        try:
            if isinstance(data.get("other_cpu"), (int, float)) and not isinstance(data.get("other_cpu"), bool):
                other = float(data["other_cpu"])           # the remote script counts it
                process_at = data.get("process_sample_at")
            else:                                          # an older script: busy minus the jobs
                other = float(data["cpu_busy"]) - sum(float(job.get("cpu") or 0) for job in data.get("jobs") or [])
        except (KeyError, TypeError, ValueError, AttributeError):
            state["streak"] = 0
            return cost
        if process_at is not None and process_at == state.get("other_at"):
            return cost
        state["other_at"] = process_at
        state["streak"] = state.get("streak", 0) + 1 if other > limit["max_other_cpu"] else 0
        if state["streak"] >= OTHER_STREAK:
            return "other load", round(other, 2)
        return cost

    async def run(self, mini):
        while True:
            transition = None
            try:
                transition = await self.session(mini)
            except asyncio.CancelledError:
                raise
            except Exception as error:   # a bug here must not end the sampler of this mini for good
                self.note(mini, {"rc": None, "why": repr(error)[:300]})
            if transition:
                action, pause = transition
                if action == "switch":
                    continue
                await asyncio.sleep(pause)
                info = self.queue.sessions.get(mini) or {}
                for key in ("paused", "paused_until", "paused_why", "paused_value"):
                    info.pop(key, None)
            await asyncio.sleep(self.restart_s)

    def note(self, mini, record):
        """Log the end of a session: at once when its cause is new, else one time in LOG_GAP_S."""
        text = json.dumps([record.get("rc"), record.get("why")])
        last = self.logged.get(mini)
        now = time.time()
        info = self.queue.sessions.setdefault(mini, {"starts": 0})
        info.update(ended=round(now, 1), rc=record.get("rc"), why=record.get("why"))
        if last is None or last[1] != text or now - last[0] >= LOG_GAP_S:
            self.logged[mini] = (now, text)
            self.log(dict({"t": now, "ev": "sampler_end", "host": mini}, **record))

    async def session(self, mini):
        """One SSH session. Return a mode switch or a pause for other CPU load, or None after a connection ends."""
        owner = self.tasks.get(mini)
        limit, hold = self.limits(mini), self.hold_file(mini)
        info = self.queue.sessions.setdefault(mini, {"starts": 0})
        started = time.time()
        lightweight_until = info.get("lightweight_until", 0)
        lightweight = limit is not None and started < lightweight_until
        if lightweight:
            every = LIGHTWEIGHT_EVERY_S
        else:
            every = limit["every_s"] if limit else period(self.queue.policy.get("sampler_every_s"), 2)
            for key in ("lightweight_until", "lightweight_value"):
                info.pop(key, None)
        argv = command(mini, every, self.path, self.ssh, lightweight=lightweight, hold=hold)
        if argv is None:
            self.note(mini, {"rc": None, "why": "never_use_hosts"})
            return
        try:
            proc = await asyncio.create_subprocess_exec(
                *argv, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE, limit=LINE_LIMIT)
        except OSError as error:
            self.note(mini, {"rc": None, "why": "start: %s" % error})
            return
        info.update(pid=proc.pid, since=round(started, 1), starts=info.get("starts", 0) + 1,
                    mode="lightweight" if lightweight else "full", every_s=every)
        tail = collections.deque(maxlen=8)
        beat = asyncio.ensure_future(self.heartbeat(proc))
        errors = asyncio.ensure_future(self.drain(proc.stderr, tail))
        lines, why, transition, state = 0, None, None, {}
        try:
            while True:
                try:
                    line = await proc.stdout.readline()
                except ValueError:           # a line longer than LINE_LIMIT
                    why = "line too long"
                    break
                if not line:
                    break
                try:
                    data = json.loads(line)
                except ValueError:
                    continue
                if isinstance(data, dict) and data.get("op") == "sample":
                    lines += 1
                    now = time.time()
                    self.queue.samples[mini] = (now, data)
                    self.on_sample()
                    changed = "limits" if self.limits(mini) != limit else "hold file" if self.hold_file(mini) != hold else None
                    if changed:
                        why, transition = changed + " changed", ("switch", 0)
                        break
                    if lightweight:
                        if now >= lightweight_until:
                            why, transition = "retry full sampler", ("switch", 0)
                            break
                        continue
                    over = self.over_limit(mini, limit, data, state) if limit else None
                    if over is None:
                        continue
                    reason, value = over
                    pause = limit["pause_s"]
                    if reason == "cost":
                        until = now + pause
                        info.update(lightweight_until=until, lightweight_value=value)
                        self.log({"t": now, "ev": "sampler_lightweight", "mini": mini, "why": reason,
                                  "value": value, "every_s": LIGHTWEIGHT_EVERY_S, "until": until})
                        why, transition = "switch to lightweight sampler", ("switch", 0)
                    else:
                        info.update(paused=True, paused_why=reason, paused_value=value,
                                    paused_until=round(now + pause, 1))
                        self.log({"t": now, "ev": "sampler_backoff", "mini": mini, "why": reason,
                                  "value": value, "pause_s": pause})
                        why, transition = "backoff: %s %s" % over, ("pause", pause)
                    break
        finally:
            beat.cancel()
            if proc.returncode is None:
                try:
                    proc.kill()
                except ProcessLookupError:
                    pass
            try:
                await asyncio.wait_for(proc.wait(), 5)
                await asyncio.wait_for(errors, 1)
            except asyncio.TimeoutError:
                pass
            finally:
                errors.cancel()
        # Older wait_for can return the result of a completed wait despite a concurrent cancellation.
        if owner is not None and self.tasks.get(mini) is not owner:
            raise asyncio.CancelledError
        text = b" | ".join(tail).decode("utf-8", "replace")[-400:]
        self.note(mini, {"rc": proc.returncode, "lines": lines, "ran_s": round(time.time() - started, 1),
                         "why": why or text or None})
        return transition

    @staticmethod
    async def heartbeat(proc):
        try:
            while True:
                proc.stdin.write(b"\n")
                await proc.stdin.drain()
                await asyncio.sleep(HEARTBEAT_S)
        except (ConnectionError, OSError, RuntimeError):
            pass

    @staticmethod
    async def drain(stream, tail):
        while True:
            line = await stream.readline()
            if not line:
                return
            tail.append(line.strip()[:300])


# ---- Mac disk sampler ----

PERIOD_S = 15
PROCESS_PERIOD_S = 15
WINDOW_S = 60
STALE_S = 2 * PERIOD_S
MIN_OPS = 100
DIRECTIONS = ("read", "write")
NO_DATA = "insufficient_data"

# {host: {device role: (read ms, write ms)}} and {host: extra mounts of the civol role}: the queue fills both from
# DISK_AUDIT and the site file; the SSH payload gets its host's entries as run_sampler arguments.
CI_DISK_DEVICES = {}
EXTRA_MOUNTS = {}
MOUNTS = {
    "internal": ("/System/Volumes/Data", "/"),
    "civol": ("/Volumes/CIVOL",),
}
DRIVER_ENTRY = re.compile(r"<class [^,]+, id (0x[0-9a-fA-F]+),")
WHOLE_BSD = re.compile(r'"BSD Name" = "(disk\d+)"')
STATS = re.compile(r'"((?:Operations|Total Time) \((?:Read|Write)\))"=(\d+)')
PHYSICAL_STORE = re.compile(r"^\s*APFS Physical Store:\s+(disk\d+)s\d+\s*$", re.M)
MOUNT_ENTRY = re.compile(r"^(/dev/disk\d+(?:s\d+)*) on (.+) \([^\n]+\)$", re.M)
PART_OF_WHOLE = re.compile(r"^\s*Part of Whole:\s+(disk\d+)\s*$", re.M)


class DeviceCounters(NamedTuple):
    bsd: str
    entry: str
    directions: dict


class Sample(NamedTuple):
    mono: float
    devices: dict
    swapins: Optional[int]


def io_counters(output):
    """IOBlockStorageDriver registry entries keyed by their whole IOMedia BSD name."""
    out = {}
    depth, entry, stats = -1, None, None
    for line in output.splitlines():
        start = line.find("+-o ")
        if start >= 0 and (entry is None or start <= depth):
            match = DRIVER_ENTRY.search(line)
            depth, entry, stats = start, match[1] if match else None, None
        if entry is None:
            continue
        if '"Statistics" =' in line and stats is None:
            stats = {key: int(value) for key, value in STATS.findall(line)}
        elif stats:
            bsd = WHOLE_BSD.search(line)
            if bsd:
                directions = {}
                for kind in DIRECTIONS:
                    ops = stats.get(f"Operations ({kind.title()})")
                    ns = stats.get(f"Total Time ({kind.title()})")
                    if ops is not None and ns is not None:
                        directions[kind] = (ops, ns)
                out[bsd[1]] = DeviceCounters(bsd[1], entry, directions)
                stats = None
    return out


def command_output(*argv):
    try:
        return subprocess.run(argv, stdin=subprocess.DEVNULL, capture_output=True, text=True,
                              errors="replace", check=True, timeout=2, env=dict(os.environ, LC_ALL="C")).stdout
    except (OSError, subprocess.SubprocessError):
        return ""


def physical_disk(info):
    stores = set(PHYSICAL_STORE.findall(info))
    if stores:
        return next(iter(stores)) if len(stores) == 1 else None
    match = PART_OF_WHOLE.search(info)
    return match[1] if match and "APFS" not in info else None


def mounted_disks(mounts, command):
    mounted = {path: device for device, path in MOUNT_ENTRY.findall(command("/sbin/mount"))}
    disks = {}
    for role, paths in mounts.items():
        device = next((mounted[path] for path in paths if path in mounted), None)
        if device:
            disks[role] = physical_disk(command("/usr/sbin/diskutil", "info", device))
    return disks


def mount_identity(path):
    try:
        stat = os.stat(path)
        return stat.st_dev, stat.st_ino
    except OSError:
        return None


def counter_delta(values):
    if any(value is None for value in values):
        return None
    if any(any(new < old for old, new in zip(a, b)) for a, b in zip(values, values[1:])):
        return None
    return tuple(new - old for old, new in zip(values[0], values[-1]))


def direction_delta(window, role, direction):
    if not window:
        return None, None
    devices = [sample.devices.get(role) for sample in window]
    if None in devices or len({(disk.bsd, disk.entry) for disk in devices}) != 1:
        return None, None
    return counter_delta([disk.directions.get(direction) for disk in devices]) or (None, None)


class Windows:
    def __init__(self, host, page_size):
        self.baselines = CI_DISK_DEVICES[host]
        self.page_size = page_size
        self.history = collections.deque(maxlen=2 * (WINDOW_S // PERIOD_S) + 1)

    def window(self, samples):
        if len(samples) != WINDOW_S // PERIOD_S + 1:
            return ()
        if any(not 12 <= b.mono - a.mono <= 18 for a, b in zip(samples, samples[1:])):
            return ()
        if not 57 <= samples[-1].mono - samples[0].mono <= 63:
            return ()
        return samples

    def update(self, sample, at):
        self.history.append(sample)
        size = WINDOW_S // PERIOD_S + 1
        history = list(self.history)
        recent = self.window(history[-size:])
        earlier = self.window(history[:-size + 1])
        interval = recent[-1].mono - recent[0].mono if recent else None
        devices = {}
        for role, baselines in self.baselines.items():
            device = sample.devices.get(role)
            row = {"bsd": device.bsd if device else None}
            elapsed_ns = []
            for direction, baseline in zip(DIRECTIONS, baselines):
                ops, ns = direction_delta(recent, role, direction)
                elapsed_ns.append(ns)
                mean = ns / ops / 1e6 if ops else None
                busy = max(1.0, 2 * (baseline or 0))
                waiting = max(5.0, 4 * (baseline or 0))
                state = NO_DATA
                if ops == 0:
                    state = "idle"
                elif ops is not None and ops >= MIN_OPS:
                    state = "ok" if mean < busy else "busy"
                    if mean >= waiting:
                        old_ops, old_ns = direction_delta(earlier, role, direction)
                        if old_ops is not None and old_ops >= MIN_OPS and old_ns / old_ops / 1e6 >= waiting:
                            state = "waiting"
                row[direction] = {"ops": ops, "mean_ms": round(mean, 4) if mean is not None else None, "state": state,
                                  "baseline_ms": baseline, "busy_ms": busy, "waiting_ms": waiting}
            row["busy_pct"] = (min(100.0, sum(elapsed_ns) / (interval * 1e7))
                               if interval is not None and None not in elapsed_ns else None)
            devices[role] = row
        swap_rate = None
        if recent:
            delta = counter_delta([(s.swapins,) if s.swapins is not None else None for s in recent])
            if delta is not None:
                swap_rate = round(delta[0] * self.page_size / interval / 2**20, 4)
        return {"at": at, "window_s": WINDOW_S, "period_s": PERIOD_S, "stale": False,
                "swapin_mib_s": swap_rate, "devices": devices}


def disk_status(host, row, now):
    devices = row.get("devices") if isinstance(row, dict) else None
    if not isinstance(devices, dict) or any(
            not isinstance(devices.get(role), dict)
            or any(not isinstance(devices[role].get(kind), dict) or "state" not in devices[role][kind]
                   for kind in DIRECTIONS)
            for role in CI_DISK_DEVICES[host]):
        row = Windows(host, 1).update(Sample(0, {}, None), None)
    at = row.get("at")
    if isinstance(at, (int, float)) and math.isfinite(at) and -5 <= now - at <= STALE_S:
        return row
    devices = {role: {**device, "busy_pct": None,
                      **{key: dict(device[key], state=NO_DATA, ops=None, mean_ms=None) for key in DIRECTIONS}}
               for role, device in row["devices"].items() if role in CI_DISK_DEVICES[host]}
    return dict(row, stale=True, swapin_mib_s=None, devices=devices)


def collect(host, vm_statistics, publish):
    windows = Windows(host, os.sysconf("SC_PAGE_SIZE"))
    mounts = {role: MOUNTS[role] for role in CI_DISK_DEVICES[host]}
    if EXTRA_MOUNTS.get(host):
        mounts["civol"] += tuple(EXTRA_MOUNTS[host])
    disk_ids, topology, mapping_at = {}, None, 0
    deadline = time.monotonic()
    while True:
        started = time.monotonic()
        iokit = io_counters(command_output("/usr/sbin/ioreg", "-r", "-c", "IOBlockStorageDriver", "-d", "2", "-l", "-w", "0"))
        vm = vm_statistics()
        at = time.time()
        identities = {path: mount_identity(path) for paths in mounts.values() for path in paths}
        observed = (identities, {name: disk.entry for name, disk in iokit.items()})
        unresolved = any(not disk_ids.get(role) and any(identities[path] for path in paths)
                         for role, paths in mounts.items())
        if iokit and (observed != topology or started - mapping_at >= (30 if unresolved else 300)):
            disk_ids = mounted_disks(mounts, command_output)
            topology, mapping_at = observed, started
        devices = {role: iokit[bsd] for role, bsd in disk_ids.items() if bsd in iokit}
        publish(windows.update(Sample(started, devices, vm.swapins if vm is not None else None), at))
        deadline += PERIOD_S
        now = time.monotonic()
        if deadline < now:
            deadline = now + PERIOD_S
        time.sleep(deadline - now)


class ProcessSnapshot:
    """Share a full ps snapshot across host frames. The runner still reads jobs and Mach counters in every frame."""

    PS = ("/bin/ps", "-A", "-o", "pid=,ppid=,pgid=,%cpu=,rss=")
    JOB_FIELDS = ("job", "pid", "phase", "start", "wt_name", "storage_base_dir")

    def __init__(self, module, running_jobs, identify, parse):
        self.module = module
        self.running_jobs = running_jobs
        self.identify = identify
        self.parse = lru_cache(maxsize=1)(parse)
        self.job_keys = None
        self.deadline = 0
        self.result = None
        self.at = None
        self.processes = self.assignment = self.assignment_key = None

    def __getattr__(self, name):
        return getattr(self.module, name)

    def run(self, *args, **kwargs):
        argv = args[0] if args else kwargs.get("args")
        if not isinstance(argv, (list, tuple)) or tuple(argv) != self.PS:
            return self.module.run(*args, **kwargs)
        now = time.monotonic()
        if self.result is None or now >= self.deadline:
            self.result = self.at = None
            self.result = self.module.run(*args, **kwargs)
            self.at = time.time()
            self.deadline = now + PROCESS_PERIOD_S
            self.parse.cache_clear()
        return self.result

    def jobs(self, *args, **kwargs):
        jobs = self.running_jobs(*args, **kwargs)
        keys = tuple(tuple(job.get(field) for field in self.JOB_FIELDS) for job in jobs)
        if self.job_keys != keys:
            self.job_keys, self.deadline = keys, 0
        return jobs

    def members(self, processes, jobs, base, paths=None, own=()):
        key = (self.job_keys, base, paths, own)
        if processes is not self.processes or key != self.assignment_key:
            self.assignment = self.identify(processes, jobs, base, paths, own)
            self.processes, self.assignment_key = processes, key
        return self.assignment


def share_process_snapshot(runner):
    if all(callable(runner.get(name)) for name in ("running_jobs", "ps_table", "job_members")) and runner.get("subprocess"):
        snapshot = ProcessSnapshot(runner["subprocess"], runner["running_jobs"], runner["job_members"], runner["ps_table"])
        runner.update(subprocess=snapshot, running_jobs=snapshot.jobs, ps_table=snapshot.parse, job_members=snapshot.members)
        return snapshot


PRESSURE_WATCH_MAX_AGE_S = 30


def pressure_watch_healthy(base, version, active):
    try:
        with open(os.path.join(base, "tmp", "pressure-watch.json")) as stream:
            receipt = json.load(stream)
        if not isinstance(receipt, dict):
            return False
        bundle = receipt.get("bundle")
        if bundle is None:
            if receipt.get("runner") != version:
                return False
        else:
            with open(os.path.join(base, "tmp", "pressure-watch-target")) as stream:
                if bundle != stream.read() or not os.path.isabs(bundle):
                    return False
        at, free = receipt.get("at"), receipt.get("free_gb")
        now = time.time()
        return (type(at) in (int, float) and now - PRESSURE_WATCH_MAX_AGE_S <= at <= now
                and type(free) in (int, float) and 0 <= free < math.inf
                and "disk_slow" in receipt and receipt["disk_slow"] is None and active())
    except (OSError, ValueError, RecursionError):
        return False


def prefer_pressure_watcher(runner):
    maintenance = runner.get("maybe_storage_pressure")
    active = runner.get("pressure_watch_active")
    if not callable(maintenance) or not callable(active) or not isinstance(runner.get("RUNNER_VERSION"), str):
        return

    def maintain(state, jobs):
        base = runner.get("BASE")
        if not isinstance(base, str) or not pressure_watch_healthy(base, runner["RUNNER_VERSION"], active):
            state["ciq_pressure_owner"] = "sampler"
            maintenance(state, jobs)
            return
        state["ciq_pressure_owner"] = "watcher"
        child = state.get("pressure_child")
        if child is not None and child.poll() is not None:
            state.pop("pressure_child")

    runner["maybe_storage_pressure"] = maintain


def lightweight_host_sample(counters, state, runner):
    """Read host CPU, load and memory without a process or disk probe."""
    now = time.monotonic()
    ticks = counters.cpu_ticks() if counters is not None else None
    swapouts = counters.swapouts() if counters is not None else None
    level = counters.sysctl("kern.memorystatus_level") if counters is not None else None
    pressure = counters.sysctl("kern.memorystatus_vm_pressure_level") if counters is not None else None
    memsize = counters.sysctl("hw.memsize") if counters is not None else None
    cpu = runner["busy_cores"](state.get("ticks"), ticks, os.cpu_count() or 1)
    swapout_rate = None
    if swapouts is not None and state.get("swapouts") is not None and now > state["at"]:
        swapout_rate = round(max(0, swapouts - state["swapouts"]) * 60.0 / (now - state["at"]))
    state.update(ticks=ticks, swapouts=swapouts, at=now)
    mem_gb = round(memsize / 2 ** 30, 2) if memsize else None
    free_gb = round(mem_gb * level / 100, 2) if mem_gb is not None and level is not None else None
    return {"op": "sample", "host": runner["HOSTLABEL"], "t": round(time.time(), 2), "runner": runner["RUNNER_VERSION"],
            "sample_mode": "lightweight", "cores": runner["host_cores"](), "cpu_busy": cpu, "cpu_now": cpu,
            "load1": round(os.getloadavg()[0], 2), "mem_gb": mem_gb, "mem_free_pct": level, "mem_free_gb": free_gb,
            "pressure": runner["PRESSURE_NAMES"].get(pressure, pressure), "swapout_rate": swapout_rate}


def sample_capability_cache(now, path, max_age):
    try:
        with open(path) as stream:
            cache = json.load(stream)
    except (OSError, ValueError):
        return {}
    if not isinstance(cache, dict):
        return {}
    out, newest = {}, {}
    for key, entry in cache.items():
        if not isinstance(entry, dict):
            continue
        name, verdict, stamp = entry.get("name"), entry.get("v"), entry.get("t")
        if not isinstance(name, str) or not name or not isinstance(verdict, dict):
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
            if isinstance(stamp, bool) or not math.isfinite(t) or age >= max_age:
                continue
        rank = (t, key)
        if name in newest and rank <= newest[name]:
            continue
        newest[name] = rank
        out[name] = {"ok": ok, "age_s": None if age is None else int(age),
                     "error": None if ok else (error or "probe failed")[:80]}
    return out


def install_capability_sampler(runner):
    """The versioned router deploy preserves the legacy runner. Use its cache paths and Docker reader."""
    original = runner.get("sample_caps")
    if not callable(original) or "CAP_CACHE" not in runner or "CAP_TTL_S" not in runner:
        return

    def sample_caps():
        now = time.time()
        caps = sample_capability_cache(now, runner["CAP_CACHE"], 4 * runner["CAP_TTL_S"])
        caps.update(original(now, os.devnull))
        return caps

    runner["sample_caps"] = sample_caps


HOLD_FRESH_S = 30.0


def held(path, now):
    """The host is reserved when the mtime of the hold file is less than HOLD_FRESH_S from `now`,
    before or after. One lstat of the path; the file is never opened. A path that cannot be read is not held."""
    try:
        return abs(now - os.lstat(path).st_mtime) < HOLD_FRESH_S
    except (OSError, ValueError):
        return False


def hold_sample(sample, path):
    """The host_sample `sample` with `hold` in each line: held(path)."""
    def host_sample(counters, state):
        line = sample(counters, state)
        line["hold"] = held(path, time.time())
        return line

    return host_sample


def run_sampler(host, every=2, devices=None, extra_mounts=(), *, lightweight=False, hold=None):
    if devices is not None:
        CI_DISK_DEVICES[host] = devices
    if extra_mounts:
        EXTRA_MOUNTS[host] = tuple(extra_mounts)
    script = sys.argv[1]
    sys.argv = sys.argv[1:]
    sys.path.insert(0, os.path.dirname(os.path.abspath(script)))
    original_command = [sys.executable] + sys.argv
    runner = runpy.run_path(script)
    cmd_sample = runner.get("cmd_sample")
    original = runner.get("host_sample")
    if not callable(cmd_sample) or not callable(original):
        os.execv(sys.executable, original_command)

    def loop():
        if hold is not None:
            scope = cmd_sample.__globals__
            scope["host_sample"] = hold_sample(scope["host_sample"], bytes.fromhex(hold).decode())
        cmd_sample()

    if lightweight:
        def host_sample(counters, state):
            return lightweight_host_sample(counters, state, runner)

        cmd_sample.__globals__["host_sample"] = host_sample
        loop()
        return
    install_capability_sampler(cmd_sample.__globals__)
    if sys.platform != "darwin" or host not in CI_DISK_DEVICES:
        loop()
        return
    prefer_pressure_watcher(cmd_sample.__globals__)
    snapshot = share_process_snapshot(cmd_sample.__globals__) if float(every) < PROCESS_PERIOD_S else None
    latest = None

    def publish(row):
        nonlocal latest
        latest = row

    def host_sample(counters, state):
        previous = snapshot.at if snapshot is not None else None
        state.pop("ciq_pressure_owner", None)
        line = original(counters, state)
        owner = state.pop("ciq_pressure_owner", None)
        if owner is not None:
            line["storage_pressure_owner"] = owner
        if snapshot is not None and snapshot.at is not None:
            line["process_sample_at"] = snapshot.at
            if snapshot.at == previous:
                line["cpu_busy"] = line.get("cpu_now")
        if latest is not None:
            line["disk_latency"] = latest
        return line

    try:
        counters = runner.get("HostCounters", lambda: None)()
    except (OSError, AttributeError):
        counters = None
    read_vm = getattr(counters, "vm_statistics", lambda: None)
    cmd_sample.__globals__["host_sample"] = host_sample
    threading.Thread(target=collect, args=(host, read_vm, publish), daemon=True).start()
    loop()


if __name__ != "__main__":       # the queue (the SSH payload runs as __main__ and gets its host's entries)
    _devices, _extra = site_disk_audit()
    CI_DISK_DEVICES.update(_devices)
    EXTRA_MOUNTS.update(_extra)
