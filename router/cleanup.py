#!/usr/bin/python3
"""Reap idle router storage and log deletions to cleanup.log."""

if __name__ == '__main__' and '--disk-guard' in __import__('sys').argv and '--sysv-only' not in __import__('sys').argv:
    import os
    import sys
    sys.path.insert(0, os.path.dirname(os.path.realpath(__file__)))
    from remote.heavy_home import heavy_home
    os.execv(sys.executable, [sys.executable, '-B', os.path.join(heavy_home(), '.local', 'share', 'compute-router', 'disk_guard.py')] + [arg for arg in sys.argv[1:] if arg != '--disk-guard'])

import os, sys, json, time, fcntl, subprocess, shlex, math, re, shutil, io, contextlib, stat
sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.realpath(__file__)))
import heavy  # noqa: E402  (shared config, ssh options, wt naming)
import mini_watch
import mirror_retention
import failed_outputs
import history_expiry
import log_rotation
from known_sources import known_sources
from remote.cr_remote import contains_mount, copy_has_process, process_copy_paths, size_bytes

LOG = os.path.join(heavy.DATA, "cleanup.log")
STAMP = os.path.join(heavy.DATA, "cleanup-last-%s")


def clean_slot_trees(root, limit, dry=False):
    """Cap idle --ref slot trees per source; keep each slot lock file stable."""
    removed, errors = [], []
    if not os.path.isdir(root) or os.path.islink(root):
        return {"deleted": removed, "errors": errors}
    for source in os.scandir(root):
        if not source.is_dir(follow_symlinks=False):
            continue
        rows = []
        for slot in os.scandir(source.path):
            if not slot.is_dir(follow_symlinks=False) or not re.fullmatch(r"slot-\d+", slot.name):
                continue
            try:
                with os.scandir(slot.path) as entries:
                    if not any(entries):
                        continue
                lock = open(os.path.join(source.path, slot.name + ".lock"), "a")
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    if copy_has_process(slot.path, process_copy_paths([slot.path])):
                        continue
                    cheap = heavy.remove_cheap_ref(slot.path, dry)
                    if cheap is None:
                        rows.append((slot.stat(follow_symlinks=False).st_mtime_ns, slot.path))
                    else:
                        removed.append({"kind": "cheap-ref-tree", "path": cheap, "bytes": 0})
                finally:
                    lock.close()
            except BlockingIOError:
                continue
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
                errors.append("%s: %s" % (slot.path, error))
        rows.sort(reverse=True)
        for mtime, path in rows[max(0, int(limit)):]:
            try:
                with open(path + ".lock", "a") as lock:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    if os.path.islink(path) or os.stat(path, follow_symlinks=False).st_mtime_ns != mtime:
                        continue
                    if contains_mount(path):
                        errors.append("slot tree contains a mount: %s" % path)
                        continue
                    if copy_has_process(path, process_copy_paths([path])):
                        continue
                    scan = subprocess.run(["/usr/bin/du", "-sk", path], capture_output=True, text=True, timeout=300, check=True)
                    size = int(scan.stdout.split()[0]) * 1024
                    if not dry:
                        if contains_mount(path):
                            raise RuntimeError("slot tree acquired a mount")
                        for child in os.scandir(path):
                            if child.is_dir(follow_symlinks=False) and os.path.isfile(os.path.join(child.path, ".git")):
                                result = subprocess.run(["git", "-C", child.path, "worktree", "remove", "--force", "--force", child.path],
                                                        capture_output=True, text=True, timeout=600)
                                if result.returncode:
                                    raise RuntimeError("git worktree removal failed")
                        shutil.rmtree(path)
                    removed.append({"kind": "slot-tree", "path": path, "bytes": size})
            except (OSError, ValueError, subprocess.SubprocessError, RuntimeError) as error:
                errors.append("%s: %s" % (path, error))
    return {"deleted": removed, "errors": errors}


def clean_legacy_caller_receipts(data, rule, dry=False, now=None):
    """Retire completed receipts and dead registrations from the caller store."""
    now = time.time() if now is None else now
    deleted, errors = [], []
    paths = (
        ("queue-state", r"([1-9][0-9]*)\.json", rule["queue_h"]),
        ("collection-acks/done", r"\d{14}-[0-9a-f]{4}\.json", rule["receipt_h"]),
        ("proof-manifests", r"\d{14}-[0-9a-f]{4}(?:-reconcile)?\.json", rule["receipt_h"]),
    )
    for folder, pattern, hours in paths:
        root = os.path.join(data, folder)
        if not os.path.isdir(root) or os.path.realpath(root) != os.path.join(os.path.realpath(data), folder):
            continue
        for entry in os.scandir(root):
            match = re.fullmatch(pattern, entry.name)
            if not match:
                continue
            try:
                item = entry.stat(follow_symlinks=False)
                if not stat.S_ISREG(item.st_mode) or item.st_uid != os.getuid() or now - item.st_mtime < float(hours) * 3600:
                    continue
                if folder == "queue-state":
                    try:
                        os.kill(int(match[1]), 0)
                    except ProcessLookupError:
                        pass
                    else:
                        continue
                current = os.lstat(entry.path)
                if (current.st_dev, current.st_ino, current.st_mtime_ns) != (item.st_dev, item.st_ino, item.st_mtime_ns):
                    continue
                if not dry:
                    os.unlink(entry.path)
                deleted.append({"kind": folder, "name": entry.name, "bytes": item.st_blocks * 512})
            except (FileNotFoundError, PermissionError):
                continue
            except (OSError, ValueError, OverflowError) as error:
                if len(errors) < 20:
                    errors.append("%s: %s" % (entry.path, error))
    return {"host": heavy.LEGACY_OWNER, "caller_receipts": True, "deleted": deleted, "errors": errors}


def clean_legacy_probe_artifacts(data, age_h, dry=False, now=None):
    """Expire completed gate-probe scratch on the retired first controller (hosts.legacy_caller)."""
    now = time.time() if now is None else now
    root = os.path.join(os.path.realpath(data), "gate-probes")
    runs = os.path.join(root, "runs")
    out = {"host": heavy.LEGACY_OWNER, "caller_probes": True, "deleted": [], "errors": []}
    if not os.path.isdir(runs) or os.path.realpath(runs) != runs:
        return out
    try:
        with contextlib.ExitStack() as stack:
            for name in ("nightly.lock",):
                path = os.path.join(root, name)
                try:
                    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
                except FileNotFoundError:
                    continue
                lease = stack.enter_context(os.fdopen(fd))
                fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            paths = process_copy_paths([runs])
            if paths is None or paths:
                out["held"] = "open probe artifacts or unavailable process scan"
                return out
            for host in os.scandir(runs):
                if host.name not in heavy.MINI_HOSTS or not host.is_dir(follow_symlinks=False):
                    continue
                for run in os.scandir(host.path):
                    if not re.fullmatch(r"[a-f0-9]{32}", run.name) or not run.is_dir(follow_symlinks=False):
                        continue
                    retire_probe_output(run.path, age_h * 3600, now, dry, out)
    except BlockingIOError:
        out["held"] = "probe lock held"
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        out["errors"].append(str(error))
    return out


def retire_probe_output(run, age_s, now, dry, out):
    receipt_path = os.path.join(run, "probe-result.json")
    try:
        receipt = os.lstat(receipt_path)
    except FileNotFoundError:
        return
    if (not stat.S_ISREG(receipt.st_mode) or receipt.st_uid != os.getuid()
            or now - receipt.st_mtime < age_s):
        return
    for entry in os.scandir(run):
        if not re.fullmatch(r"[a-f0-9]{64}", entry.name):
            continue
        try:
            item = entry.stat(follow_symlinks=False)
            if (not stat.S_ISDIR(item.st_mode) or item.st_uid != os.getuid()
                    or now - item.st_mtime < age_s or contains_mount(entry.path)):
                continue
            size = size_bytes([entry.path], timeout_s=30)
            current = os.lstat(entry.path)
            if (size is None or (current.st_dev, current.st_ino, current.st_mtime_ns) !=
                    (item.st_dev, item.st_ino, item.st_mtime_ns) or os.lstat(receipt_path) != receipt
                    or contains_mount(entry.path)):
                continue
            if not dry:
                shutil.rmtree(entry.path)
            out["deleted"].append({"kind": "closed-probe-output", "path": entry.path, "bytes": size})
        except FileNotFoundError:
            continue
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
            out["errors"].append("%s: %s" % (entry.path, error))


def clean_pro_seeds(max_age_h, dry=False):
    """Reap old abandoned Pro seed staging trees, with a process/open-file check."""
    deleted, errors = [], []
    tmp = os.path.join(heavy.PRO_BASE, "tmp")
    if not os.path.isdir(tmp) or os.path.islink(tmp):
        return {"deleted": deleted, "errors": errors}
    if heavy._pro_live_copies() or heavy._warm_holder():
        return {"deleted": deleted, "errors": errors, "skipped": "Pro has live work"}
    def newest(path, depth=2):
        timestamp = os.lstat(path).st_mtime
        if depth:
            with os.scandir(path) as children:
                for child in children:
                    st = child.stat(follow_symlinks=False)
                    timestamp = max(timestamp, st.st_mtime)
                    if child.is_dir(follow_symlinks=False):
                        timestamp = max(timestamp, newest(child.path, depth - 1))
        return timestamp
    for item in os.scandir(tmp):
        match = re.fullmatch(r"seed-.+-(\d+)", item.name)
        if not match or not item.is_dir(follow_symlinks=False):
            continue
        try:
            st = item.stat(follow_symlinks=False)
            if time.time() - newest(item.path) < float(max_age_h) * 3600 or heavy._pid_alive(int(match.group(1))):
                continue
            if contains_mount(item.path):
                errors.append("Pro seed contains a mount: %s" % item.path)
                continue
            scan = subprocess.run(["/usr/sbin/lsof", "-t", "+D", item.path], capture_output=True, text=True, timeout=120)
            if scan.returncode == 0 or scan.stdout.strip():
                continue
            if scan.returncode != 1 or scan.stderr.strip():
                errors.append("open-file check failed: %s" % item.path)
                continue
            size = subprocess.run(["/usr/bin/du", "-sk", item.path], capture_output=True, text=True, timeout=300, check=True)
            size = int(size.stdout.split()[0]) * 1024
            again = os.stat(item.path, follow_symlinks=False)
            if (st.st_dev, st.st_ino, st.st_mtime_ns) != (again.st_dev, again.st_ino, again.st_mtime_ns) or time.time() - newest(item.path) < float(max_age_h) * 3600 or heavy._pro_live_copies() or heavy._warm_holder() or contains_mount(item.path):
                continue
            if not dry:
                target = os.path.join(tmp, "trash-%s-%d" % (item.name, os.getpid()))
                if os.path.lexists(target):
                    raise RuntimeError("temporary trash path occupied")
                os.rename(item.path, target)
                shutil.rmtree(target)
            deleted.append({"kind": "pro-seed", "path": item.path, "bytes": size})
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
            errors.append("%s: %s" % (item.path, error))
    return {"deleted": deleted, "errors": errors}


def release_lane_held(name, cfg):
    """Fail closed while a protected host has release work or its release-only overlay is active."""
    if name not in (cfg.get("cleanup") or {}).get("release_lane_exclude_hosts", []):
        return False
    disabled = (((cfg.get("machines") or {}).get(name) or {}).get("jobs") or {}).get("lane_off") or {}
    lanes = set(disabled.get("*") or [])
    if {"gate", "work", "batch", "hotfix"} <= lanes:
        return True
    try:
        if heavy.caller_name(cfg) == heavy.LEGACY_OWNER:
            path = os.path.join(heavy.REAL_HOME, ".local", "share", "ciq", "status.json")
            with open(path) as stream:
                status = json.load(stream)
        else:
            result = subprocess.run(["ssh", "-F", heavy.SSH_CONFIG, "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
                                     heavy.LEGACY_OWNER, "cat ~/.local/share/ciq/status.json"], capture_output=True, text=True,
                                    timeout=15, check=True)
            status = json.loads(result.stdout)
        if abs(time.time() - float(status["at"])) > 60 or not isinstance(status.get("running"), list):
            return True
        return any(row.get("host") == name and row.get("lane") == "release" for row in status["running"] if isinstance(row, dict))
    except (OSError, ValueError, KeyError, TypeError, subprocess.SubprocessError):
        return True


def pro_busy(host=None):
    """Names of live registered copies on the selected host."""
    out = set()
    d = heavy.LOCAL_RUN
    for f in os.listdir(d) if os.path.isdir(d) else []:
        try:
            j = json.load(open(os.path.join(d, f)))
            os.kill(j["pid"], 0)            # existence check only
            if host is not None and j.get("host") not in (None, host):
                continue
            if j.get("wt_name"):
                out.add(j["wt_name"])
        except Exception:
            pass
    return out


def remote_names(be):
    """wt name -> (source worktree, owner host or "") of each copy on the mini."""
    command = r"""cd %s/wt 2>/dev/null && for d in *; do
[ ! -L "$d" ] && [ -d "$d" ] || continue
source_path=; owner_host=
if [ ! -L "$d/.heavy" ] && [ -d "$d/.heavy" ]; then
  if [ ! -L "$d/.heavy/source" ] && [ -f "$d/.heavy/source" ]; then source_path=$(cat "$d/.heavy/source"); fi
  if [ ! -L "$d/.heavy/owner_host" ] && [ -f "$d/.heavy/owner_host" ]; then owner_host=$(cat "$d/.heavy/owner_host"); fi
fi
printf '%%s\t%%s\t%%s\n' "$d" "$source_path" "$owner_host"
done""" % shlex.quote(be.base)
    r = be._ssh(command, timeout=30)
    out = {}
    for line in r.stdout.splitlines():
        n, _, rest = line.partition("\t")
        s, _, owner = rest.partition("\t")
        if n and n != "*":
            out[n] = (s, owner.strip())
    return out


def gone_copies(names, srcmap, me, isdir=None):
    """Find missing sources for this host's copies and count missing foreign sources."""
    isdir = isdir or os.path.isdir
    gone, sources, owners, foreign = [], {}, {}, 0
    for n, (src, owner) in names.items():
        src = src or srcmap.get(n, "")
        sources[n] = src
        owners[n] = owner = owner or heavy.LEGACY_OWNER
        if src and not isdir(src):
            if owner == me:
                gone.append(n)
            else:
                foreign += 1
    return gone, sources, owners, foreign


EXTRA_REMOTE = r"""
import sys, os, json, time, glob, fcntl
REQ = json.loads(%(req)r)
sys.argv = ["cr_remote.py"]
os.environ["CR_REMOTE_BASE"] = REQ["base"]
sys.path.insert(0, os.path.dirname(REQ["runner"]))
import cr_remote as c
B = c.BASE
dry = REQ["dry"]
now = time.time()
out = {"deleted": [], "kept_busy": [], "errors": []}
pass_lock = open(os.path.join(B, "tmp", ".cleanup-pass.lock"), "a")
try:
    fcntl.flock(pass_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    print(json.dumps({"deleted": [], "errors": ["host cleanup already running"]}))
    sys.exit(0)
def delete(p, reason, kind, extra=None):
    if c.contains_mount(p):
        out["errors"].append("tree contains a mount: %%s" %% p)
        return 0.0
    measured = c.size_bytes([p], timeout_s=300) if kind == "copy" else None
    if kind == "copy" and measured is None:
        out["errors"].append("copy size unavailable: %%s" %% p)
        return 0.0
    gb = measured / 1e9 if measured is not None else c.du_gb(p)
    rec = {"kind": kind, "name": os.path.basename(p), "reason": reason, "gb": round(gb, 2)}
    if measured is not None:
        rec["bytes"] = measured
    rec.update(extra or {})
    if not dry:
        try:
            if os.path.isdir(p) and not os.path.islink(p):
                c.rm_tree(p, min_idle_s=REQ.get("wt_min_idle_s", 0) if kind == "copy" else 0,
                          claims_snapshot=claims if kind == "copy" else None,
                          prerequisite=(REQ.get("wt_prerequisites") or {}).get(os.path.basename(p)) if kind == "copy" else None,
                          cache_scan_started=now if kind == "nmcache" else None)
            else:
                os.unlink(p)
        except Exception as e:
            out["errors"].append("%%s: %%s" %% (p, e))
            return 0.0
    out["deleted"].append(rec)
    return gb
jobs = c.running_jobs(prune=not dry)
claims = c.claimed_copies() if not REQ.get("skip_wt", False) else set()
busy = set(REQ["busy"]) | {j.get("wt_name") for j in jobs} | claims
live = {j.get("job") for j in jobs}
skip = set(REQ["already_deleted"])
gone_wt = set(skip)
out["df_free_gb_before_extra"] = round(c.free_gb(), 1)
idle = []
cwds = c.process_copy_paths([os.path.join(B, "wt")])
for wt in (glob.glob(os.path.join(B, "wt", "*")) if not REQ.get("skip_wt", False) else []):
    name = os.path.basename(wt)
    if not c.known_router_copy(wt):
        if os.path.isdir(wt) and not os.path.islink(wt):
            out.setdefault("kept_unknown", []).append(name)
        continue
    if cwds is None or c.copy_has_process(wt, cwds):
        out["kept_busy"].append(name)
        continue
    prerequisite = (REQ.get("wt_prerequisites") or {}).get(name)
    if prerequisite and not os.path.exists(c.passwd_expanduser(prerequisite)):
        out["kept_busy"].append(name)
        continue
    if os.path.islink(wt) or not os.path.isdir(wt) or name in skip:
        continue
    if name in busy or c.copy_in_use(wt):
        out["kept_busy"].append(name)
        continue
    lu = c.cleanup_last_used(wt)
    if now - lu >= max(REQ["wt_idle_h"] * 3600, REQ.get("wt_min_idle_s", 0)):
        before = len(out["deleted"])
        delete(wt, "wt unused >= %%gh" %% REQ["wt_idle_h"], "copy", {"idle_h": round((now - lu) / 3600, 1)})
        if len(out["deleted"]) > before:
            gone_wt.add(name)
        else:
            idle.append((lu, name, wt))
    else:
        idle.append((lu, name, wt))
limit = int(REQ.get("max_idle_per_repo") or 0)
if limit > 0:
    groups = {}
    for lu, name, wt in idle:
        try:
            key = "mirror:" + json.load(open(os.path.join(wt, ".heavy", "git-seed"))).get("mirror")
        except Exception:
            key = "source:" + (name.rsplit("-", 1)[0] if "-" in name else name)
        groups.setdefault(key, []).append((lu, name, wt))
    for key, rows in groups.items():
        rows.sort(reverse=True)
        for lu, name, wt in rows[limit:]:
            if now - lu < REQ.get("wt_min_idle_s", 0) or c.copy_in_use(wt):
                continue
            before = len(out["deleted"])
            delete(wt, "more than %%d idle copies of %%s" %% (limit, key), "copy", {"idle_h": round((now - lu) / 3600, 1)})
            if len(out["deleted"]) > before:
                gone_wt.add(name)
# Count all idle copies, including protected recent copies. Only older candidates can be evicted.
cap = REQ.get("wt_idle_cap_gib")
if cap is not None:
    rows = []
    for lu, name, wt in idle:
        if name in gone_wt or c.copy_in_use(wt):
            continue
        if c.contains_mount(wt):
            out["errors"].append("copy contains a mount: %%s" %% wt)
            rows = []
            break
        size = c.size_bytes([wt])
        if size is None:
            out["errors"].append("copy size unavailable: %%s" %% wt)
            rows = []
            break
        rows.append((lu, name, wt, size))
    total = sum(row[3] for row in rows)
    for lu, name, wt, size in sorted(rows):
        if total <= float(cap) * 1073741824:
            break
        if now - lu < REQ.get("wt_min_idle_s", 0) or c.copy_in_use(wt):
            continue
        before = len(out["deleted"])
        delete(wt, "idle copies exceed %%g GiB" %% cap, "copy", {"idle_h": round((now - lu) / 3600, 1)})
        if len(out["deleted"]) > before:
            total -= size
            gone_wt.add(name)
cache_root = os.path.join(B, "nmcache")
reap_cache = REQ.get("reap_nmcache", True) and (c.LINUX or not os.path.islink(cache_root))
used = set()
for wt in (glob.glob(os.path.join(B, "wt", "*")) if reap_cache else []):
    if os.path.basename(wt) in gone_wt and dry:
        continue
    for root, dirs, files in os.walk(wt):
        if "node_modules" in dirs:
            try:
                used.add(open(os.path.join(root, "node_modules", ".heavy-hash")).read().strip())
            except OSError:
                pass
            dirs.remove("node_modules")
        dirs[:] = [d for d in dirs if d not in (".git", ".heavy", "dist", ".wrangler")]
cands = []
for cd in (glob.glob(os.path.join(cache_root, "*")) if reap_cache else []):
    h = os.path.basename(cd)
    if h in used or h in skip or not c.dependency_cache_entry(h) or os.path.islink(cd):
        continue
    try:
        lu = os.path.getmtime(cd)
        if os.path.exists(os.path.join(cd, ".last_used")):
            lu = max(lu, os.path.getmtime(os.path.join(cd, ".last_used")))
    except OSError:
        continue
    cands.append((lu, cd))
cands.sort()
freed = 0.0
keep = []
for lu, cd in cands:
    if now - lu >= REQ["nm_unused_days"] * 86400:
        freed += delete(cd, "nmcache unused >= %%gd" %% REQ["nm_unused_days"], "nmcache", {"idle_d": round((now - lu) / 86400, 1)})
    else:
        keep.append((lu, cd))
total = (c.du_gb(cache_root) if reap_cache else 0.0) - (freed if dry else 0.0)
for lu, cd in keep:
    if total <= REQ["nm_cap_gb"]:
        break
    total -= delete(cd, "nmcache LRU: total > %%g GB" %% REQ["nm_cap_gb"], "nmcache", {"idle_d": round((now - lu) / 86400, 1)})
out["nmcache_total_gb"] = round(total, 1)
out["df_free_gb_after"] = round(c.free_gb(), 1)
out["remaining_copies"] = len([w for w in glob.glob(os.path.join(B, "wt", "*")) if not (dry and os.path.basename(w) in gone_wt)])
print(json.dumps(out))
"""


COMBINED_WT_REMOTE = r"""
import sys, os, json, time, glob, fcntl
REQ = json.loads(%(req)r)
os.environ["CR_REMOTE_BASE"] = REQ["base"]
sys.path.insert(0, os.path.dirname(REQ["runner"]))
import cr_remote as c
active = c.BASE
legacy = c.passwd_expanduser(REQ["legacy"])
if not os.path.isabs(legacy):
    legacy = os.path.join(c.passwd_expanduser("~"), legacy)
out = {"deleted": [], "kept_busy": [], "errors": []}
if not os.path.isdir(legacy) or os.path.realpath(active) == os.path.realpath(legacy):
    print(json.dumps(out)); sys.exit(0)
lease = open(os.path.join(active, "tmp", ".cleanup-pass.lock"), "a")
try:
    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
except BlockingIOError:
    print(json.dumps({"deleted": [], "errors": ["host cleanup already running"]})); sys.exit(0)
now = time.time()
rows = []
claims_by_base = {}
cwds = c.process_copy_paths([os.path.join(active, "wt"), os.path.join(legacy, "wt")])
for base in (active, legacy):
    c.BASE = base
    claims = claims_by_base[base] = c.claimed_copies()
    busy = set(REQ["busy"]) | claims | {j.get("wt_name") for j in c.running_jobs(prune=False)}
    for wt in glob.glob(os.path.join(base, "wt", "*")):
        name = os.path.basename(wt)
        if os.path.islink(wt) or not os.path.isdir(wt) or (base == active and name in REQ["already_deleted"]):
            continue
        if not c.known_router_copy(wt):
            out.setdefault("kept_unknown", []).append({"root": base, "name": name})
            continue
        if name in busy or c.copy_in_use(wt) or cwds is None or c.copy_has_process(wt, cwds):
            out["kept_busy"].append({"root": base, "name": name})
            continue
        if c.contains_mount(wt):
            out["errors"].append("copy contains a mount: %%s" %% wt)
            print(json.dumps(out)); sys.exit(0)
        size = c.size_bytes([wt], timeout_s=300)
        if size is None:
            out["errors"].append("copy size unavailable: %%s" %% wt)
            print(json.dumps(out)); sys.exit(0)
        prerequisite = (REQ.get("wt_prerequisites") or {}).get(name)
        protected = bool(prerequisite and not os.path.exists(c.passwd_expanduser(prerequisite)))
        rows.append((c.cleanup_last_used(wt), base, name, wt, size, protected))
total = sum(row[4] for row in rows)
removed = set()
def remove(row, reason):
    lu, base, name, wt, size, protected = row
    if protected or now - lu < REQ["wt_min_idle_s"] or c.copy_in_use(wt):
        return False
    c.BASE = base
    try:
        if not REQ["dry"]:
            c.rm_tree(wt, min_idle_s=REQ["wt_min_idle_s"], claims_snapshot=claims_by_base[base],
                      prerequisite=(REQ.get("wt_prerequisites") or {}).get(name))
    except Exception as error:
        out["errors"].append("%%s: %%s" %% (wt, error))
        return False
    out["deleted"].append({"kind": "copy", "name": name, "root": base, "reason": reason,
                           "gb": round(size / 1e9, 2), "bytes": size})
    removed.add((base, name))
    return True
for row in sorted(rows):
    if now - row[0] >= REQ["wt_idle_h"] * 3600:
        if remove(row, "copy idle >= %%gh" %% REQ["wt_idle_h"]):
            total -= row[4]
limit = int(REQ.get("max_idle_per_repo") or 0)
if limit > 0:
    groups = {}
    for row in rows:
        if (row[1], row[2]) in removed:
            continue
        marker = os.path.join(row[3], ".heavy", "git-seed")
        try:
            if os.path.islink(marker):
                raise ValueError("linked marker")
            with open(marker) as stream:
                key = "mirror:" + json.load(stream).get("mirror")
        except Exception:
            key = "source:" + (row[2].rsplit("-", 1)[0] if "-" in row[2] else row[2])
        groups.setdefault(key, []).append(row)
    for key, group in groups.items():
        for row in sorted(group, reverse=True)[limit:]:
            if remove(row, "more than %%d idle copies of %%s" %% (limit, key)):
                total -= row[4]
for row in sorted(rows):
    if total <= float(REQ["wt_idle_cap_gib"]) * 1073741824:
        break
    if (row[1], row[2]) in removed:
        continue
    if remove(row, "idle copies across host exceed %%g GiB" %% REQ["wt_idle_cap_gib"]):
        total -= row[4]
out["idle_bytes_after"] = total
c.BASE = active
print(json.dumps(out))
"""


def extra_pass(be, dry, busy, opts, already, restricted=False, base=None):
    machine = be.cfg["machines"].get(be.name, {})
    req = {"base": base or be.base, "runner": be.runner_path, "dry": dry, "busy": sorted(busy), "already_deleted": sorted(already),
           "wt_idle_h": float(machine.get("cleanup_wt_idle_h", opts.get("wt_idle_h", 0.5))),
           "wt_min_idle_s": float(opts.get("wt_min_idle_s", 0)),
           "wt_idle_cap_gib": None if machine.get("cleanup_legacy_base_dir") else machine.get("cleanup_wt_idle_cap_gib"),
           "skip_wt": bool(machine.get("cleanup_legacy_base_dir")),
           "wt_prerequisites": machine.get("cleanup_copy_prerequisites", {}),
           "max_idle_per_repo": int(machine.get("cleanup_max_idle_copies_per_repo", 0) or 0),
           "results_max_h": opts.get("results_max_h", 2),
           "nm_unused_days": opts.get("nm_unused_days", 3),
           "reap_nmcache": not restricted,
           "nm_cap_gb": float(machine.get("cleanup_nm_cap_gb", opts.get("nm_cap_gb", 20)))}   # per-host cap
    code = EXTRA_REMOTE % {"req": json.dumps(req)}
    r = subprocess.run(be.ssh_base() + [be.host, "/usr/bin/nice -n 10 /usr/bin/python3 -B -"], input=code, capture_output=True, text=True, timeout=1800)
    try:
        return json.loads(r.stdout.strip().splitlines()[-1])
    except Exception:
        return {"errors": ["extra pass failed (%d): %s" % (r.returncode, r.stderr.strip()[-300:])]}


def combined_wt_pass(be, dry, busy, opts, already):
    machine = be.cfg["machines"][be.name]
    req = {"base": be.base, "runner": be.runner_path, "legacy": machine["cleanup_legacy_base_dir"], "dry": dry,
           "busy": sorted(busy), "already_deleted": sorted(already),
           "wt_idle_h": float(machine.get("cleanup_wt_idle_h", opts.get("wt_idle_h", 4))),
           "wt_min_idle_s": float(opts.get("wt_min_idle_s", 0)),
           "wt_idle_cap_gib": float(machine["cleanup_wt_idle_cap_gib"]),
           "max_idle_per_repo": int(machine.get("cleanup_max_idle_copies_per_repo", 0) or 0),
           "wt_prerequisites": machine.get("cleanup_copy_prerequisites", {})}
    code = COMBINED_WT_REMOTE % {"req": json.dumps(req)}
    r = subprocess.run(be.ssh_base() + [be.host, "/usr/bin/nice -n 10 /usr/bin/python3 -B -"],
                       input=code, capture_output=True, text=True, timeout=1800)
    try:
        return json.loads(r.stdout.strip().splitlines()[-1])
    except Exception:
        return {"deleted": [], "errors": ["combined copy pass failed (%d): %s" % (r.returncode, r.stderr.strip()[-300:])]}


def clean_host(name, cfg, dry, srcmap, busy, opts, restricted=False, job_temp_only=False):
    if release_lane_held(name, cfg):
        return {"host": name, "skipped": "release-only overlay or active/unknown release work"}
    # The path selects the bundle. Check it without capability probes or Docker startup.
    probe_cfg = dict(cfg)
    probe_cfg["capability_probes"] = {}
    probe_cfg["docker_start"] = []
    probe_cfg["machines"] = dict(cfg["machines"])
    probe_cfg["machines"][name] = dict(cfg["machines"][name], docker_start=[])
    be = heavy.backend_for(name, probe_cfg)
    try:
        installed = be._ssh("test -f " + shlex.quote(be.runner_path), timeout=30)
        if installed.returncode and not be.push_runner():
            return {"host": name, "error": "runner installation failed"}
    except heavy.SSH_FAULTS:
        return {"host": name, "error": "runner installation check failed"}
    if release_lane_held(name, cfg):
        return {"host": name, "skipped": "release-only overlay or active/unknown release work"}
    if job_temp_only:
        result = subprocess.run(be.ssh_base() + [be.host, "/usr/bin/nice -n 10 env " + be.remote_command("cleanup")],
                                input=json.dumps(dict(job_temp_only=True, dry=dry)), capture_output=True, text=True, timeout=1800)
        try:
            return json.loads(result.stdout.strip().splitlines()[-1])
        except (ValueError, IndexError):
            return dict(host=name, errors=["job temp sweep failed: " + result.stderr[-300:]])
    machine = cfg["machines"][name]
    budget = machine.get("storage_budget")
    trees = {}
    # Legacy tree capacity has its own lock. Budgeted hosts trim trees with the other warm storage.
    if not budget:
        tree_result = subprocess.run(be.ssh_base() + [be.host, "/usr/bin/nice -n 10 env " + be.remote_command("trim-trees")],
                                    input=json.dumps({"overlay": cfg["machines"][name].get("overlay_copies"), "dry": dry}),
                                    capture_output=True, text=True, timeout=1800)
        try:
            trees = json.loads(tree_result.stdout.strip().splitlines()[-1])
        except (ValueError, IndexError):
            trees = {"errors": ["tree trim failed (%d): %s" % (tree_result.returncode, tree_result.stderr[-300:])]}
        try:
            os.makedirs(os.path.dirname(LOG), exist_ok=True)   # a fresh install has no data folder yet
        except FileExistsError:
            pass
        with open(LOG, "a") as stream:
            stream.write(json.dumps(dict(ts=heavy.now_iso(), host=name, dry=dry, trees=trees)) + "\n")
    names = remote_names(be)
    me = heavy.caller_name(cfg)
    gone, sources, owners, foreign = gone_copies(names, srcmap, me)
    router_only = machine.get("cleanup_router_only")
    free_floor = (heavy.internal_disk_floor(name, cfg) * (2**30 / 1e9 if budget else 1) if router_only or budget
                  else float(machine.get("cleanup_min_free_gb", opts.get("min_free_gb", 25))))
    req = {"gone": gone, "sources": sources, "busy": sorted(busy), "owner": me, "trees_trimmed": True,
           "copy_busy": cfg.get("copy_busy"),   # the reaper ends what ended jobs left in a copy
           "job_containment": cfg.get("job_containment"),   # job cgroups / recorded pids of ended jobs
           "overlay": machine.get("overlay_copies"),   # the reaper's tree cap and idle time for per-job copies
           "wt_min_idle_s": float(opts.get("wt_min_idle_s", 0)),
           "wt_prerequisites": machine.get("cleanup_copy_prerequisites", {}),
           "results_max_h": opts.get("results_max_h"),
           "incoming_max_h": opts.get("incoming_max_h"),
           "docker_prune_h": machine.get("cleanup_docker_prune_h") if name == heavy.AGENT_HOME_HOST else None,
           "root_idle_s": float(machine.get("cleanup_root_idle_s", 1800)),
           "storage_bases": [b for b in (be.base, (machine.get("gate_storage") or {}).get("base_dir"), machine.get("cleanup_legacy_base_dir")) if b],
           "idle_h": float(machine.get("cleanup_wt_idle_h", min(opts.get("idle_h", 24), opts.get("results_max_h", 2)))),
           "min_free_gb": free_floor,
           "nm_idle_days": min(opts.get("nm_idle_days", 7), opts.get("nm_unused_days", 3)), "dry": dry,
           "reap_e2e": False, "reap_docker_stale": False}  # Preserve containers/volumes outside the explicit age rule.
    if budget:
        req["storage_budget"] = budget
        if not restricted and not opts.get("_after_job"):
            req["failed_output_disposals"] = failed_outputs.for_cleanup(
                heavy.LOG, heavy.REAL_HOME,
                tuple(h for h, machine in cfg["machines"].items() if machine.get("storage_budget")),
                int(time.time() // 60) * 60,
            ).get(name, [])
            pressure = heavy.storage_pressure_policy(name, cfg)
            sources = {heavy.job_repo_key(path): path for path in heavy.seeds_cfg(cfg)["periodic_paths"]
                       if os.path.isdir(path) and not os.path.islink(path)}
            sources.pop(None, None)
            if sources and pressure.get("enabled"):
                target = free_floor + pressure["copy_gb"]
                try:
                    verified = mirror_retention.verify_mirrors(be, sources, target, budget["warm_gib"],
                                                               pressure["min_idle_s"])
                    if verified:
                        req.update(verified_mirrors=verified, min_free_gb=target, dependency_floor_gb=free_floor)
                except (OSError, TypeError, ValueError, subprocess.SubprocessError) as error:
                    print("%s mirror verification deferred: %s" % (name, type(error).__name__), file=sys.stderr)
    if machine.get("cleanup_legacy_base_dir"):
        req["idle_h"] = float(machine.get("cleanup_wt_idle_h", opts.get("wt_idle_h", 4)))
    if router_only:
        req.update(reap_e2e=False, reap_orphans=False, reap_job_roots=False,
                   reap_docker_stale=False, purge_trash=False)
    if restricted:
        req.update(gone=[], idle_h=float(machine.get("cleanup_wt_idle_h", opts.get("wt_idle_h", 4))), min_free_gb=0,
                   reap_e2e=False, reap_orphans=False, reap_job_roots=False, reap_docker_stale=False,
                   reap_nmcache=False, purge_trash=False)
    mac_storage = opts.get("mac_router_storage", {}) if machine.get("platform", "darwin") == "darwin" else {}
    if mac_storage:
        req.update(reap_nmcache=True, router_trash_h=mac_storage["trash_h"], purge_trash=False,
                   job_artifact_retention=mac_storage.get("job_artifacts"),
                   tool_stage_h=mac_storage.get("tool_stage_h"),
                   mac_audit_log_mb=mac_storage.get("audit_log_mb"),
                   native_temp_host=name)
    trash_h = machine.get("cleanup_router_trash_h")
    if trash_h is not None:
        req.update(router_trash_h=trash_h, purge_trash=False)
    cache_restricted = restricted and not mac_storage
    r = subprocess.run(be.ssh_base() + [be.host, "/usr/bin/nice -n 10 env " + be.remote_command("cleanup")],
                       input=json.dumps(req), capture_output=True, text=True, timeout=1800)
    try:
        res = json.loads(r.stdout.strip().splitlines()[-1])
    except Exception:
        return {"host": name, "error": "cleanup failed (%d): %s" % (r.returncode, r.stderr.strip()[-300:])}
    res["host"] = name
    reading = (res.get("storage_budget") or {}).get("reading")
    if reading and not reading.get("complete"):
        reading = reading.get("last_complete") or reading
    if reading and not dry:
        heavy.write_json_atomic(os.path.join(heavy.DATA, "mac-storage-%s.json" % name), reading)
    res["trees"] = trees
    if res.get("skipped"):
        return res
    seen = {(d.get("kind"), d.get("name")) for d in res.get("deleted", [])}
    ex = {} if budget else extra_pass(be, dry, busy, opts, {n for k, n in seen}, restricted=cache_restricted)
    res.setdefault("deleted", []).extend(d for d in ex.get("deleted", []) if (d.get("kind"), d.get("name")) not in seen)
    if ex.get("errors"):
        res.setdefault("errors", []).extend(ex["errors"])
    legacy = machine.get("cleanup_legacy_base_dir")
    if legacy:
        already = {d.get("name") for d in res.get("deleted", []) if d.get("kind") == "copy"}
        combined = combined_wt_pass(be, dry, busy, opts, already)
        res.setdefault("deleted", []).extend(combined.get("deleted", []))
        res.setdefault("errors", []).extend(combined.get("errors", []))
        res["combined_kept_busy"] = combined.get("kept_busy", [])
        res["combined_kept_unknown"] = combined.get("kept_unknown", [])
        res["combined_idle_bytes_after"] = combined.get("idle_bytes_after")
        legacy_req = dict(req, gone=[], sources={}, idle_h=10 ** 9, min_free_gb=0, reap_e2e=False,
                          reap_orphans=False, reap_job_roots=False, reap_docker_stale=False, reap_nmcache=False,
                          purge_trash=False, docker_prune_h=None)
        # Use the current runner for both roots. Never execute a retired legacy runner.
        internal_gates = bool(machine.get("gate_storage"))
        if internal_gates:
            legacy_req.update(reap_nmcache=not cache_restricted,
                              nm_idle_days=min(opts.get("nm_idle_days", 7), opts.get("nm_unused_days", 3)))
            legacy_req["trees_trimmed"] = False
            legacy_req["overlay"] = machine.get("overlay_copies")
        command = "/usr/bin/nice -n 10 env CR_REMOTE_BASE=%s /usr/bin/python3 -B %s cleanup" % (
            shlex.quote(legacy), shlex.quote(be.runner_path))
        legacy_result = subprocess.run(be.ssh_base() + [be.host, command], input=json.dumps(legacy_req),
                                       capture_output=True, text=True, timeout=1800)
        try:
            old = json.loads(legacy_result.stdout.strip().splitlines()[-1])
            res["legacy_base"] = legacy
            res.setdefault("deleted", []).extend(dict(d, root=legacy) for d in old.get("deleted", []))
            res.setdefault("errors", []).extend(old.get("errors", []))
            if old.get("skipped"):
                res.setdefault("errors", []).append("legacy cleanup: " + old["skipped"])
            elif internal_gates and mac_storage:
                internal_extra = extra_pass(be, dry, busy, opts, {d["name"] for d in old.get("deleted", [])}, base=legacy)
                res["internal_nmcache_total_gb"] = internal_extra.get("nmcache_total_gb")
                res["deleted"].extend(dict(d, root=legacy) for d in internal_extra.get("deleted", []))
                res.setdefault("errors", []).extend(internal_extra.get("errors", []))
        except Exception:
            res.setdefault("errors", []).append("legacy cleanup failed (%d): %s" % (legacy_result.returncode, legacy_result.stderr.strip()[-300:]))
    for k in ("df_free_gb_after", "remaining_copies", "nmcache_total_gb", "df_free_gb_before_extra"):
        if k in ex:
            res[k] = ex[k]
    res["kept_busy"] = sorted(set(res.get("kept_busy") or []) | set(ex.get("kept_busy", []))) or None
    res["kept_unknown"] = sorted(set(res.get("kept_unknown", [])) | set(ex.get("kept_unknown", [])))
    res["unknown_source_copies"] = sum(1 for n in names if not sources.get(n))
    res["caller"] = me
    res["owners"] = owners                 # wt name -> owner host (no tag: the legacy caller)
    res["foreign_gone_skipped"] = foreign
    return res


def trim_colima(name, cfg, be=None, dry=False):
    machine = cfg["machines"].get(name, {})
    if machine.get("backend", "ssh") != "ssh" or "docker" not in machine.get("roles", []):
        return None
    started = time.monotonic()
    event = dict(kind="fstrim", status="error", trigger=None, trimmed_bytes=None,
                 datadisk_allocated_bytes_before=None, datadisk_allocated_bytes_after=None,
                 internal_free_gib=None, duration_s=0.0, error=None)
    try:
        be = be or heavy.backend_for(name, cfg)
        command = be.remote_command("fstrim")
        result = be._ssh(command, input=json.dumps(dict(docker_role=True, dry=dry)), timeout=150)
        if result.returncode:
            raise RuntimeError("fstrim transport exited %d: %s" % (result.returncode, result.stderr.strip()))
        record = json.loads(result.stdout.strip())
        if record is None:
            return None
        if not isinstance(record, dict) or record.get("kind") != "fstrim" or record.get("status") not in ("ok", "skipped", "error", "dry-run"):
            raise ValueError("invalid fstrim response")
        if not event.keys() <= record.keys():
            raise ValueError("incomplete fstrim response")
        event.update((key, record[key]) for key in event)
        if event["error"] is not None:
            event["error"] = str(event["error"])[:500]
    except Exception as error:
        event.update(status="error", duration_s=round(time.monotonic() - started, 3), error=str(error)[:500])
    event.update(ts=heavy.now_iso(), host=name, dry=dry)
    return event


def log_fstrim(name, cfg, dry=False):
    event = trim_colima(name, cfg, dry=dry)
    if event is not None:
        with open(LOG, "a") as stream:
            stream.write(json.dumps(event) + "\n")
    return event


def sysv_shm_event():
    return dict(kind="sysv_shm", status="error", trigger=None, removed_ids=[], removed_count=0,
                kept_count=None, observed_count=None, unreadable_count=None, capacity=None, semaphore_count=None,
                semaphore_limit=None, semaphore_status="unknown", semaphore_error=None,
                candidate_ids=[], would_remove_ids=[], duration_s=0.0, error=None)


def validate_sysv_shm(record):
    fields = sysv_shm_event()
    if not isinstance(record, dict) or not fields.keys() <= record.keys() or record["kind"] != "sysv_shm":
        raise ValueError("incomplete sysv-shm response")
    if (record["status"] not in ("ok", "skipped", "error", "dry-run")
            or record["trigger"] not in (None, "interval", "pressure", "rate-limit", "lock-busy", "unsupported-backend")
            or record["semaphore_status"] not in ("unknown", "counts-only", "unsupported-safety-fields", "error")):
        raise ValueError("invalid sysv-shm status")
    for key in ("removed_count", "kept_count", "observed_count", "unreadable_count", "capacity",
                "semaphore_count", "semaphore_limit"):
        value = record[key]
        if value is None and key != "removed_count":
            continue
        if type(value) is not int or value < (1 if key in ("capacity", "semaphore_limit") else 0):
            raise ValueError("invalid sysv-shm count")
    ids = record["removed_ids"]
    for key in ("removed_ids", "candidate_ids", "would_remove_ids"):
        values = record[key]
        if (not isinstance(values, list) or len(values) > 4096
                or any(type(value) is not int or not 0 <= value <= 2147483647 for value in values)
                or len(set(values)) != len(values)):
            raise ValueError("invalid sysv-shm IDs")
    if record["removed_count"] != len(ids):
        raise ValueError("invalid sysv-shm removed count")
    observed, kept = record["observed_count"], record["kept_count"]
    unreadable = record["unreadable_count"]
    if unreadable is not None and (observed is None or unreadable > observed):
        raise ValueError("inconsistent sysv-shm unreadable count")
    if (ids and observed is None) or (observed is not None and record["removed_count"] > observed):
        raise ValueError("inconsistent sysv-shm removal count")
    if kept is not None and (observed is None or kept != observed - len(ids)):
        raise ValueError("inconsistent sysv-shm kept count")
    duration = record["duration_s"]
    if type(duration) not in (int, float) or not math.isfinite(duration) or duration < 0:
        raise ValueError("invalid sysv-shm duration")
    for key in ("error", "semaphore_error"):
        if record[key] is not None and not isinstance(record[key], str):
            raise ValueError("invalid sysv-shm error")
    fields.update((key, record[key]) for key in fields)
    for key in ("error", "semaphore_error"):
        if fields[key] is not None:
            fields[key] = fields[key][:500]
    return fields


def write_sysv_shm_event(name, dry, event):
    event.update(ts=heavy.now_iso(), host=name, dry=dry)
    with open(LOG, "a") as stream:
        stream.write(json.dumps(event) + "\n")
    return event


def skip_sysv_shm(name, dry, trigger):
    event = sysv_shm_event()
    event.update(status="skipped", trigger=trigger)
    return write_sysv_shm_event(name, dry, event)


def log_sysv_shm(name, cfg, dry=False):
    started = time.monotonic()
    event = sysv_shm_event()
    try:
        if cfg["machines"][name].get("backend", "ssh") not in ("ssh", "local"):
            event.update(status="skipped", trigger="unsupported-backend")
        else:
            be = heavy.backend_for(name, cfg)
            command = be.remote_command("sysv-shm")
            result = be._ssh(command, input=json.dumps(dict(dry=dry)), timeout=120)
            if result.returncode:
                raise RuntimeError("sysv-shm transport exited %d: %s" % (result.returncode, result.stderr.strip()[:300]))
            if len(result.stdout) > 65536:
                raise ValueError("oversized sysv-shm response")
            event = validate_sysv_shm(json.loads(result.stdout.strip()))
    except Exception as error:
        event = sysv_shm_event()
        event.update(error=str(error)[:500], duration_s=round(time.monotonic() - started, 3))
    return write_sysv_shm_event(name, dry, event)


KNOWN_FLAGS = {"--dry-run", "--storage-only", "--caller-only", "--fstrim-only", "--sysv-only", "--host", "--json", "--force", "--extra", "--quiet",
               "--after-job", "--"}


def compact_ownership(owned, keep=50):
    """Count held retirements by reason and cap the list of other retirements."""
    if not isinstance(owned, dict) or not isinstance(owned.get("retirements"), list):
        return owned
    held = {}
    rest = []
    for entry in owned["retirements"]:
        if isinstance(entry, dict) and entry.get("action") == "held":
            key = str(entry.get("reason"))
            held[key] = held.get(key, 0) + 1
        else:
            rest.append(entry)
    out = dict(owned)
    out["retirements"] = rest[:keep]
    out["retirements_truncated"] = max(0, len(rest) - keep)
    out["held"] = held
    return out


def rotate_log(cfg):
    """Keep one generation of cleanup.log past the size cap; rotate under the lock that history expiry holds."""
    cap = float((cfg.get("cleanup") or {}).get("log_cap_mb", 256)) * 1048576
    try:
        with open(os.path.join(heavy.DATA, "log-rotate.lock"), "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if cap > 0 and os.path.getsize(LOG) > cap:
                os.replace(LOG, LOG + ".1")
    except OSError:
        pass


def prepare_data(cfg, dry):
    """Create the data folder and rotate its large append-only logs by rename (router/log_rotation.py)."""
    os.makedirs(heavy.DATA, exist_ok=True)
    opts = cfg.get("cleanup") or {}
    events = [] if dry else log_rotation.rotate_logs(
        (heavy.LOG, heavy.TIMING_LOG, os.path.join(heavy.DATA, "queue.log")), float(opts.get("jsonl_rotate_mb", 256)),
        int(opts.get("jsonl_archives", 4)), os.path.join(heavy.DATA, "log-rotate.lock"))
    if events:
        with open(LOG, "a") as stream:
            stream.write(json.dumps(dict(ts=heavy.now_iso(), log_rotation=events)) + "\n")
    return events


def maintain_ownership(host, cfg, dry):
    try:
        acks = [] if dry else heavy.retry_saved_collections(host, cfg)
        owned = heavy.backend_for(host, cfg).storage(None, action="maintain", dry=dry,
            internal_scratch_gb=heavy.gate_cfg(cfg).get("internal_scratch_gb", 40),
            civol_jobs_gb=heavy.gate_cfg(cfg).get("civol_jobs_gb", 40))
        rotate_log(cfg)
        with open(LOG, "a") as stream:
            stream.write(json.dumps(dict(ts=heavy.now_iso(), host=host, ownership=compact_ownership(owned), acknowledgments=acks)) + "\n")
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        pass


def clean_release_stores(cfg, hosts, only, rule, dry):
    """Retire old releases of the two callers with a store: the local caller's even when it runs no CI jobs (admission
    and drain state do not own it), the legacy owner's over SSH. A host backend's CI user never cleans the agent home."""
    me = heavy.caller_name(cfg)
    results = []
    repo_base = os.path.join(heavy.REAL_HOME, ".local/share/compute-router-repo")
    for name in (hosts if only else [me] + [h for h in hosts if h != me]) if rule else ():
        local = name == me and me in (heavy.AGENT_HOME_HOST, heavy.LEGACY_OWNER)
        if not local and name != heavy.LEGACY_OWNER:
            continue
        try:
            if local:
                from release_cleanup import clean_releases
                record = clean_releases(repo_base, os.path.join(repo_base, "src"), rule, dry)
            else:
                from release_cleanup import known_commits
                commits = known_commits(os.path.join(repo_base, "src"))
                be = heavy.backend_for(name, cfg)
                command = "/usr/bin/nice -n 10 /usr/bin/python3 ~/.local/share/compute-router-repo/current/router/release_cleanup.py"
                result = subprocess.run(be.ssh_base() + [be.host, command],
                                        input=json.dumps(dict(rule=rule, dry=dry, verified_commits=commits)),
                                        capture_output=True, text=True, timeout=1800)
                if result.returncode:
                    raise RuntimeError("release cleanup failed: " + result.stderr[-300:])
                record = json.loads(result.stdout.strip().splitlines()[-1])
            record["host"] = name
        except (OSError, ValueError, RuntimeError, IndexError, subprocess.SubprocessError) as error:
            record = dict(host=name, kind="router-releases", errors=[str(error)])
        results.append(record)
        with open(LOG, "a") as stream:
            stream.write(json.dumps(dict(ts=heavy.now_iso(), release_cleanup=record)) + "\n")
    return results


def expire_history(cfg, dry):
    """Seven-day expiry of this caller's closed router logs and finished PR gate logs and work (router/history_expiry.py)."""
    record = history_expiry.expire(heavy.DATA, dry)
    record["host"] = heavy.caller_name(cfg)
    with open(LOG, "a") as stream:
        stream.write(json.dumps(dict(ts=heavy.now_iso(), history_expiry=record)) + "\n")
    return record


def main():
    a = sys.argv[1:]
    unknown = [arg for arg in a if arg.startswith("-") and arg not in KNOWN_FLAGS]
    if unknown:
        raise SystemExit("usage: cleanup.py [--dry-run] [--json] [--host NAME] [--fstrim-only | --sysv-only]; "
                         "unknown: %s" % " ".join(unknown))
    dry = "--dry-run" in a
    restricted = "--storage-only" in a
    caller_only = "--caller-only" in a
    fstrim_only = "--fstrim-only" in a
    sysv_only = "--sysv-only" in a
    if sysv_only:
        flags = [arg for arg in a if arg.startswith("--")]
        if (set(flags) - {"--sysv-only", "--host", "--dry-run", "--json"} or len(set(flags)) != len(flags)
                or "--host" not in a or a.index("--host") + 1 >= len(a)
                or a[a.index("--host") + 1].startswith("--") or len(a) != len(flags) + 1):
            raise SystemExit("--sysv-only requires --host NAME and accepts only --dry-run and --json")
    if fstrim_only and ("--host" not in a or a.index("--host") + 1 >= len(a) or a[a.index("--host") + 1].startswith("--")):
        raise SystemExit("--fstrim-only requires --host NAME")
    only = a[a.index("--host") + 1] if "--host" in a else None
    cfg = heavy.load_cfg()
    if (fstrim_only or sysv_only) and only not in cfg["machines"]:
        raise SystemExit("unknown host: %s" % only)
    opts = cfg.get("cleanup", {})
    if "--after-job" in a:
        opts = dict(opts, _after_job=True)
    hosts = [only] if only else [h for h, m in cfg["machines"].items() if m.get("backend", "ssh") in ("ssh", "local")]
    prepare_data(cfg, dry)
    if sysv_only:
        events = [] if only in cfg.get("never_use_hosts", []) else [log_sysv_shm(only, cfg, dry)]
        if "--json" in a:
            print(json.dumps(events, indent=1))
        return
    if fstrim_only:
        event = None if only in cfg.get("never_use_hosts", []) else log_fstrim(only, cfg, dry)
        if "--json" in a:
            print(json.dumps([event] if event is not None else [], indent=1))
        return
    results = []
    if not caller_only and "--after-job" not in a:
        results.extend(clean_release_stores(cfg, hosts, only, opts.get("router_releases"), dry))
        if only in (None, heavy.caller_name(cfg)):
            results.append(expire_history(cfg, dry))
    slot_limit = opts.get("worktree_idle_max_per_source")
    if slot_limit is not None:
        with open(STAMP % "caller-slots" + ".lock", "a") as slot_lock:
            try:
                fcntl.flock(slot_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                stamp = STAMP % "caller-slots"
                due = dry or "--after-job" not in a or not os.path.exists(stamp) or time.time() - os.path.getmtime(stamp) >= opts.get("after_job_min_interval_s", 120)
                if due:
                    slots = clean_slot_trees(heavy.WORKTREE_SLOT_DIR, slot_limit, dry)
                    slots.update(host=heavy.caller_name(cfg), caller_slots=True)
                    results.append(slots)
                    if heavy.caller_name(cfg) == heavy.LEGACY_OWNER and opts.get("pro_seed_max_h") is not None:
                        seeds = clean_pro_seeds(opts["pro_seed_max_h"], dry)
                        seeds.update(host=heavy.LEGACY_OWNER, caller_seeds=True)
                        results.append(seeds)
                    if heavy.caller_name(cfg) == heavy.LEGACY_OWNER and heavy.pro_copies_cfg(cfg).get("warm_state_cap_gib") is not None:
                        capture = io.StringIO()
                        try:
                            with contextlib.redirect_stderr(capture):
                                heavy.cmd_pro_gc(cfg, dry=dry)
                            pro_gc = json.loads(capture.getvalue().strip().splitlines()[-1])
                        except (OSError, ValueError, IndexError, RuntimeError, subprocess.SubprocessError):
                            pro_gc = {"error": "Pro GC did not return a result", "detail": capture.getvalue()[-500:]}
                        pro_gc.update(host=heavy.LEGACY_OWNER, caller_pro_gc=True)
                        results.append(pro_gc)
                    receipt_rule = opts.get("mac_router_storage", {}).get("caller_receipts")
                    if heavy.caller_name(cfg) == heavy.LEGACY_OWNER and receipt_rule:
                        results.append(clean_legacy_caller_receipts(heavy.DATA, receipt_rule, dry))
                        if receipt_rule.get("retired_probe_h"):
                            results.append(clean_legacy_probe_artifacts(heavy.DATA, receipt_rule["retired_probe_h"], dry))
                    if not dry:
                        open(stamp, "w").close()
                    with open(LOG, "a") as f:
                        f.write(json.dumps(dict(ts=heavy.now_iso(), dry=dry, slots=slots)) + "\n")
                        for local_result in results:
                            if any(local_result.get(key) for key in ("caller_seeds", "caller_pro_gc", "caller_receipts", "caller_probes")):
                                f.write(json.dumps(dict(ts=heavy.now_iso(), dry=dry, result=local_result)) + "\n")
            except BlockingIOError:
                pass
    if caller_only:
        print(json.dumps(results, indent=1))
        return
    if (restricted and "--after-job" not in a and heavy.LEGACY_OWNER in hosts
            and heavy.caller_name(cfg) == heavy.AGENT_HOME_HOST and opts.get("mac_router_storage")):
        be = heavy.backend_for(heavy.LEGACY_OWNER, cfg)
        command = "/usr/bin/nice -n 10 /usr/bin/python3 ~/.local/share/compute-router/cleanup.py --caller-only"
        try:
            response = be._ssh(command + (" --dry-run" if dry else ""), timeout=300)
            if response.returncode:
                raise RuntimeError(response.stderr.strip()[-300:])
            caller_results = json.loads(response.stdout)
            results.extend(caller_results)
            with open(LOG, "a") as stream:
                stream.write(json.dumps({"ts": heavy.now_iso(), "dry": dry, heavy.LEGACY_OWNER + "_caller": caller_results}) + "\n")
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
            results.append(dict(host=heavy.LEGACY_OWNER, error="caller storage: %s" % error))
    for h in hosts:
        if h in cfg.get("never_use_hosts", []):
            # Draining job admission must not strand old temp on the laptop.
            # This branch runs only the narrow temp sweep, with no other upkeep.
            if "--after-job" not in a and cfg["machines"][h].get("platform", "darwin") == "darwin":
                res = clean_host(h, cfg, dry, {}, set(), opts, job_temp_only=True)
                results.append(res)
                with open(LOG, "a") as stream:
                    stream.write(json.dumps(dict(ts=heavy.now_iso(), host=h, dry=dry, job_temp=res)) + "\n")
            continue
        if release_lane_held(h, cfg):
            results.append({"host": h, "skipped": "release-only overlay or active/unknown release work"})
            continue
        router_only = bool(cfg["machines"][h].get("cleanup_router_only"))
        lockf = None
        try:
            if "--after-job" in a and not restricted and not router_only:
                maintain_ownership(h, cfg, dry)
            lockf = open(STAMP % h + ".lock", "w")
            try:
                fcntl.flock(lockf, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                skip_sysv_shm(h, dry, "lock-busy")
                continue
            if "--after-job" not in a and not restricted and not router_only:
                maintain_ownership(h, cfg, dry)
            stamp = STAMP % h
            if "--after-job" in a and os.path.exists(stamp) and time.time() - os.path.getmtime(stamp) < opts.get("after_job_min_interval_s", 120):
                skip_sysv_shm(h, dry, "rate-limit")
                continue
            open(stamp, "w").close()
            if restricted:
                pass
            elif cfg["machines"][h].get("guest"):      # a borrowed (guest) host gets copy cleanup only, no ipcrm
                skip_sysv_shm(h, dry, "guest-host")
            else:
                log_sysv_shm(h, cfg, dry)
            res = clean_host(h, cfg, dry, {} if restricted else known_sources(), pro_busy(h), opts, restricted=restricted)
            results.append(res)
            if not dry and "--after-job" not in a and not restricted and not router_only:         # keep the Git mirrors warm (seeds.periodic_paths)
                try:
                    res["mirrors"] = [(p, {k: v for k, v in i.items() if k in ("mirror", "hit", "mode", "pack_mb", "seed_s", "reason")})
                                      for p, i in heavy.mirror_refresh(h, cfg, quiet=True)]
                except Exception as error:
                    res.setdefault("errors", []).append("mirror refresh: %s" % str(error)[:200])
            ts = heavy.now_iso()
            with open(LOG, "a") as f:
                for d in res.get("deleted", []):
                    f.write(json.dumps(dict(d, ts=ts, host=h, dry=dry)) + "\n")
                if res.get("docker_prune"):
                    f.write(json.dumps(dict(ts=ts, host=h, dry=dry, docker_prune=res["docker_prune"])) + "\n")
                f.write(json.dumps({"ts": ts, "host": h, "dry": dry, "summary": True,
                                    "trigger": "after-job" if "--after-job" in a else "manual/launchd",
                                    "df_free_gb_before": res.get("df_free_gb_before"), "df_free_gb_after": res.get("df_free_gb_after"),
                                    "deleted": len(res.get("deleted", [])),
                                    "gb": round(sum(d.get("gb", (d.get("bytes") or 0) / 1e9) for d in res.get("deleted", [])), 2),
                                    "kept_busy": res.get("kept_busy"), "remaining_copies": res.get("remaining_copies"),
                                    "reaped_orphans": res.get("reaped_orphans") or None,
                                    "job_artifacts": res.get("job_artifacts"),
                                    "tool_stages": res.get("tool_stages"),
                                    "audit_logs": res.get("audit_logs"),
                                    "error": res.get("error") or res.get("errors") or None}) + "\n")
        finally:
            if lockf is not None:
                lockf.close()
            if not restricted and not router_only:
                log_fstrim(h, cfg, dry)
    if "--json" in a:
        print(json.dumps(results, indent=1))
    elif "--after-job" not in a:
        for r in results:
            if r.get('kind') == 'router-releases':
                print('%-7s router releases: %d %s; errors %s%s' % (
                    r['host'], len(r.get('deleted', [])), 'would remove' if dry else 'removed',
                    r.get('errors') or 'none', '; ' + r['skipped'] if r.get('skipped') else ''))
                continue
            if r.get("kind") == "history":
                print("%-7s history over %d d: %d %s, %.2f GB; errors %s%s" % (
                    r["host"], r["days"], len(r["deleted"]), "would remove" if dry else "removed", r["bytes"] / 1e9,
                    r["errors"] or "none", "; logs: " + r["skipped_logs"] if r.get("skipped_logs") else ""))
                continue
            if r.get("caller_pro_gc"):
                print("%-7s Pro GC: %d %s; %s" % (r["host"], len(r.get("removed", [])), "would remove" if dry else "removed", r.get("error") or "ok"))
                continue
            if r.get("caller_seeds"):
                print("%-7s Pro seeds: %d %s; errors %s" % (r["host"], len(r["deleted"]), "would remove" if dry else "removed", r["errors"] or "none"))
                continue
            if r.get("caller_receipts") or r.get("caller_probes"):
                store = "receipts" if r.get("caller_receipts") else "probe output"
                print("%-7s caller %s: %d %s; errors %s" %
                      (r["host"], store, len(r["deleted"]), "would remove" if dry else "removed", r["errors"] or "none"))
                continue
            if r.get("caller_slots"):
                print("%-7s slot trees: %d %s; errors %s" % (r["host"], len(r["deleted"]), "would remove" if dry else "removed", r["errors"] or "none"))
                continue
            if r.get("error") or r.get("skipped"):
                print("%-7s %s" % (r["host"], r.get("error") or r.get("skipped")))
                continue
            kinds = {}
            for d in r["deleted"]:
                k = d["reason"].split(":")[0].split(",")[0]
                kinds.setdefault(k, [0, 0.0])
                kinds[k][0] += 1
                kinds[k][1] += d["gb"]
            by_owner = {}
            for owner in (r.get("owners") or {}).values():
                by_owner[owner] = by_owner.get(owner, 0) + 1
            print("%-7s df free %s -> %s GB (freed %.1f GB)%s; deleted %d (%s); kept busy %s; copies left %s; "
                  "owners %s (this host: %s; other hosts' gone sources not judged: %d)" % (
                r["host"], r["df_free_gb_before"], r["df_free_gb_after"], r["df_free_gb_after"] - r["df_free_gb_before"],
                " [dry run]" if dry else "", len(r["deleted"]),
                "; ".join("%s: %d, %.1f GB" % (k, n, g) for k, (n, g) in kinds.items()) or "-",
                r["kept_busy"] or "none", r["remaining_copies"],
                ", ".join("%s %d" % kv for kv in sorted(by_owner.items())) or "-", r.get("caller"),
                r.get("foreign_gone_skipped") or 0))


if __name__ == "__main__":
    main()
