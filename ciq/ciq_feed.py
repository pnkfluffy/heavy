#!/usr/bin/python3
"""ciq_feed: the files that the queue and its readers share with a caller host on the other side of a slow link
(the queue on one host; the watcher and the land tools on a laptop).

The queue reads only local files and never waits for another host. This program, a service of its own
(ciq-feed.service), keeps those files fresh. Each step has a time limit; a step that fails is tried again on the next
round; the readers then act on the age of the data (no fresh free day starts = the provider's day window stays
closed, as before).

    ciq_feed.py run [--once] [--config FILE] [--status FILE]
    ciq_feed.py status [--status FILE]
A second instance with its own --config and --status keeps the watcher's mirror (units/watcher-feed.service): its
slow first copies and its many rows never delay the 30 s rows of the queue's own feed.
    ciq_feed.py config-merge FILE [FILE ...]   merge the keys of JSON files into feed.json (the old file is kept)

Steps (config keys, all optional; defaults for the laptop):
- pull_tail: the newest bytes of a log on the other host -> a local file. Default: the router watcher's log, which
  the overflow provider's plugin reads for the free day starts and the funding samples (its availability(), named
  by the plugin config) and heavy reads for the provider supply. Each `every_s` (30 s).
- pull_append: a log that only grows -> a local copy, new bytes only (rsync --append). Default: the other host's
  jobs-timing.log (run times of the jobs that its callers started; ciq TIMING takes several files). Each 600 s.
- push: local files -> the other host, written beside the target and renamed. Default: the queue's status.json to
  the folder where the readers on that host look (the watcher reads status.json there). Each 30 s; a file that did
  not change since the last good push is sent again only each `push_refresh_s` (300 s).
- pull_files: named files under one folder of the other host -> the same relative paths under a local folder
  (a mirror). `append`: the files only grow (rsync --append-verify: new bytes; a file that was rewritten is sent
  whole). For the watcher on the queue host: the land ledgers of the projects, the local agent's config.
- pull_recent: the files with given names that changed in the last `minutes` under one folder, with their folders
  and folder times (the first round takes `first_minutes`). For the watcher: the batch folders of the land tool.
- push_tail: the newest bytes of a local log -> a file on the other host. For heavy on the laptop when the watcher
  (and its log) is on linux1.
- pull_refs: files that the rows of a mirrored JSONL file name (the base timing of a landing gate).
A row may carry "tag": the status file repeats it with the row's period, so a reader can judge only its own inputs
(the watcher reads the rows tagged "watcher": host-env.mjs inputFeedAge).

Python 3.10 or later, standard library only. It needs `ssh` and `rsync` and an ssh host alias with a shell on the other host.
"""
import json
import os
import shlex
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from heavy_home import heavy_home
import sampler      # noqa: E402  (own_connection: the ssh options of a connection of this process's own)
REAL_HOME = heavy_home()
BASE = os.environ.get("CIQ_DIR") or os.path.join(REAL_HOME, ".local", "share", "ciq")
FEEDS = os.path.join(BASE, "feeds")
CONFIG = os.path.join(BASE, "feed.json")
STATUS = os.path.join(FEEDS, "feed-status.json")
SSH = os.environ.get("CIQ_FEED_SSH") or "/usr/bin/ssh"
RSYNC = os.environ.get("CIQ_FEED_RSYNC") or "/usr/bin/rsync"
import ciq_site
WATCH_REL = os.path.join(ciq_site.get("paths.watcher_live"), "launchd-watch.log")
LEGACY_CALLER = ciq_site.get("hosts.legacy_caller")

DEFAULT = {
    "host": LEGACY_CALLER,                   # an alias of ~/.ssh/config with a shell on the other host
    # rsync on the other host: over ssh a Mac gives Apple's old rsync; --append-verify needs rsync 3
    "rsync_path": "/opt/homebrew/bin/rsync",
    "every_s": 30,
    "step_timeout_s": 45,
    "pull_tail": [{"remote": WATCH_REL, "local": os.path.join(FEEDS, "launchd-watch.log"), "bytes": 300000}],
    "pull_append": [{"remote": ".local/share/compute-router/jobs-timing.log",
                     "local": os.path.join(FEEDS, LEGACY_CALLER + "-jobs-timing.log"), "every_s": 600, "timeout_s": 300}],
    # not policy.json: the other host keeps the policy file that its own queue had (the way back needs it)
    "push": [{"local": os.path.join(BASE, "status.json"), "remote": ".local/share/ciq/status.json"}],
    "push_refresh_s": 300,
}


def load_config(path=CONFIG):
    config = json.loads(json.dumps(DEFAULT))
    try:
        with open(path) as stream:
            data = json.load(stream)
        if isinstance(data, dict):
            config.update(data)
    except (OSError, ValueError):
        pass
    return config


def ssh_argv(host, remote_command):
    # a connection of its own, never the shared master of the host alias (sampler.py)
    config = os.path.join(REAL_HOME, ".ssh", "config")
    return [SSH, "-F", config] + sampler.own_connection(host, SSH, config) + [
        "-o", "BatchMode=yes", "-o", "ConnectTimeout=15", "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=3",
        "-T", "--", host, remote_command]


def run_on(host, command, timeout, data=None):
    """Run a shell command on the other host (host "" = this host: tests and a host that reads itself)."""
    argv = ssh_argv(host, command) if host else ["/bin/sh", "-c", command]
    if data is None:
        return subprocess.run(argv, stdin=subprocess.DEVNULL, capture_output=True, timeout=timeout)
    return subprocess.run(argv, input=data, capture_output=True, timeout=timeout)


def rsync_list(host, remote_root, local_root, names, timeout, rsync_path=None, append=False):
    """Copy the named paths (relative to remote_root; folders are made, not walked) to the same paths under
    local_root, with their times. -> rsync's exit code and the end of its stderr. 23 and 24 = some names were not
    there (a file that does not exist yet, or one that went away): the others were copied."""
    os.makedirs(local_root, mode=0o700, exist_ok=True)
    argv = [RSYNC, "-dt", "--files-from=-", "--timeout=60"]
    if append:
        argv += ["--append-verify"]
    if host:
        # -s: the remote shell does not split the path (a folder name with a space: "Application Support")
        argv += ["-s", "-e", " ".join(shlex.quote(part) for part in ssh_argv(host, "x")[:-3])]
        if rsync_path:
            argv += ["--rsync-path=" + rsync_path]
        argv += ["%s:%s/" % (host, remote_root)]
    else:
        argv += [remote_root.rstrip("/") + "/"]
    argv += [local_root.rstrip("/") + "/"]
    done = subprocess.run(argv, input=("\n".join(names) + "\n").encode(), capture_output=True, timeout=timeout)
    return done.returncode, done.stderr.decode("utf8", "replace").strip()[-200:]


def pull_files(host, row, timeout, rsync_path=None):
    names = [str(name) for name in row.get("files") or []]
    if not names:
        raise ValueError("pull_files %s: no files" % row.get("name"))
    code, error = rsync_list(host, row["remote_root"], row["local_root"], names, timeout, rsync_path, append=bool(row.get("append")))
    if code not in (0, 23, 24):
        raise OSError("rsync rc %s: %s" % (code, error))
    have = sum(1 for name in names if os.path.exists(os.path.join(row["local_root"], name)))
    if have == 0:
        raise OSError("none of the %d files is in the mirror (rsync rc %s: %s)" % (len(names), code, error))
    return "%d of %d files" % (have, len(names))


def pull_recent(host, row, timeout, rsync_path=None, first=False):
    """The entries of `names` (file names) that changed in the last minutes under remote_root/sub, and their folders."""
    minutes = int(row.get("first_minutes", 20160) if first else row.get("minutes", 180))
    tests = " -o ".join("-name %s" % shlex.quote(str(name)) for name in row["names"])
    find = "cd %s && find %s -mindepth 1 -maxdepth %d \\( -type d -o %s \\) -mmin -%d" % (
        shlex.quote(row["remote_root"]), shlex.quote(row.get("sub", ".")), int(row.get("depth", 2)), tests, minutes)
    listed = run_on(host, find, min(timeout, 120))
    if listed.returncode != 0:
        raise OSError("find rc %s: %s" % (listed.returncode, listed.stderr.decode("utf8", "replace").strip()[-200:]))
    names = sorted(set(line for line in listed.stdout.decode("utf8", "replace").splitlines() if line and ".." not in line.split("/")))
    if not names:
        return "nothing changed in %d min" % minutes
    code, error = rsync_list(host, row["remote_root"], row["local_root"], names, timeout, rsync_path)
    if code not in (0, 23, 24):
        raise OSError("rsync rc %s: %s" % (code, error))
    moved = keep_newest(row, row.get("trash")) if row.get("keep") else 0
    return "%d entries of the last %d min%s" % (len(names), minutes, "; %d old copies to the Trash" % moved if moved else "")


def keep_newest(row, trash=None):
    """`keep`: N. Of the copies in local_root/sub whose names match one of `names`, the newest N stay; older ones go
    to the Trash (the other host prunes its own files; a mirror would grow without end). Never a hard delete."""
    import fnmatch
    folder = os.path.join(row["local_root"], row.get("sub", "."))
    trash = trash or os.path.join(REAL_HOME, ".local", "share", "Trash", "files")
    found = [name for name in os.listdir(folder) if any(fnmatch.fnmatch(name, pattern) for pattern in row["names"])
             and os.path.isfile(os.path.join(folder, name))]
    found.sort(key=lambda name: os.stat(os.path.join(folder, name)).st_mtime)
    old = found[:-int(row["keep"])] if len(found) > int(row["keep"]) else []
    if old:
        os.makedirs(trash, mode=0o700, exist_ok=True)
    for name in old:
        os.replace(os.path.join(folder, name), os.path.join(trash, "%s.feed-mirror-%d" % (name, int(time.time()))))
    return len(old)


def pull_refs(host, row, timeout, rsync_path=None):
    """Files that the rows of a local JSONL file name. `from`: the local file (its tail is read); `field`: the keys
    down to a path in each row; `pattern`: what a path must match in full; `file`: the file name in that folder.
    A file that is in the mirror already is not asked for again (these files do not change)."""
    import re
    pattern = re.compile(row["pattern"])
    size = os.path.getsize(row["from"])
    with open(row["from"], "rb") as stream:
        stream.seek(max(0, size - int(row.get("tail_bytes", 4 * 1048576))))
        lines = stream.read().decode("utf8", "replace").splitlines()
    wanted = []
    for line in lines:
        try:
            value = json.loads(line)
            for key in row["field"]:
                value = value[key]
        except (ValueError, KeyError, TypeError, IndexError):
            continue
        if isinstance(value, str) and pattern.fullmatch(value):
            name = (value.rstrip("/") + "/" + row["file"]).lstrip("/")
            if name not in wanted and not os.path.exists(os.path.join(row["local_root"], name)):
                wanted.append(name)
    if not wanted:
        return "nothing new"
    code, error = rsync_list(host, "/", row["local_root"], wanted, timeout, rsync_path)
    if code not in (0, 23, 24):
        raise OSError("rsync rc %s: %s" % (code, error))
    return "%d files asked" % len(wanted)


def push_tail(host, row, timeout):
    """The newest bytes of a local log, as whole lines -> a file on the other host (written beside it, then renamed)."""
    size = os.path.getsize(row["local"])
    with open(row["local"], "rb") as stream:
        stream.seek(max(0, size - int(row.get("bytes", 300000))))
        data = stream.read()
    if size > len(data) and b"\n" in data:
        data = data[data.index(b"\n") + 1:]
    target = shlex.quote(row["remote"])
    done = run_on(host, "umask 077; mkdir -p %s && cat > %s.feed && mv %s.feed %s" % (
        shlex.quote(os.path.dirname(row["remote"]) or "."), target, target, target), timeout, data)
    if done.returncode != 0:
        raise OSError("ssh rc %s: %s" % (done.returncode, done.stderr.decode("utf8", "replace").strip()[-200:]))
    return "%d bytes" % len(data)


def write_atomic(path, data):
    os.makedirs(os.path.dirname(path), mode=0o700, exist_ok=True)
    tmp = "%s.%d.tmp" % (path, os.getpid())
    with open(tmp, "wb") as stream:
        stream.write(data)
    os.replace(tmp, path)


def pull_tail(host, row, timeout):
    """The newest bytes of a remote log as whole lines -> the local file. -> a short text for the status."""
    remote = "tail -c %d %s" % (int(row.get("bytes", 300000)), shlex.quote(row["remote"]))
    done = subprocess.run(ssh_argv(host, remote), stdin=subprocess.DEVNULL, capture_output=True, timeout=timeout)
    if done.returncode != 0:
        raise OSError("ssh rc %s: %s" % (done.returncode, done.stderr.decode("utf8", "replace").strip()[-200:]))
    data = done.stdout
    if b"\n" in data:
        data = data[data.index(b"\n") + 1:]          # the first line of a tail is a part of a line
    if not data:
        raise OSError("no whole line in the tail of %s" % row["remote"])
    write_atomic(row["local"], data)
    return "%d bytes" % len(data)


def pull_append(host, row, timeout, rsync_path=None):
    """New bytes of a remote log that only grows -> the local copy. A remote file that got shorter (rotated) starts a
    new local copy; the old one is kept as <local>.before-rotation (one generation)."""
    local = row["local"]
    os.makedirs(os.path.dirname(local), mode=0o700, exist_ok=True)
    size = subprocess.run(ssh_argv(host, "wc -c < %s" % shlex.quote(row["remote"])), stdin=subprocess.DEVNULL,
                          capture_output=True, timeout=min(timeout, 45))
    if size.returncode != 0:
        raise OSError("ssh rc %s: %s" % (size.returncode, size.stderr.decode("utf8", "replace").strip()[-200:]))
    remote_bytes = int(size.stdout.split()[0])
    have = os.path.getsize(local) if os.path.exists(local) else 0
    if remote_bytes < have:
        os.replace(local, local + ".before-rotation")
        have = 0
    if remote_bytes == have:
        return "no new bytes (%d)" % have
    argv = [RSYNC, "--append", "--inplace", "--timeout=60", "-s"] + (["--rsync-path=" + rsync_path] if rsync_path else []) + [
        "-e", " ".join(shlex.quote(part) for part in ssh_argv(host, "x")[:-3]), "%s:%s" % (host, row["remote"]), local]
    done = subprocess.run(argv, stdin=subprocess.DEVNULL, capture_output=True, timeout=timeout)
    if done.returncode != 0:
        raise OSError("rsync rc %s: %s" % (done.returncode, done.stderr.decode("utf8", "replace").strip()[-200:]))
    return "%d new bytes" % (os.path.getsize(local) - have)


def push(host, row, timeout):
    """A local file -> the other host: written beside the target, then renamed over it (a reader never sees a part)."""
    with open(row["local"], "rb") as stream:
        data = stream.read()
    target = shlex.quote(row["remote"])
    remote = "umask 077; cat > %s.feed && mv %s.feed %s" % (target, target, target)
    done = subprocess.run(ssh_argv(host, remote), input=data, capture_output=True, timeout=timeout)
    if done.returncode != 0:
        raise OSError("ssh rc %s: %s" % (done.returncode, done.stderr.decode("utf8", "replace").strip()[-200:]))
    return "%d bytes" % len(data)


def one_round(config, state, now=None):
    """Run each step that is due. state: {step key: {ok_at, error, error_at, text, stamp, tried_at}}. Never raises."""
    host = config["host"]
    limit = float(config.get("step_timeout_s", 45))
    steps = []
    for row in config.get("pull_tail") or []:
        steps.append(("pull_tail " + row["remote"], row, pull_tail, float(row.get("every_s", 0)), limit))
    rsync_path = config.get("rsync_path")
    for row in config.get("pull_append") or []:
        steps.append(("pull_append " + row["remote"], row, lambda h, r, t: pull_append(h, r, t, rsync_path), float(row.get("every_s", 600)), float(row.get("timeout_s", 300))))
    for row in config.get("push") or []:
        steps.append(("push " + row["remote"], row, push, 0.0, limit))
    for row in config.get("pull_files") or []:
        steps.append(("pull_files " + row["name"], row, lambda h, r, t: pull_files(h, r, t, rsync_path), float(row.get("every_s", 0)), float(row.get("timeout_s", 120))))
    for row in config.get("pull_recent") or []:
        key = "pull_recent " + row["name"]
        steps.append((key, row, lambda h, r, t, key=key: pull_recent(h, r, t, rsync_path, first=not state.get(key, {}).get("ok_at")),
                      float(row.get("every_s", 0)), float(row.get("timeout_s", 300))))
    for row in config.get("pull_refs") or []:
        steps.append(("pull_refs " + row["name"], row, lambda h, r, t: pull_refs(h, r, t, rsync_path), float(row.get("every_s", 0)), float(row.get("timeout_s", 120))))
    for row in config.get("push_tail") or []:
        steps.append(("push_tail " + row["remote"], row, push_tail, float(row.get("every_s", 0)), limit))
    for key, row, action, every, timeout in steps:
        at = time.time() if now is None else now
        entry = state.setdefault(key, {})
        entry["every_s"] = every or float(config.get("every_s", 30))
        if row.get("tag"):
            entry["tag"] = row["tag"]
        if every and at - float(entry.get("tried_at") or 0) < every:
            continue
        if action is push:
            try:
                stamp = os.stat(row["local"]).st_mtime_ns
            except OSError:
                entry.update(error="no local file %s" % row["local"], error_at=at)
                continue
            fresh = at - float(entry.get("ok_at") or 0) < float(config.get("push_refresh_s", 300))
            if entry.get("stamp") == stamp and fresh and not entry.get("error"):
                continue
        entry["tried_at"] = at
        began = time.time()
        try:
            text = action(host, row, timeout)
            entry.update(ok_at=time.time() if now is None else now, text=text, s=round(time.time() - began, 2), error=None)
            if action is push:
                entry["stamp"] = stamp
        except (OSError, ValueError, subprocess.TimeoutExpired) as error:
            entry.update(error=str(error)[:300], error_at=time.time() if now is None else now, s=round(time.time() - began, 2))
    return state


def save_status(state, now=None, path=None):
    now = time.time() if now is None else now
    try:
        write_atomic(path or STATUS, json.dumps({"at": now, "pid": os.getpid(), "steps": state}, indent=1).encode())
    except OSError:
        pass


def main(argv):
    command = argv[1] if len(argv) > 1 else "status"
    status_path = argv[argv.index("--status") + 1] if "--status" in argv else STATUS
    if command == "status":
        try:
            with open(status_path) as stream:
                data = json.load(stream)
        except (OSError, ValueError):
            print("no feed status (%s)" % status_path, file=sys.stderr)
            return 1
        now = time.time()
        worst = 0
        for key, entry in sorted(data.get("steps", {}).items()):
            age = None if not entry.get("ok_at") else round(now - entry["ok_at"])
            print("%-70s last ok %s s ago%s" % (key[:70], age, "  ERROR: %s" % entry["error"] if entry.get("error") else ""))
            worst = max(worst, 1 if entry.get("error") else 0)
        return worst
    if command == "config-merge":
        files = argv[2:]
        if not files:
            print("usage: ciq_feed.py config-merge FILE [FILE ...]", file=sys.stderr)
            return 2
        try:
            with open(CONFIG) as stream:
                current = json.load(stream)
        except OSError:
            current = {}
        merged = dict(current)
        for name in files:
            with open(name) as stream:
                data = json.load(stream)
            if not isinstance(data, dict):
                print("%s is not a JSON object" % name, file=sys.stderr)
                return 2
            for key, value in data.items():
                if key.startswith("_"):
                    continue
                # rows of the same step kind add up (by name or path); any other key is replaced
                if isinstance(value, list) and value and isinstance(merged.get(key), list):
                    ident = lambda row: row.get("name") or row.get("remote") or row.get("local")
                    keep = [row for row in merged[key] if ident(row) not in {ident(new) for new in value}]
                    merged[key] = keep + value
                else:
                    merged[key] = value
        load = json.loads(json.dumps(DEFAULT))
        load.update(merged)
        for kind in ("pull_tail", "pull_append", "push", "pull_files", "pull_recent", "pull_refs", "push_tail"):
            if not isinstance(load.get(kind, []), list):
                print("%s must be a list" % kind, file=sys.stderr)
                return 2
        os.makedirs(os.path.dirname(CONFIG), mode=0o700, exist_ok=True)
        if os.path.exists(CONFIG):
            os.replace(CONFIG, "%s.before-%s" % (CONFIG, time.strftime("%Y%m%d-%H%M%S")))
        write_atomic(CONFIG, (json.dumps(merged, indent=1) + "\n").encode())
        print(json.dumps({kind: [row.get("name") or row.get("remote") for row in load.get(kind) or []] for kind in
                          ("pull_tail", "pull_append", "push", "pull_files", "pull_recent", "pull_refs", "push_tail")}, indent=1))
        return 0
    if command == "run":
        config_path = argv[argv.index("--config") + 1] if "--config" in argv else CONFIG
        state = {}
        while True:
            config = load_config(config_path)
            one_round(config, state)
            save_status(state, path=status_path)
            if "--once" in argv:
                return 1 if any(entry.get("error") for entry in state.values()) else 0
            time.sleep(max(5.0, float(config.get("every_s", 30))))
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
