"""ciq_move: carry the queue's state from one host to another.

    ciq.py export --out FILE [--live]
    ciq.py import FILE [--dry-run] [--policy-merge FILE] [--rehearsal] [--max-age S]
    ciq.py move-check FILE [--wait S]

What a move carries, and why no job is lost:
- Running jobs (not on a provider's lease) and the room counters: STATE
  (state.json). The service saves it at its stop (Server.stop), so the export of a stopped queue is exact. The new
  queue loads the running jobs as restored jobs (Queue.state_load): they count on their hosts and leave when the
  sample of the host no longer lists them (Queue.restored_check). Their clients hold a connection to the old queue
  and say nothing more; they do not need to.
- Waiting jobs are not in the file. Each waiting client holds its own facts: it finds its connection closed, connects
  again on its next pass (ciq_client: at once) and says hello with its first queue time, so it keeps its place in the
  order. The export lists the waiting job ids only for the check after the move (move-check).
- closed.json (hosts closed for new starts), policy.json, capabilities.json: copied. `--policy-merge` changes the keys
  that depend on the host (`minis`, `sampler_limits`).
- The history files (ciq.jsonl, ciq.jsonl.1, ciq.jsonl.<ns>.gz, deploys.log) are large and no decision reads them. The export lists
  their sizes and hashes; copy them beside the export file (rsync) and the import puts them in BASE/history/<host>/.

Rules of this module:
- export refuses a queue that still runs, unless --live (a rehearsal; the file says final = false).
- import refuses when anything listens on the socket of this host, refuses a file that is not final (unless
  --rehearsal with a CIQ_DIR that is not the live one), and refuses a final file older than --max-age (900 s).
- import never deletes: a file that it replaces goes to BASE/replaced-<time>/ (a new folder for each import).
- import and the service never write the same folder: both hold BASE/lock (base_lock) while they run.
- the digest covers the state, the policy, closed, capabilities, `final` and `at`: a rehearsal or a stale export
  cannot be edited into a final, fresh one. An import loads the state into a trial queue before it writes anything.
- import trusts no name in the file: a history name must match the allowlist and the host must be a plain name
  (no `/`, no `..`); each path is resolved and must stay in its folder. The digest does not cover these names
  (exports made before this check must still import), so they are checked one by one.

Python 3.9, standard library only.
"""
import fcntl
import hashlib
import json
import os
import re
import shutil
import socket
import sys
import tempfile
import time

import ciq_rules
import ciq_site

SCHEMA = "ciq-move/2"           # /1 kept `final` and `at` outside the digest
STATE_FILES = ("state.json", "closed.json", "policy.json", "capabilities.json")
HISTORY_FILES = ("ciq.jsonl", "ciq.jsonl.1", "deploys.log")
HISTORY_ARCHIVE = re.compile(r"ciq\.jsonl\.[0-9]{19}\.gz")


def _ciq():
    import ciq
    return ciq


def read_json(path, default=None):
    try:
        with open(path) as stream:
            return json.load(stream)
    except (OSError, ValueError):
        return default


def write_json(path, data, mode=0o600, indent=None):
    tmp = "%s.%d.tmp" % (path, os.getpid())
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    with os.fdopen(fd, "w") as stream:
        json.dump(data, stream, indent=indent, separators=None if indent else (",", ":"))
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(tmp, path)


def sha256_of(path):
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


HOST_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")


def inside(folder, name):
    """The path of `name` in `folder`, or None when the name could leave the folder (a `/`, `..`, an absolute name,
    or a link that resolves outside)."""
    if not isinstance(name, str) or not name or name in (".", "..") or "/" in name or "\\" in name or "\0" in name:
        return None
    path = os.path.join(folder, name)
    real_folder = os.path.realpath(folder)
    if os.path.commonpath([real_folder, os.path.realpath(path)]) != real_folder:
        return None
    return path


def history_name(name):
    return isinstance(name, str) and (name in HISTORY_FILES or HISTORY_ARCHIVE.fullmatch(name) is not None)


def name_refusal(data):
    """-> the reason why a name in the export is not safe, or None. The names choose paths at import."""
    host = data.get("host")
    if host is not None and not (isinstance(host, str) and HOST_NAME.match(host)):
        return "the host name in the file is not a plain name: %r" % (host,)
    for row in data.get("history") or []:
        name = row.get("name") if isinstance(row, dict) else row
        if not isinstance(row, dict) or not history_name(name):
            return "a history name in the file is outside the allowlist: %r" % (name,)
    return None


def digest_of(data):
    """The hash of the parts of an export that a decision reads (the proof that an import wrote what was exported)."""
    core = {key: data.get(key) for key in ("state", "closed", "policy", "capabilities", "final", "at")}
    return hashlib.sha256(json.dumps(core, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def base_lock(base):
    """-> a file descriptor that holds an exclusive lock on BASE/lock, or None when another process holds it (a queue
    that serves the folder, or an import into it). The lock ends when the descriptor is closed or the process ends."""
    os.makedirs(base, mode=0o700, exist_ok=True)
    fd = os.open(os.path.join(base, "lock"), os.O_WRONLY | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        return None
    return fd


def state_refusal(data, now):
    """-> why the state of the export would not load as it was saved, or None. The state and the policy go into a trial
    queue (Queue.state_load) that must keep every row and answer status."""
    ciq = _ciq()
    skipped = []
    with tempfile.TemporaryDirectory(prefix="ciq-import-") as folder:
        for name in ("state.json", "policy.json"):
            write_json(os.path.join(folder, name), data[name.split(".")[0]])
        try:
            trial = ciq.Queue(ciq.load_policy(os.path.join(folder, "policy.json")), skipped.append)
            trial.state_load(os.path.join(folder, "state.json"), now)
            trial.expire(now)
            json.dumps(trial.status(now), allow_nan=False)
        except Exception as error:          # any failure here would be the new queue's failure
            return "the state in the file does not load: %s" % repr(error)[:200]
    bad = [(row.get("id"), row.get("bad")) for row in skipped if row.get("ev") == "restore_skipped"]
    return "running rows in the file cannot be restored: %s" % bad if bad else None


def build_export(base, sock, now=None, live=False):
    """-> (data, None) or (None, the reason of the refusal)."""
    ciq = _ciq()
    now = time.time() if now is None else now
    holder = ciq.socket_holder(sock, timeout=10.0)
    if holder and not live:
        return None, "%s is held by %s: stop the queue first (its stop saves the exact state), or use --live for a rehearsal" % (sock, holder)
    state = read_json(os.path.join(base, "state.json"))
    if not isinstance(state, dict):
        return None, "no readable state.json in %s" % base
    policy = read_json(os.path.join(base, "policy.json"), {})
    closed = read_json(os.path.join(base, "closed.json"), {})
    status = read_json(os.path.join(base, "status.json"), {}) or {}
    history = []
    for name in sorted(os.listdir(base)):
        path = inside(base, name) if history_name(name) else None
        if path and os.path.isfile(path):
            history.append({"name": name, "bytes": os.path.getsize(path), "sha256": None if live else sha256_of(path)})
    data = {
        "schema": SCHEMA, "at": now, "final": not holder, "host": socket.gethostname().split(".")[0], "base": base,
        "commit": ciq.COMMIT, "state_at": state.get("at"), "state": state,
        "closed": {h: r for h, r in (closed or {}).items() if isinstance(r, dict)},
        "policy": policy if isinstance(policy, dict) else {}, "capabilities": read_json(os.path.join(base, "capabilities.json"), {}),
        # for move-check only: who waited and who ran when the old queue wrote its last status
        "status_at": status.get("at"),
        "waiting": [{"job": r.get("job"), "lane": r.get("lane"), "waited": r.get("waited"), "pid": r.get("pid")}
                    for r in status.get("waiting") or [] if isinstance(r, dict)],
        "running": [{"job": r.get("job"), "host": r.get("host"), "lane": r.get("lane")}
                    for r in status.get("running") or [] if isinstance(r, dict)],
        "history": history,
    }
    data["digest"] = digest_of(data)
    return data, None


def summary(data):
    state = data.get("state") or {}
    running = state.get("running") or []
    hosts = {}
    for row in running:
        hosts[row.get("host")] = hosts.get(row.get("host"), 0) + 1
    policy = data.get("policy") or {}
    return {"final": data.get("final"), "from": data.get("host"), "commit": data.get("commit"), "at": data.get("at"),
            "state_age_s": None if not data.get("state_at") else round(float(data["at"]) - float(data["state_at"]), 1),
            "running": len(running), "running_by_host": hosts, "room_minutes": len(state.get("room") or {}),
            "closed": sorted((data.get("closed") or {})),
            "policy": {"mode": policy.get("mode"), "overflow": policy.get("overflow"), "sampler": policy.get("sampler"),
                       "minis": policy.get("minis"), "keys": len(policy)},
            "waiting": len(data.get("waiting") or []), "history": {h["name"]: h["bytes"] for h in data.get("history") or []},
            "digest": data.get("digest")}


def merge(policy, patch):
    """The same merge as ciq.load_policy: a dict key updates the dict, any other value replaces. A key with the
    value null in the patch is removed."""
    out = json.loads(json.dumps(policy))
    for key, value in (patch or {}).items():
        if value is None:
            out.pop(key, None)
        elif isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key].update(value)
        else:
            out[key] = value
    return out


def check_import(data, base, sock, now, rehearsal=False, max_age=900.0, live_base=None):
    """-> the reason of a refusal, or None."""
    ciq = _ciq()
    if not isinstance(data, dict) or data.get("schema") != SCHEMA:
        return "not a %s file (%r): export again with this version" % (SCHEMA, data.get("schema") if isinstance(data, dict) else None)
    if data.get("digest") != digest_of(data):
        return "the file changed after the export (digest)"
    if not isinstance(data.get("state"), dict) or not isinstance(data["state"].get("running"), list):
        return "no state in the file"
    if not isinstance(data.get("policy"), dict) or data["policy"].get("mode") not in ("off", "shadow", "order"):
        return "no policy with a mode in the file"
    unsafe = name_refusal(data) or ciq_rules.check_closed_map(data.get("closed")) or state_refusal(data, now)
    if unsafe:
        return unsafe
    holder = ciq.socket_holder(sock, timeout=10.0)
    if holder:
        return "%s is held by %s: an import under a running queue (or under the forward to one) is refused" % (sock, holder)
    if not data.get("final"):
        if not rehearsal:
            return "the export is not final (made with --live); only --rehearsal takes it"
        if os.path.realpath(base) == os.path.realpath(live_base or base):
            return "--rehearsal needs a CIQ_DIR that is not the live folder"
    else:
        at = ciq.number(data.get("at"))
        age = now - (0.0 if at is None else at)
        if not (age <= max_age):
            return "the export is %d s old (limit %d s): the running jobs in it may have ended; export again or pass --max-age" % (age, max_age)
        if age < -60:
            return "the export is from the future (%d s): check the clocks of the two hosts" % -age
    return None


def do_import(data, base, now, policy_patch=None, history_dir=None, dry=False):
    """Write the files of the export into base, under BASE/lock. -> the report (also written to base/imported.json)."""
    unsafe = name_refusal(data)
    if unsafe:
        raise ValueError(unsafe)
    if dry:
        return import_files(data, base, now, policy_patch, history_dir, dry)
    lock = base_lock(base)
    if lock is None:
        raise ValueError("a queue serves %s (it holds %s/lock), or another import runs: stop it first" % (base, base))
    try:
        return import_files(data, base, now, policy_patch, history_dir, dry)
    finally:
        os.close(lock)


def import_files(data, base, now, policy_patch, history_dir, dry):
    policy = merge(data["policy"], policy_patch)
    bad = ciq_rules.check_closed_map(data.get("closed"))
    if bad:
        raise ValueError(bad)
    closed = {h: r for h, r in (data.get("closed") or {}).items() if ciq_rules.close_until(r) > now}
    files = {"state.json": data["state"], "closed.json": closed, "policy.json": policy}
    if isinstance(data.get("capabilities"), dict) and data["capabilities"]:
        files["capabilities.json"] = data["capabilities"]
    stamp = time.strftime("%Y%m%d-%H%M%S", time.localtime(now))
    replaced_dir, n = os.path.join(base, "replaced-%s" % stamp), 0
    while os.path.lexists(replaced_dir):         # an import again in the same second
        n += 1
        replaced_dir = os.path.join(base, "replaced-%s.%d" % (stamp, n))
    replaced, history = [], []
    for name in STATE_FILES:
        if os.path.exists(os.path.join(base, name)) and (name in files or name == "capabilities.json"):
            replaced.append(name)
    source = history_dir
    if source:
        for row in data.get("history") or []:
            path = inside(source, row["name"])
            if path is None:
                history.append({"name": row["name"], "state": "the name leaves the folder: not taken"})
            elif not os.path.isfile(path):
                history.append({"name": row["name"], "state": "not beside the export"})
            elif row.get("sha256") and sha256_of(path) != row["sha256"]:
                history.append({"name": row["name"], "state": "hash differs from the export: not taken"})
            else:
                history.append({"name": row["name"], "state": "taken", "bytes": os.path.getsize(path)})
    report = {"at": now, "from_host": data.get("host"), "from_commit": data.get("commit"), "export_at": data.get("at"),
              "final": data.get("final"), "digest": data.get("digest"), "base": base, "dry_run": bool(dry),
              "running": sorted(str(r.get("id")) for r in data["state"]["running"] if isinstance(r, dict)),
              "room_minutes": len(data["state"].get("room") or {}), "closed": sorted(closed),
              "policy_changed_keys": sorted(k for k in set(policy) | set(data["policy"]) if policy.get(k) != data["policy"].get(k)),
              "replaced": replaced, "replaced_dir": replaced_dir if replaced else None, "history": history}
    if dry:
        return report
    if replaced:
        os.makedirs(replaced_dir, mode=0o700)
        for name in replaced:
            os.replace(os.path.join(base, name), os.path.join(replaced_dir, name))
    for name, content in files.items():
        write_json(os.path.join(base, name), content, indent=1 if name != "state.json" else None)
    if source:
        os.makedirs(os.path.join(base, "history"), mode=0o700, exist_ok=True)
        target = inside(os.path.join(base, "history"), str(data.get("host") or "old"))
        if target is None:
            raise ValueError("the host name of the export leaves the history folder")
        os.makedirs(target, mode=0o700, exist_ok=True)
        for row in history:
            if row["state"] == "taken":
                dest = inside(target, row["name"])
                if dest is None:
                    raise ValueError("the history name %r leaves the history folder" % row["name"])
                if os.path.exists(dest):
                    dest = "%s.%s" % (dest, stamp)
                shutil.copy2(inside(source, row["name"]), dest)
    write_json(os.path.join(base, "imported.json"), report, indent=1)
    return report


def move_check(data, status, events, now):
    """After the move: compare the export with the new queue. status = the new queue's status; events = rows of its
    ciq.jsonl since the import. -> (ok, report). ok is False when a running job of the export is unknown to the new
    queue with no reason, or the new queue did not load the state."""
    restored_event = next((e for e in events if e.get("ev") == "restored"), None)
    ended = {str(e.get("job")): e for e in events if e.get("ev") == "end"}
    submitted = {str(e.get("job")) for e in events if e.get("ev") == "submit"}
    running_now = {str(r.get("job")): r for r in status.get("running") or []}
    waiting_now = {str(r.get("job")) for r in status.get("waiting") or []}
    policy = data.get("policy") or {}
    sampled = set(policy.get("minis") or ()) if policy.get("sampler") else set()
    sampled_now = set((status.get("samples") or {}))
    rows, missing = [], []
    for row in (data.get("state") or {}).get("running") or []:
        job, host = str(row.get("id")), row.get("host")
        if job in running_now:
            verdict = "running in the new queue (%s)" % ("restored" if job in (status.get("restored") or []) else "its client said hello")
        elif job in ended:
            verdict = "ended after the move (%s)" % (ended[job].get("why") or "client closed")
        elif host not in (sampled_now or sampled):
            verdict = "not carried: %s has no sampler in the new queue (its end could not be seen)" % host
        else:
            verdict = "MISSING"
            missing.append(job)
        rows.append({"job": job, "host": host, "verdict": verdict})
    back, not_back = [], []
    for row in data.get("waiting") or []:
        job = str(row.get("job"))
        (back if job in submitted or job in waiting_now or job in running_now or job in ended else not_back).append(job)
    report = {"at": now, "state_loaded": restored_event is not None,
              "restored_event": restored_event, "running_in_export": len(rows), "running_rows": rows, "missing": missing,
              "waiting_in_export": len(data.get("waiting") or []), "waiting_back": len(back), "waiting_not_back": not_back,
              "note": "a waiting job that is not back is a client that ended while the queue moved, or one that has not "
                      "made its next pass yet (a pass comes every 10 to 13 s plus the reply limit)"}
    return (restored_event is not None and not missing), report


def read_events(path, since):
    rows = []
    for stream in ciq_site.journal_streams(path, since, "rb"):
        for line in stream:
            try:
                row = json.loads(line)
                if isinstance(row, dict) and since <= float(row.get("t") or 0) < float("inf"):
                    rows.append(row)
            except (TypeError, ValueError, OverflowError, RecursionError):
                continue
    return rows


def take(words, flag, default=None):
    if flag in words:
        at = words.index(flag)
        if at + 1 >= len(words):
            raise ValueError("%s needs a value" % flag)
        value = words[at + 1]
        del words[at:at + 2]
        return value
    return default


def flag(words, name):
    if name in words:
        words.remove(name)
        return True
    return False


def main(argv):
    """argv = [export|import|move-check, ...]. Results go to stdout as one JSON object; refusals to stderr, exit 3."""
    ciq = _ciq()
    command, words = argv[0], list(argv[1:])
    now = time.time()
    try:
        if command == "export":
            out, live = take(words, "--out"), flag(words, "--live")
            if not out or words:
                raise ValueError("usage: ciq.py export --out FILE [--live]")
            data, refusal = build_export(ciq.BASE, ciq.SOCK, now, live=live)
            if refusal:
                print("export refused: " + refusal, file=sys.stderr)
                return 3
            write_json(out, data)
            print(json.dumps(dict(summary(data), out=out), indent=1))
            return 0
        if command == "import":
            dry, rehearsal = flag(words, "--dry-run"), flag(words, "--rehearsal")
            patch_file, max_age = take(words, "--policy-merge"), float(take(words, "--max-age", 900))
            history_dir = take(words, "--history-dir")
            if len(words) != 1:
                raise ValueError("usage: ciq.py import FILE [--dry-run] [--policy-merge FILE] [--history-dir DIR] [--rehearsal] [--max-age S]")
            data = read_json(words[0])
            patch = None
            if patch_file:
                patch = read_json(patch_file)
                if not isinstance(patch, dict):
                    raise ValueError("--policy-merge: %s is not a JSON object" % patch_file)
            live_base = os.path.join(ciq.REAL_HOME, ".local", "share", "ciq")
            refusal = check_import(data, ciq.BASE, ciq.SOCK, now, rehearsal=rehearsal, max_age=max_age, live_base=live_base)
            if refusal:
                print("import refused: " + refusal, file=sys.stderr)
                return 3
            report = do_import(data, ciq.BASE, now, policy_patch=patch, history_dir=history_dir, dry=dry)
            print(json.dumps(report, indent=1))
            return 0
        if command == "move-check":
            wait = float(take(words, "--wait", 0))
            if len(words) != 1:
                raise ValueError("usage: ciq.py move-check FILE [--wait S]")
            data = read_json(words[0])
            if not isinstance(data, dict) or data.get("schema") != SCHEMA:
                raise ValueError("not a %s file" % SCHEMA)
            imported = read_json(os.path.join(ciq.BASE, "imported.json"), {}) or {}
            if imported.get("digest") != data.get("digest"):
                print("move-check refused: this folder did not import that export (imported.json)", file=sys.stderr)
                return 3
            deadline = now + wait
            while True:
                try:
                    status = ciq.ask({"op": "status"}, timeout=10.0)
                except (OSError, ValueError) as error:
                    print("move-check refused: the new queue does not answer (%s)" % type(error).__name__, file=sys.stderr)
                    return 3
                ok, report = move_check(data, status, read_events(ciq.LOG, float(imported.get("at") or 0) - 1), time.time())
                if (ok and not report["waiting_not_back"]) or time.time() >= deadline:
                    break
                time.sleep(5)
            print(json.dumps(report, indent=1))
            return 0 if ok else 1
    except ValueError as error:
        print(str(error), file=sys.stderr)
        return 2
    print(__doc__)
    return 2
