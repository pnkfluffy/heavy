"""Live gate logs: the PR gate's check logs, listed and streamed to the browser as they are written.

The PR gate (gh-tools/pr_gate.py) writes each check's output line by line to
<state>/logs/<stamp>-<check>-<trees>-a<attempt>.log, and for another enrolled repository to
<state>/repos/<owner>/<repo>/logs/. The state folder is the gate's: server.py passes factory_config.GATE_ROOT as `root`
(PR_GATE_STATE_DIR, else .local/share/cr-pr-gate in the Heavy home). Without a `root`, state_dir() answers.

- listing(): the newest logs, each with its repository, check, attempt, size, and whether it is live (written to in
  the last LIVE_S seconds: the gate keeps no other mark of a running check that this page may read).
- ended(): the exit code heavy wrote as a check's last line, for a check that ended while its gate still runs others:
  the gate posts one verdict for all its checks, so until then the list had nothing to say about a finished one.
- stream(): a Server-Sent Events answer for one log: its last TAIL_BYTES first, then each new chunk as it is written,
  a comment line every HEARTBEAT_S seconds, and an `end` event once the file has been quiet for IDLE_END_S.

A log is named only by its file name, checked against NAME, and found under the state folder alone.
"""
import json
import os
import re
import time
from pathlib import Path

NAME = re.compile(r'^[0-9]{8}T[0-9]{6}-[A-Za-z0-9_.+-]{1,200}-a[0-9]{1,3}\.log$')
LIVE_S = 15
LIST_LIMIT = 200
TAIL_BYTES = 64 * 1024
POLL_S = 0.5
HEARTBEAT_S = 15
IDLE_END_S = 600
END_BYTES = 600
END = re.compile(rb'(?:\A|\n)\[heavy\] \S+ exit (-?[0-9]+) in [^\n]*\n?\Z')   # the last line: "[heavy] local exit 0 in 11.4s (job ...)"
_ENDS = {}


def state_dir():
    return Path(os.environ.get('PR_GATE_STATE_DIR') or Path.home() / '.local/share/cr-pr-gate')


def log_folders(root=None):
    """(repository label, folder) for each gate log folder: the default repository's, then each other one's."""
    root = Path(root) if root is not None else state_dir()
    out = [('', root / 'logs')]
    repos = root / 'repos'
    if repos.is_dir():
        for owner in sorted(p for p in repos.iterdir() if p.is_dir() and not p.is_symlink()):
            for repo in sorted(p for p in owner.iterdir() if p.is_dir() and not p.is_symlink()):
                out.append((f'{owner.name}/{repo.name}', repo / 'logs'))
    return out


def history_stamp(root=None):
    """(path, mtime_ns, size) of each repository's history.jsonl: it changes when the gate adds a verdict."""
    out = []
    for _, logs in log_folders(root):
        try:
            stat = (logs.parent / 'history.jsonl').stat()
        except OSError:
            continue
        out.append((str(logs.parent), stat.st_mtime_ns, stat.st_size))
    return tuple(out)


def parse(name):
    """The check id and attempt of a log name: <stamp>-<check>-<trees>-a<attempt>.log."""
    stem = name[:-len('.log')]
    stamp, _, rest = stem.partition('-')
    body, _, attempt = rest.rpartition('-a')
    check = body.rsplit('-', 1)[0] if '-' in body else body
    try:
        started = time.mktime(time.strptime(stamp, '%Y%m%dT%H%M%S'))     # the gate names logs on its own clock
    except ValueError:
        started = None
    return {'stamp': stamp, 'check': check, 'attempt': int(attempt) if attempt.isdigit() else None, 'started': started}


def listing(root=None, now=None, limit=LIST_LIMIT):
    now = time.time() if now is None else now
    rows = []
    for repo, folder in log_folders(root):
        try:
            entries = list(os.scandir(folder))
        except OSError:
            continue
        for entry in entries:
            if not NAME.match(entry.name) or not entry.is_file(follow_symlinks=False):
                continue
            stat = entry.stat(follow_symlinks=False)
            rows.append(dict(parse(entry.name), name=entry.name, repo=repo, bytes=stat.st_size,
                             modified=round(stat.st_mtime, 1), live=now - stat.st_mtime <= LIVE_S))
    rows.sort(key=lambda row: (row['live'], row['modified']), reverse=True)
    return rows[:limit]


def find(name, root=None):
    """The path of the log named `name`, or None: a valid name, a regular file in one of the gate's log folders."""
    if not isinstance(name, str) or not NAME.match(name):
        return None
    for _, folder in log_folders(root):
        path = folder / name
        if path.is_file() and not path.is_symlink():
            return path
    return None


def ended(name, size, root=None):
    """The exit code on the last line of the log `name`, or None: the log does not end with one (a first try's exit
    is followed by the next try's output), or there is no such log. Read once per size of the log, since the list is
    built again every second while a page is open."""
    if _ENDS.get(name, (None,))[0] == size:
        return _ENDS[name][1]
    path, code = find(name, root), None
    if path is not None:
        try:
            with open(path, 'rb') as f:
                f.seek(max(0, size - END_BYTES))
                found = END.search(f.read(END_BYTES))
            code = int(found.group(1)) if found else None
        except (OSError, ValueError):
            code = None
    if len(_ENDS) > 4 * LIST_LIMIT:
        _ENDS.clear()
    _ENDS[name] = (size, code)
    return code


def event(kind, data):
    return f'event: {kind}\ndata: {json.dumps(data)}\n\n'.encode()


def stream(path, write, *, poll_s=POLL_S, heartbeat_s=HEARTBEAT_S, idle_end_s=IDLE_END_S, clock=time.monotonic,
           sleep=time.sleep):
    """Write the log at `path` to `write` as Server-Sent Events until it is quiet for idle_end_s. `write` raising
    OSError (the browser left) ends it."""
    try:
        with open(path, 'rb') as log:
            size = os.fstat(log.fileno()).st_size
            start = max(0, size - TAIL_BYTES)
            log.seek(start)
            first = log.read()
            if start:
                first = first.split(b'\n', 1)[-1]       # begin at a whole line
            write(event('start', {'name': path.name, 'cut': start > 0}))
            if first:
                write(event('chunk', first.decode(errors='replace')))
            quiet_since = beat = clock()
            pending = b''
            while True:
                more = log.read()
                if more:
                    pending += more
                    whole, _, pending = pending.rpartition(b'\n')
                    if whole:
                        write(event('chunk', (whole + b'\n').decode(errors='replace')))
                    quiet_since = beat = clock()
                    continue
                if clock() - quiet_since >= idle_end_s:
                    if pending:
                        write(event('chunk', pending.decode(errors='replace')))
                    write(event('end', {'quiet_s': idle_end_s}))
                    return
                if clock() - beat >= heartbeat_s:
                    write(b': still here\n\n')
                    beat = clock()
                sleep(poll_s)
    except (OSError, ValueError):
        return
