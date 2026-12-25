"""One line per gate verdict, for the dashboard's Gate page: when, which PR, how long, and each check's result.

The commit status and results.json keep only the newest verdict of a commit. This file keeps them all, so the page
can show trends: verdicts per day, the pass rate, how long a gate takes, which check fails or retries most. pr_gate.py
appends a line when a gate ends in a verdict (not while it is pending). It lives beside results.json in the gate's
state folder, as history.jsonl, and keeps at most MAX_BYTES: past that, the older half goes.

A line, as JSON:
  {"at": 1765400000.0, "pr": 86, "label": "PR 86", "sha": "921fed3037c4", "state": "success", "code": null,
   "title": null, "wait_s": 6.2, "wall_s": 182.4, "checks": {"lint": {"verdict": "pass", "seconds": 41.2,
   "run_s": 33.0, "code": null, "log": "<log file name>", "host": "mini1", "os": "darwin", "cpus": 10,
   "attempts": 1}, ...}}
`code` is gate_report's outcome code for the verdict and `title` its meaning; a check's `code` is its own. `host` is
the machine that ran the check, and `os` and `cpus` come from that host in the fleet's system.json (None when the file
does not say). The page prices the minutes with them: what the same runs would cost on hosted runners of that size.

`wall_s` is from the gate's start to the verdict. `wait_s` is the time before that, from the push of the head (or
the opening of its PR, or the rerun asked for it) to the gate's start: with it, the page shows what the author
waited. A verdict that the gate cannot date that way (the base moved under an old head) has none. A check's
`seconds` is the whole check as the gate saw it, with the copy to the host and back, and `run_s` its run on the host.
A check with "reused": true did not run for this verdict: the gate had its result for the same files already, and
the line repeats it, log and all.
"""
import json
import os
import threading
import time
from pathlib import Path

import gate_report

NAME = 'history.jsonl'
MAX_BYTES = 2 * 1024 * 1024
MAX_WAIT_S = 7 * 86400      # a longer wait is not a wait for the gate: the head was gated again for another reason
_LOCK = threading.Lock()


def is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def entry(target_label, number, sha, state, results, started, ended=None, hosts=None, asked=None):
    """hosts: {name: {"cores": int or None, "os": "darwin" or "linux"}} from system.json (pr_gate.host_sizes).
    asked: when the verdict was asked for (epoch seconds): the push, the PR's opening or the rerun request."""
    ended = time.time() if ended is None else ended
    hosts = hosts or {}
    code = gate_report.outcome(results)
    checks = {}
    for suite, row in results.items():
        seconds = row.get('seconds')
        checks[suite] = {'verdict': row.get('verdict'),
                         'seconds': round(float(seconds), 1) if is_number(seconds) else None,
                         'code': gate_report.code_of(row),
                         'log': Path(row['log']).name if row.get('log') else None}
        if is_number(row.get('run_s')):
            checks[suite]['run_s'] = round(float(row['run_s']), 1)
        if is_number(row.get('epoch')) and row['epoch'] < started:
            checks[suite]['reused'] = True      # stored before this gate began: it ran for an earlier verdict
        host = row.get('host')
        if host:
            size = hosts.get(host) or {}
            cores = size.get('cores')
            checks[suite].update(host=host, os=size.get('os') or row.get('host_class'),
                                 cpus=cores if isinstance(cores, int) and not isinstance(cores, bool) else None,
                                 attempts=row.get('attempts') if isinstance(row.get('attempts'), int) else 1)
    out = {'at': round(ended, 1), 'pr': number, 'label': target_label, 'sha': (sha or '')[:12], 'state': state,
           'code': code, 'title': gate_report.CODES[code][0] if code else None,
           'wall_s': round(max(0.0, ended - started), 1), 'checks': checks}
    if is_number(asked) and 0 <= started - asked <= MAX_WAIT_S:
        out['wait_s'] = round(started - asked, 1)
    return out


def append(state_dir, row, max_bytes=MAX_BYTES):
    """Add one line to <state_dir>/history.jsonl; past max_bytes, keep the newer half of the lines first."""
    path = Path(state_dir) / NAME
    line = (json.dumps(row, separators=(',', ':')) + '\n').encode()
    with _LOCK:
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            size = path.stat().st_size
        except FileNotFoundError:
            size = 0
        if size + len(line) > max_bytes:
            lines = path.read_bytes().splitlines(keepends=True)
            kept = b''.join(lines[len(lines) // 2:])
            tmp = path.with_suffix('.tmp')
            tmp.write_bytes(kept)
            os.replace(tmp, path)
        fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
        try:
            os.write(fd, line)
        finally:
            os.close(fd)
