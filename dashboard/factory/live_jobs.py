"""The jobs Heavy runs now, read from Heavy's own files when no ciq queue answers.

A fleet without ciq (local_fallback, the default) has no queue to ask, so the Factory used to show no running job
and the Time river only the runs it read at start. Every heavy client keeps two small files while it runs, in
~/.local/share/compute-router:

- queue-state/<pid>.json: {"pid", "queued_at", "state": "queued" or "running", "started_at", "host", and once
  admitted "job", "project", "repo", "task", "pr", "caller_job"}
- running/<job id>.json while the command runs on a host: {"pid", "job", "cmd", "class", "task", "lane", "host",
  "cpus", "state": "running"}

status() turns those of live processes into the answer ciq would give: {"at", "running", "waiting", "hosts",
"source": "local"}, so the rest of the dashboard reads them the same way. A file of a process that ended is left
alone: heavy removes its own, and a crashed one is only skipped.

changed() is a cheap check of both folders, so the server can rebuild the page as soon as a job starts or ends
instead of on its next timer.
"""
import json
import os
import time
from pathlib import Path


def pid_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True        # another user's live process
    except OSError:
        return False
    return True


def _records(folder):
    out = []
    try:
        names = os.listdir(folder)
    except OSError:
        return out
    for name in names:
        if not name.endswith('.json'):
            continue
        try:
            record = json.loads((Path(folder) / name).read_text())
        except (OSError, ValueError):
            continue       # written by rename, so a partial file is a race lost: the next read sees it
        if isinstance(record, dict) and isinstance(record.get('pid'), int) and record['pid'] > 0:
            out.append(record)
    return out


def _text(value):
    return value if isinstance(value, str) and value else None


def _number(value):
    return value if type(value) in (int, float) and value == value and abs(value) != float('inf') else None


def status(data_dir, now=None, alive=pid_alive):
    """ciq's status answer, built from queue-state/ and running/ in data_dir."""
    now = time.time() if now is None else now
    data_dir = Path(data_dir)
    queued = {r['pid']: r for r in _records(data_dir / 'queue-state')}
    runs = {r['pid']: r for r in _records(data_dir / 'running')}
    running, waiting = [], []
    for pid in sorted(set(queued) | set(runs)):
        if not alive(pid):
            continue
        record, run = queued.get(pid, {}), runs.get(pid, {})
        lane = run.get('lane')
        row = {'pid': pid,
               'job': _text(run.get('job')) or _text(record.get('job')) or 'local-%d' % pid,
               'task': _text(run.get('task')) or _text(record.get('task')),
               'project': _text(record.get('project')), 'repo': _text(record.get('repo')),
               'cmd': _text(run.get('cmd')), 'class': _text(run.get('class')),
               'host': _text(run.get('host')) or _text(record.get('host')),
               'lane': 'gate' if lane is True else _text(lane)}
        if record.get('pr') is not None and isinstance(record.get('pr'), (int, str)):
            row['pr'] = record['pr']
        if _text(record.get('caller_job')):
            row['caller_job'] = record['caller_job']
        queued_at = _number(record.get('queued_at'))
        started_at = _number(record.get('started_at'))
        if run or record.get('state') == 'running':
            row['ran'] = max(0.0, now - (started_at or queued_at or now))
            if queued_at is not None and started_at is not None:
                row['waited'] = max(0.0, started_at - queued_at)
            if _number(run.get('cpus')):
                row['cpu'] = float(run['cpus'])
            running.append(row)
        else:
            row['waited'] = max(0.0, now - (queued_at or now))
            waiting.append(row)
    return {'at': now, 'running': running, 'waiting': waiting, 'hosts': {}, 'source': 'local'}


def changed(data_dir, last=None):
    """(changed, stamp): whether either folder's listing or a file in it changed since the stamp `last`."""
    stamp = []
    for name in ('queue-state', 'running'):
        folder = Path(data_dir) / name
        try:
            with os.scandir(folder) as entries:
                stamp.extend((name, entry.name, entry.stat().st_mtime_ns) for entry in entries
                             if entry.name.endswith('.json'))
        except OSError:
            continue
    stamp = tuple(sorted(stamp))
    return stamp != last, stamp
