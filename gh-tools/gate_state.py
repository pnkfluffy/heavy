"""Persistent gate verdicts and the identity of a PR gate target."""
import fcntl
import json
import os
import re
import tempfile
import threading
from pathlib import Path
from typing import NamedTuple, Optional


STATUS_LIMIT = 140
MAX_ATTEMPTS = 3
FAIL_RETRIES = 1
VERDICTS = ('fail', 'timeout', 'error', 'no_host', 'pass')      # suite verdicts, the worst first
SHOWN = ('failure', 'error', 'pending', 'success')     # commit states, the worst first


def worst_verdict(rows):
    """The worst suite verdict; a verdict the gate does not know (a stopped run) or no verdict at all is an error."""
    verdicts = [row.get('verdict') for row in rows]
    if not verdicts or any(verdict not in VERDICTS for verdict in verdicts):
        return 'error'
    return min(verdicts, key=VERDICTS.index)


def attempts(attempt, note):
    """The runs of one suite, as the PR gate makes them: attempt(n) runs attempt n and returns its result row; a
    first failure and a first timeout run once more (up to MAX_ATTEMPTS), and so do no_host and error. note(n, row)
    hears each attempt that is followed by another. The last row gets `attempts`, and `failed_first` after a
    failure; a `stopped` row returns at once."""
    count, result, failed, timeouts = 0, None, [], 0
    while count < MAX_ATTEMPTS:
        count += 1
        result = attempt(count)
        if result['verdict'] == 'stopped':
            return result
        result['attempts'] = count
        if result['verdict'] == 'timeout':
            timeouts += 1
            if timeouts > 1:
                break
        elif result['verdict'] == 'fail' and len(failed) < FAIL_RETRIES:
            failed.append(result['log'])
        elif result['verdict'] not in ('no_host', 'error'):
            break
        note(count, result)
    if failed:
        result['failed_first'] = failed
    return result


def commit_state(worst):
    """The ci-cd/gate state of the worst suite verdict."""
    return {'pass': 'success', 'fail': 'failure', 'no_host': 'pending'}.get(worst, 'error')


def status_detail(label, results, every):
    """The ci-cd/gate description of {suite: result row}: the first of the full, the brief and the deadline form
    that fits the status limit. Suites of `every` with no result are named as skipped for this diff."""
    parts, brief_parts, deadline_parts = [], [], []
    for suite, row in results.items():
        part = f'{suite} {row["verdict"]}'
        if row['verdict'] in ('timeout', 'no_host'):
            part = f'{suite} {row["reason"]}'
            deadline_parts.append(part)
        brief_parts.append(part)
        if row.get('verdict') == 'pass' and row.get('failed_first'):
            part += ' on retry'
        if row.get('verdict') != 'pass':
            part += f' (log {Path(row.get("log") or "?").name})'
        parts.append(part)
    skipped = ''
    if names := ', '.join(sorted(every - results.keys())):
        skipped = f'. Skipped {names} (not run for this diff)'
    for report in (parts, brief_parts, deadline_parts or [f'{suite} {row["verdict"]}' for suite, row in results.items()]):
        detail = f'{label}: ' + ', '.join(report) + skipped
        if len(detail) <= STATUS_LIMIT:
            break
    return detail


def github_state(row):
    """A head that is `rechecking` on a new base keeps showing its success."""
    return 'success' if row['state'] == 'rechecking' else row['state']


def shown_row(rows):
    """The row that GitHub shows for a commit: the worst state over its roles."""
    return min(rows, key=lambda row: SHOWN.index(github_state(row)) if github_state(row) in SHOWN else 0)


class PRBase(NamedTuple):
    number: int
    ref: str
    sha: Optional[str]
    generation: int


def recheck_side(detail):
    # Compact legacy summaries lost the distinction between the tested side and its companions.
    if len(detail) >= STATUS_LIMIT:
        return None
    result = re.fullmatch(r'PR \d+(?: \([^)]*\))*: ([^ ,]+) pass( on retry)?(, .*|\. Skipped .*|)', detail)
    if result is None:
        return None
    side, retry, rest = result.groups()
    if rest.startswith(',') and not (retry or any(marker in rest for marker in
                                      (' at its head ', ' (not blocking)', ' on retry'))):
        return None
    return side


def legacy_base_ref(row, branches):
    if len(branches) == 1:
        return next(iter(branches))
    detail = row.get('detail') or row.get('description') or ''
    for branch in branches:
        if detail == f'merge conflict with {branch}; update the PR':
            return branch
    if row.get('state') == 'rechecking':
        # The key describes the unfinished run. The description still carries the last green result.
        side = recheck_side(detail)
    else:
        side = (row.get('key') or '').split(':', 1)[0]
    matches = [branch for branch, name in branches.items() if name == side]
    return matches[0] if len(matches) == 1 else None


class Busy(RuntimeError):
    """Another process owns the state folder."""


def load(path):
    try:
        data = json.loads(Path(path).read_text())
    except (OSError, ValueError):
        data = {}
    if not isinstance(data, dict):
        data = {}
    for table in ('suites', 'posted', 'roles', 'pusher_pending'):
        data.setdefault(table, {})
    return data


class View:
    """results.json as last saved, for a reader beside the service (pr_gate.py status and rerun)."""

    def __init__(self, path):
        self.path = Path(path)
        self.data = load(self.path)

    def posted(self, sha):
        return self.data['posted'].get(sha)


class Store(View):
    """results.json: suite verdicts per tree, the status of each role of a commit and the one GitHub shows (the
    worst), and the seconds of each test file. One writer: the process that holds results.lock beside it, from
    before it reads the file until it exits, so a second `pr_gate.py tick` or service cannot interleave its posts
    and saves with this one (Busy)."""

    def __init__(self, path):
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.owner = open(path.with_suffix('.lock'), 'a')
        try:
            fcntl.flock(self.owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.owner.close()
            raise Busy(f'another pr_gate.py process owns {path.parent} (it holds {path.with_suffix(".lock")})') from None
        super().__init__(path)
        self.lock = threading.Lock()
        self.pusher_pending = self.data['pusher_pending']

    def close(self):
        self.owner.close()

    def save(self):
        with self.lock:
            fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix='.results-', suffix='.tmp')
            try:
                with os.fdopen(fd, 'w') as out:
                    json.dump(self.data, out, indent=1, sort_keys=True)
                    out.flush()
                    os.fsync(out.fileno())
                os.replace(tmp, self.path)
            except BaseException:
                Path(tmp).unlink(missing_ok=True)
                raise

    def suite(self, key):
        with self.lock:
            return self.data['suites'].get(key)

    def set_suite(self, key, value):
        with self.lock:
            self.data['suites'][key] = value
        self.save()

    def posted(self, sha):
        with self.lock:
            return self.data['posted'].get(sha)

    def roles(self, sha):
        """{role: row} of a commit; a row from before roles is the row of whichever role it names."""
        with self.lock:
            rows = self.data['roles'].get(sha)
            return dict(rows) if rows is not None else None

    def test_seconds(self):
        """{test file: seconds of its last run in a job of the tests step}; the gate balances the jobs with it."""
        with self.lock:
            return dict(self.data.get('test_seconds', {}))

    def add_test_seconds(self, seen):
        """Kept in memory; the set_suite of the job that measured them writes the file."""
        with self.lock:
            self.data.setdefault('test_seconds', {}).update(seen)

    def set_shown(self, sha, shown):
        with self.lock:
            self.data['posted'][sha] = shown
        self.save()

    def set_role(self, sha, role, row, shown, *, pusher_skip=False):
        """The row of one role of sha, and `shown`: the row that GitHub shows for sha."""
        with self.lock:
            self.data['roles'].setdefault(sha, {})[role] = row
            self.data['posted'][sha] = shown
            if pusher_skip:
                self.pusher_pending[sha] = True
        self.save()


def trees_of(key):
    return (key or '').partition(' ')[0].partition(':')[2]


def suite_trees(key):
    """The trees of a suite result key, without the command digest of a job of the tests step."""
    return key.partition(':')[2].partition('#')[0]


def forget(store, sha):
    """Forget the status of sha and the failed or errored suite results of the trees of each of its roles; passes
    stay."""
    rows = [store.posted(sha) or {}, *(store.roles(sha) or {}).values()]
    trees = {trees_of(row.get('key')) for row in rows} - {''}
    with store.lock:
        store.data['suites'] = {key: result for key, result in store.data['suites'].items()
                                if result.get('verdict') not in ('fail', 'error', 'timeout', 'no_host')
                                or suite_trees(key) not in trees}
        store.data['posted'].pop(sha, None)
        store.data['roles'].pop(sha, None)
    store.save()
