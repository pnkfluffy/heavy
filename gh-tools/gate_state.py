"""Persistent gate verdicts and the identity of a PR gate target."""
from __future__ import annotations

import fcntl
import re
import sys
import threading
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Literal, NamedTuple, Optional, TextIO, TypedDict, cast

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'pipeline'))
import merge_core  # noqa: E402


STATUS_LIMIT = merge_core.STATUS_LIMIT
SHOWN = ('failure', 'error', 'pending', 'success')     # commit states, the worst first


_SuiteFields = TypedDict('_SuiteFields', {
    'log': str, 'job': Optional[str], 'at': str,
    'reason': str, 'exit': Optional[int], 'attempts': int, 'failed_first': list[str],
    'host': Optional[str], 'host_class': str, 'run_s': float,
    'epoch': float, 'seconds': int, 'linux_only_skipped': int,
}, total=False)


class SuiteRow(_SuiteFields):
    verdict: str


_StatusFields = TypedDict('_StatusFields', {
    'key': Optional[str], 'base': Optional[str], 'base_ref': str, 'pr_number': int,
    'at': str, 'retry_at': float, 'description': str, 'detail': str,
}, total=False)


class StatusRow(_StatusFields):
    state: merge_core.CommitState | Literal['rechecking']


_StateFields = TypedDict('_StateFields', {'test_seconds': dict[str, float]}, total=False)


class StateData(_StateFields):
    suites: dict[str, SuiteRow]
    posted: dict[str, StatusRow]
    roles: dict[str, dict[str, StatusRow]]
    pusher_pending: dict[str, bool]


def github_state(row: StatusRow) -> merge_core.CommitState:
    """A head that is `rechecking` on a new base keeps showing its success."""
    state = row['state']
    return 'success' if state == 'rechecking' else state


def shown_row(rows: Iterable[StatusRow]) -> StatusRow:
    return min(rows, key=lambda row: SHOWN.index(state) if (state := github_state(row)) in SHOWN else 0)


class PRBase(NamedTuple):
    number: int
    ref: str
    sha: str | None
    generation: int


def recheck_side(detail: str) -> str | None:
    # Compact legacy summaries lost the distinction between the tested side and its companions.
    pattern = r'PR \d+(?: \([^)]*\))*: ([^ ,]+) pass( on retry)?(, .*|\. Skipped .*|)'
    if len(detail) < STATUS_LIMIT and (result := re.fullmatch(pattern, detail)):
        side, retry, rest = result.groups()
        if not rest.startswith(',') or retry or any(marker in rest for marker in
                                                   (' at its head ', ' (not blocking)', ' on retry')):
            return side
    return None


def legacy_base_ref(row: StatusRow, branches: Mapping[str, str]) -> str | None:
    if len(branches) == 1:
        return next(iter(branches))
    detail = row.get('detail') or row.get('description') or ''
    for branch in branches:
        if detail == f'merge conflict with {branch}; update the PR':
            return branch
    side = recheck_side(detail) if row.get('state') == 'rechecking' else (row.get('key') or '').split(':', 1)[0]
    matches = [branch for branch, name in branches.items() if name == side]
    return matches[0] if len(matches) == 1 else None


class Busy(RuntimeError):
    """Another process owns the state folder."""


def load(path: str | Path) -> StateData:
    try:
        loaded = merge_core.read_json(Path(path))
    except (OSError, ValueError):
        loaded = {}
    data = cast(dict[str, object], loaded) if isinstance(loaded, dict) else {}
    for table in ('suites', 'posted', 'roles', 'pusher_pending'):
        data.setdefault(table, {})
    return cast(StateData, cast(object, data))


class View:
    def __init__(self, path: str | Path) -> None:
        self.path: Path = Path(path)
        self.data: StateData = load(self.path)
        self.lock: threading.Lock = threading.Lock()

    def posted(self, sha: str) -> StatusRow | None:
        with self.lock:
            return self.data['posted'].get(sha)


class Store(View):
    """The results.json writer holds results.lock from before its first read until close()."""

    def __init__(self, path: str | Path) -> None:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.owner: TextIO = open(path.with_suffix('.lock'), 'a')
        try:
            fcntl.flock(self.owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            self.owner.close()
            raise Busy(f'another pr_gate.py process owns {path.parent} (it holds {path.with_suffix(".lock")})') from None
        super().__init__(path)

    def close(self) -> None:
        self.owner.close()

    def save(self) -> None:
        with self.lock:
            merge_core.write_json(self.path, self.data, indent=1)

    def suite(self, key: str) -> SuiteRow | None:
        with self.lock:
            return self.data['suites'].get(key)

    def set_suite(self, key: str, value: SuiteRow) -> None:
        with self.lock:
            self.data['suites'][key] = value
        self.save()

    def roles(self, sha: str) -> dict[str, StatusRow] | None:
        with self.lock:
            return dict(rows) if (rows := self.data['roles'].get(sha)) is not None else None

    def test_seconds(self) -> dict[str, float]:
        with self.lock:
            return dict(self.data.get('test_seconds', {}))

    def add_test_seconds(self, seen: Mapping[str, float]) -> None:
        """Kept in memory; the set_suite of the job that measured them writes the file."""
        with self.lock:
            self.data.setdefault('test_seconds', {}).update(seen)

    def set_shown(self, sha: str, shown: StatusRow) -> None:
        with self.lock:
            self.data['posted'][sha] = shown
        self.save()

    def set_role(self, sha: str, role: str, row: StatusRow, shown: StatusRow, *, pusher_skip: bool = False) -> None:
        with self.lock:
            self.data['roles'].setdefault(sha, {})[role] = row
            self.data['posted'][sha] = shown
            if pusher_skip:
                self.data['pusher_pending'][sha] = True
        self.save()


def trees_of(key: str | None) -> str:
    return (key or '').partition(' ')[0].partition(':')[2]


def suite_trees(key: str) -> str:
    return key.partition(':')[2].partition('#')[0]


def forget(store: Store, sha: str) -> None:
    """Forget the commit's statuses and failed suites. Keep passes for reuse."""
    rows = (store.posted(sha), *(store.roles(sha) or {}).values())
    trees = {trees_of(row.get('key')) for row in rows if row is not None} - {''}
    with store.lock:
        store.data['suites'] = {key: result for key, result in store.data['suites'].items()
                                if result.get('verdict') not in ('fail', 'error', 'timeout', 'no_host')
                                or suite_trees(key) not in trees}
        store.data['posted'].pop(sha, None)
        store.data['roles'].pop(sha, None)
    store.save()
