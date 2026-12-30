"""Plan a first-parent revert without changing the checkout. Keep migrations and require confirmation where configured.
Merge the base and culprit parent with the culprit as merge base. Conflicts select the compound-set rung.
"""
from __future__ import annotations

import json
import re
import subprocess
from collections.abc import Iterable, Iterator, Mapping, Sequence
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Literal, TypedDict, Union, cast

from . import globs
from .rules import get as rule
from .tree import git_blob

_KeyPath = tuple[Union[str, int], ...]
_Policy = Literal['never-auto', 'confirm-only', 'eligible']
PathClass = TypedDict('PathClass', {'class': _Policy, 'paths': list[str], 'reasons': list[str]})
_RawRule = TypedDict('_RawRule', {'glob': str, 'reason': str})


REVERT_SUBJECT = re.compile(r'^revert\b|ci-kit/revert-', re.I | re.M)


class RevertError(RuntimeError):
    pass


def git(checkout: str | Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(['git', '-C', str(checkout), *args], capture_output=True, text=True, timeout=120)
    if check and result.returncode != 0:
        raise RevertError('git %s: %s' % (' '.join(args[:3]), (result.stderr.strip().splitlines() or ['exit %d' % result.returncode])[0]))
    return result


def shape(checkout: str | Path, culprit: str, merge: str | None = None) -> dict[str, str] | None:
    """Check the landing against the configured merge method, or use its parent count by default."""
    if merge == 'rebase':
        return {'action': 'escalate', 'code': 'rebase-landing',
                'reason': 'repo.merge is "rebase". Revert the landing manually to account for all its commits.'}
    parents = git(checkout, 'rev-list', '--parents', '-n', '1', culprit).stdout.split()
    if len(parents) != 3 and not (merge in (None, 'squash') and len(parents) == 2):
        expected = {'merge-commit': 'a two-parent merge'}.get(merge, 'a one-parent or two-parent landing')
        return {'action': 'escalate', 'code': 'not-a-merge', 'reason': 'culprit %s is not %s' % (culprit[:8], expected)}
    subject = git(checkout, 'log', '-1', '--format=%s', culprit).stdout
    second = git(checkout, 'log', '-1', '--format=%s', parents[2]).stdout if len(parents) == 3 else ''
    if REVERT_SUBJECT.search(subject) or re.match(r'^revert\b', second, re.I):
        return {'action': 'escalate', 'code': 'revert-of-revert', 'reason': 'culprit %s is itself a revert' % culprit[:8]}
    return None


def _jsonc(text: str) -> Mapping[str, object]:
    stripped = re.sub(r'//[^\n]*|/\*.*?\*/', '', text or '', flags=re.S)
    return cast(dict[str, object], json.loads(re.sub(r',(\s*[}\]])', r'\1', stripped))) if stripped.strip() else {}


def _selected(value: object, parts: Sequence[str], path: _KeyPath = ()) -> Iterator[tuple[_KeyPath, str]]:
    """Keep concrete keys and array positions so moving a migration changes the selection."""
    if not parts:
        yield path, type(value).__name__ if isinstance(value, (dict, list)) else repr(value)
    if isinstance(value, list):
        for index, item in enumerate(cast(list[object], value)):
            yield from _selected(item, parts, (*path, index))
    elif isinstance(value, dict):
        for name, child in cast(dict[str, object], value).items():
            if not parts or fnmatchcase(name, parts[0]):
                yield from _selected(child, parts[1:], (*path, name))
            elif name == '.'.join(parts):
                yield from _selected(child, (), (*path, name))


def changed_keys(checkout: str | Path, culprit: str, path: str, keys: Iterable[str]) -> list[str] | None:
    """The keys that differ from the first parent. None means the file could not be parsed."""
    try:
        parse = _jsonc
        if path.endswith('.toml'):
            import tomllib

            parse = tomllib.loads
        a, b = (parse(git_blob(checkout, ref, path, timeout=120) or '') for ref in (culprit + '^1', culprit))
        return [key for key in keys if dict(_selected(a, key.split('.'))) != dict(_selected(b, key.split('.')))]
    except (ImportError, ValueError, RecursionError):
        return None


def _matching(rows: Iterable[_RawRule], paths: Sequence[str]) -> Iterable[tuple[str, list[str], Iterator[str]]]:
    for row in rows:
        pattern, keys = globs.split_rule(row['glob'])
        yield row['reason'], keys, filter(globs.matcher([pattern]), paths)


def path_class(cfg: Mapping[str, object], checkout: str | Path, culprit: str) -> PathClass:
    paths = list(filter(None, git(checkout, 'diff', '--name-only', f'{culprit}^1', culprit).stdout.splitlines()))
    if not paths:
        return {'class': 'eligible', 'reasons': [], 'paths': paths}
    rules = cast(Mapping[str, Iterable[_RawRule]], cfg['revert'])
    never = {f'{path}: {reason}' for reason, keys, matches in _matching(rules.get('neverAuto', ()), paths)
             for path in matches if not keys or changed_keys(checkout, culprit, path, keys) != []}
    confirm = {reason for reason, _, matches in _matching(rules.get('confirmOnly', ()), paths) if any(matches)}
    policy: _Policy = 'never-auto' if never else 'confirm-only' if confirm else 'eligible'
    return {'class': policy, 'reasons': sorted(never or confirm), 'paths': paths}


def exact_tree(checkout: str | Path, culprit: str, base: str) -> tuple[str | None, list[str]]:
    """Rung 1 of the ladder: (tree, conflicts). The tree is None on a conflict."""
    result = git(checkout, 'merge-tree', '--write-tree', '--name-only', '--no-messages', '--merge-base=' + culprit,
                 base, culprit + '^1', check=False)
    lines = result.stdout.splitlines()
    if result.returncode == 1:
        return None, sorted(set(lines[1:]))
    if not result.returncode and lines:
        return lines[0], []
    raise RevertError('git merge-tree: ' + (result.stderr.strip() or 'exit %d' % result.returncode))


def plan(cfg: Mapping[str, object], checkout: str | Path, culprit: str, base: str) -> dict[str, object]:
    """The engine's revert plan for one culprit at a landing head `base`. Pure apart from git reads."""
    if not rule('revert.only') or rule('revert.undoMigrations'):
        raise RevertError('rules.json: revert-only and never-undo-migrations must hold')
    out: dict[str, object] = {'culprit': culprit, 'base': base, 'ladder': rule('revert.ladder')}
    repo = cast(Mapping[str, str], cfg.get('repo', {}))
    if held := shape(checkout, culprit, repo.get('merge')):
        return dict(out, **held)
    klass = path_class(cfg, checkout, culprit)
    out['pathClass'] = klass
    if klass['class'] == 'never-auto':
        return dict(out, action='escalate', code='never-auto', reason='; '.join(klass['reasons']))
    tree, conflicts = exact_tree(checkout, culprit, base)
    if tree:
        return dict(out, action='revert', rung='exact', tree=tree, confirm=klass['class'] == 'confirm-only')
    return dict(out, action='revert', rung='set', conflicts=conflicts, confirm=klass['class'] == 'confirm-only',
                reason='the exact revert conflicts in %s; the compound set reverts later merges touching them (at most %d)' % (
                    ', '.join(conflicts[:5]), rule('revert.setMaxMerges')))
