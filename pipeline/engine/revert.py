"""S7 revert, the planning half. Revert-only (rule R080).

What is built: the pure decisions and the revert tree.
  shape        the culprit is a two-parent merge or a one-parent landing when repo.merge allows it,
               and is not itself a revert
  path class   never-auto (escalate; a revert never undoes a migration), confirm-only, or eligible, from
               .ci/factory.json revert.neverAuto / revert.confirmOnly; `glob#key,key` counts only when one of
               those top-level keys differs between the culprit's first parent and the culprit
  exact tree   the tree of "revert the culprit's merge on top of the base": a three-way merge with the
               culprit as merge base, the base as ours and the culprit's first parent as theirs
               (`git merge-tree --write-tree --merge-base`); a conflict names the next rung (compound set)
Not built yet (the shadow says so): the probe-evidence decisions (head re-runs, fresh parent confirmation,
reverted re-run), the compound set and the restored tree, and landing the revert through S2.
"""
import json
import re
import subprocess

from . import globs
from .rules import get as rule

REVERT_SUBJECT = re.compile(r'^revert\b|ci-kit/revert-', re.I | re.M)


class RevertError(RuntimeError):
    pass


def git(checkout, *args, check=True):
    result = subprocess.run(['git', '-C', str(checkout), *args], capture_output=True, text=True, timeout=120)
    if check and result.returncode != 0:
        raise RevertError('git %s: %s' % (' '.join(args[:3]), (result.stderr.strip().splitlines() or ['exit %d' % result.returncode])[0]))
    return result


def shape(checkout, culprit, merge=None):
    """Check the landing against the configured merge method, or use its parent count by default."""
    if merge == 'rebase':
        return {'action': 'escalate', 'code': 'rebase-landing',
                'reason': 'repo.merge is "rebase". Revert the landing manually to account for all its commits.'}
    parents = git(checkout, 'rev-list', '--parents', '-n', '1', culprit).stdout.split()
    if len(parents) != 3 and not (merge in (None, 'squash') and len(parents) == 2):
        expected = 'a two-parent merge' if merge == 'merge-commit' else 'a one-parent or two-parent landing'
        return {'action': 'escalate', 'code': 'not-a-merge', 'reason': 'culprit %s is not %s' % (culprit[:8], expected)}
    subject = git(checkout, 'log', '-1', '--format=%s', culprit).stdout
    second = git(checkout, 'log', '-1', '--format=%s', parents[2]).stdout if len(parents) == 3 else ''
    if REVERT_SUBJECT.search(subject) or re.match(r'^revert\b', second, re.I):
        return {'action': 'escalate', 'code': 'revert-of-revert', 'reason': 'culprit %s is itself a revert' % culprit[:8]}
    return None


def _jsonc(text):
    text = re.sub(r'//[^\n]*|/\*.*?\*/', '', text or '', flags=re.S)
    text = re.sub(r',(\s*[}\]])', r'\1', text)
    return json.loads(text) if text.strip() else {}


def _toml_tables(text):
    """Top-level TOML keys and tables as text blocks (enough to tell whether a key changed)."""
    blocks, current = {}, None
    for line in (text or '').splitlines():
        header = re.match(r'^\s*\[\[?\s*([A-Za-z0-9_.-]+)', line)
        if header:
            current = header.group(1).split('.')[0]
        key = re.match(r'^([A-Za-z0-9_-]+)\s*=', line)
        name = current if current else (key.group(1) if key else None)
        if name:
            blocks.setdefault(name, []).append(line)
    return {k: '\n'.join(v) for k, v in blocks.items()}


def changed_keys(checkout, culprit, path, keys):
    """The keys of a config file that differ between the culprit's first parent and the culprit (None: unknown)."""
    before = git(checkout, 'show', '%s^1:%s' % (culprit, path), check=False)
    after = git(checkout, 'show', '%s:%s' % (culprit, path), check=False)
    try:
        if path.endswith('.toml'):
            a, b = _toml_tables(before.stdout if before.returncode == 0 else ''), _toml_tables(after.stdout if after.returncode == 0 else '')
        else:
            a = _jsonc(before.stdout) if before.returncode == 0 else {}
            b = _jsonc(after.stdout) if after.returncode == 0 else {}
    except ValueError:
        return None
    return [k for k in keys if json.dumps(a.get(k), sort_keys=True) != json.dumps(b.get(k), sort_keys=True)]


def path_class(cfg, checkout, culprit):
    paths = [p for p in git(checkout, 'diff', '--name-only', '%s^1' % culprit, culprit).stdout.splitlines() if p]
    never, confirm = [], []
    for item in cfg['revert'].get('neverAuto', []):
        glob, keys = globs.split_rule(item['glob'])
        for path in paths:
            if globs.matches([glob], path):
                hit = changed_keys(checkout, culprit, path, keys) if keys else True
                if hit is None or hit:
                    never.append('%s: %s' % (path, item['reason']))
    for item in cfg['revert'].get('confirmOnly', []):
        glob, _ = globs.split_rule(item['glob'])
        if any(globs.matches([glob], p) for p in paths):
            confirm.append(item['reason'])
    if never:
        return {'class': 'never-auto', 'reasons': sorted(set(never)), 'paths': paths}
    if confirm:
        return {'class': 'confirm-only', 'reasons': sorted(set(confirm)), 'paths': paths}
    return {'class': 'eligible', 'reasons': [], 'paths': paths}


def exact_tree(checkout, culprit, base):
    """Rung 1 of the ladder: (tree, conflicts). The tree is None on a conflict."""
    result = git(checkout, 'merge-tree', '--write-tree', '--name-only', '--no-messages', '--merge-base=' + culprit,
                 base, culprit + '^1', check=False)
    lines = result.stdout.splitlines()
    if result.returncode == 0 and lines:
        return lines[0], []
    if result.returncode == 1:
        return None, sorted(set(lines[1:]))
    raise RevertError('git merge-tree: ' + (result.stderr.strip() or 'exit %d' % result.returncode))


def plan(cfg, checkout, culprit, base):
    """The engine's revert plan for one culprit at a landing head `base`. Pure apart from git reads."""
    if not rule('revert.only') or rule('revert.undoMigrations'):
        raise RevertError('rules.json: revert-only and never-undo-migrations must hold')
    out = {'culprit': culprit, 'base': base, 'ladder': rule('revert.ladder')}
    held = shape(checkout, culprit, cfg.get('repo', {}).get('merge'))
    if held:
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
