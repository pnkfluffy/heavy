#!/usr/bin/python3
"""history sync: write the pipeline's redacted history records and small state files to a private Git repository.

Once a day (systemd/ci-pipeline-history-sync.timer) it rebuilds the closed UTC days of the local retention window
(site setting history_sync.days) from the stores: first-parent landings of each enrolled project with their
pre-merge gate and merge batch, the merge batch records, the deploy log, and copies of the state files. Records
follow pipeline/engine/history.py. Run logs stay on the host. The export keeps local log references.

Off unless history_sync.enabled is true. Before fetching or pushing, GitHub must report the repository as
private and its numeric ID must match history_sync.repository_id. The local work folder must be empty on the
first run. Refusals exit 3. A failed push exits 1 and the next run rebuilds the missed days from the remote
branch and the stores.

  history_sync.py run [--now ISO] [--dry-run --out DIR]

--dry-run writes a local Git repository into an empty or history-sync-managed DIR. It does not fetch source
checkouts or contact the destination. All runs scan the export and print match counts, records and bytes per day.
"""
from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Callable, Collection, Generator, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from datetime import datetime, timedelta, timezone
from functools import partial
import fcntl
import glob
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import time
from typing import NoReturn, Optional, TypedDict, cast

from engine import history, history_state, object_map
from engine.projects import Site, site_config as site

ROOT = Path(__file__).resolve().parents[1]
# Optional settings from the deployment's watcher.
WATCHER_CONFIG = ROOT / 'config' / 'ops' / 'watcher.json'
KINDS = ('landings', 'batches', 'deploys', 'state')
MERGED_PULLS = '''
query($owner: String!, $repo: String!, $branch: String!, $after: String) {
  repository(owner: $owner, name: $repo) {
    pullRequests(baseRefName: $branch, states: MERGED, first: 100, after: $after,
                 orderBy: {field: UPDATED_AT, direction: DESC}) {
      nodes { number title mergedAt updatedAt mergeCommit { oid } }
      pageInfo { hasNextPage endCursor }
    }
  }
}
'''
NETWORK = ['-c', 'credential.helper=', '-c', 'credential.helper=!gh auth git-credential']
IDENTITY = {'GIT_AUTHOR_NAME': 'History Sync', 'GIT_AUTHOR_EMAIL': 'history-sync@example.invalid',
            'GIT_COMMITTER_NAME': 'History Sync', 'GIT_COMMITTER_EMAIL': 'history-sync@example.invalid'}
GITHUB_URL = re.compile(r'^(?:https://github\.com/|(?:ssh://)?git@github\.com[:/])'
                        + r'([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+?)(?:\.git)?/?$')
REFUSED = 3
WORK_MARKER = 'history-sync.json'


class Refused(Exception):
    pass


OptionalSettings = TypedDict('OptionalSettings', {'enabled': object, 'repository_id': object,
                                                  'repository': str, 'work_marker': object}, total=False)


RequiredSettings = TypedDict('RequiredSettings', {
    'branch': str, 'include': list[str], 'days': int, 'work_dir': str, 'gate_store': str, 'deploy_log': str,
    'state_files': list[str],
})


class Settings(RequiredSettings, OptionalSettings):
    pass


Project = TypedDict('Project', {'project': str, 'checkout': str, 'github': str, 'branch': str, 'state': str})


GateStore = TypedDict('GateStore', {'posted': dict[str, history.Record], 'suites': dict[str, history.Record]},
                      total=False)


Pull = TypedDict('Pull', {'number': int, 'title': object, 'mergedAt': object, 'updatedAt': str,
                         'mergeCommit': Optional[dict[str, str]]})
PageInfo = TypedDict('PageInfo', {'hasNextPage': bool, 'endCursor': Optional[str]})
PullPage = TypedDict('PullPage', {'nodes': list[Pull], 'pageInfo': PageInfo})


def settings(config: Site) -> Settings:
    """The site setting history_sync with its paths made absolute (relative ones are under the passwd home)."""
    cfg = config.table('history_sync')
    cfg.update({key: config.home_path('history_sync.' + key) for key in ('work_dir', 'gate_store', 'deploy_log')})
    cfg['state_files'] = [os.path.join(config.REAL_HOME, path) for path in cast(list[str], cfg['state_files'])]
    unknown = sorted(set(cast(list[str], cfg['include'])) - set(KINDS))
    days = cfg['days']
    if unknown or not isinstance(days, int) or days < 1:
        raise ValueError('history_sync: include takes %s; days is a whole number above 0' % ', '.join(KINDS))
    return cast(Settings, cast(object, cfg))


def git(repo: str | Path, *args: str, env: Mapping[str, str] | None = None) -> str:
    return subprocess.run(['git', '-C', str(repo), *args], check=True, capture_output=True,
                          text=True, env=env, timeout=600).stdout


def log_reference(root: str | Path | None, path: object) -> dict[str, str] | None:
    if root is None or not isinstance(path, str):
        return None
    with suppress(OSError, ValueError, RuntimeError):
        log = Path(path).resolve()
        if Path(root).resolve() not in log.parents or not log.is_file():
            return None
        digest = hashlib.sha256()
        with log.open('rb') as stream:
            for block in iter(lambda: stream.read(65536), b''):
                digest.update(block)
        return {'file': history.text(log.name), 'sha256': digest.hexdigest()}
    return None


def read_json(path: str | Path) -> object:
    with suppress(OSError, ValueError):
        return cast(object, json.loads(Path(path).read_text()))
    return None


def gate_stores(cfg: Settings, gate_config: Iterable[str] | None) -> dict[str, Path]:
    """The first gate repository uses the configured store. Other stores sit beside it under repos/OWNER/NAME."""
    repos = list(site().gate_repos() if gate_config is None else gate_config)
    first = Path(cfg['gate_store'])
    return {slug: first if slug == repos[0] else first.parent / 'repos' / slug / 'results.json' for slug in repos}


def stored_batches(proj: Project) -> list[history.Record]:
    records = Path(proj['state']) / 'batches'
    found = (object_map(read_json(path)) for path in sorted([*records.glob('*.json'), *records.glob('*.pair')]))
    fields = {'id', 'tip', 'base', 'verdict', 'completedAt'}
    return sorted((stored for stored in found if fields <= stored.keys()), key=lambda row: cast(str, row['completedAt']))


def merged_pulls(slug: str, branch: str, since: str,
                 needed: set[tuple[str, int]]) -> dict[tuple[str, int | None], tuple[str, str]]:
    owner, repo = slug.split('/', 1)
    command = ['gh', 'api', 'graphql', '-f', 'query=' + MERGED_PULLS, '-f', 'owner=' + owner,
               '-f', 'repo=' + repo, '-f', 'branch=' + branch]
    pulls: dict[tuple[str, int | None], tuple[str, str]] = {}
    cursor = None
    while needed - pulls.keys():
        args = command + (['-f', 'after=' + cursor] if cursor else [])
        answer = subprocess.run(args, check=True, capture_output=True, text=True, timeout=60)
        try:
            data = cast(dict[str, dict[str, dict[str, PullPage]]], json.loads(answer.stdout))
            page = data['data']['repository']['pullRequests']
            for row in page['nodes']:
                commit = row.get('mergeCommit') or {}
                key = (cast(str, commit.get('oid')), row['number'])
                if key in needed:
                    merged = history_state.timestamp(row['mergedAt'])
                    if merged and isinstance(row['title'], str) and row['title'].strip():
                        pulls[key] = merged, row['title']
            info, nodes = page['pageInfo'], page['nodes']
            if not info['hasNextPage'] or (nodes and nodes[-1]['updatedAt'] < since):
                break
            if not (next_cursor := info['endCursor']) or next_cursor == cursor:
                raise ValueError('missing next page')
            cursor = next_cursor
        except (AttributeError, KeyError, TypeError, ValueError):
            raise Refused('invalid GitHub merged pull request response') from None
    return pulls


def gate_row(store: GateStore, parents: Sequence[str], pr: int | None) -> history.Record | None:
    """The posted gate status of a landing: its merge commit's second parent, else the newest `PR n:` status."""
    posted = store.get('posted') or {}
    if len(parents) == 2 and parents[1] in posted:
        return posted[parents[1]]
    if pr is None:
        return None
    prefix = 'PR %d:' % pr
    rows = (row for row in posted.values()
            if cast(str, row.get('detail') or row.get('description') or '').startswith(prefix))
    return max(rows, key=lambda row: cast(str, row.get('at') or ''), default=None)


def covering(checkout: Path, batches: Iterable[history.Record]) -> dict[str, history.Record]:
    """Index the earliest batch covering each first-parent commit."""
    covered: dict[str, history.Record] = {}
    for stored in batches:
        with suppress(subprocess.CalledProcessError):
            commits = git(checkout, 'rev-list', '--first-parent', '%s..%s' % (stored['base'], stored['tip']))
            for sha in commits.split():
                covered.setdefault(sha, stored)
    return covered


def landings(projs: Sequence[Project], roots: Sequence[str], counts: history.Counts, since: str, days: set[str],
             refresh: bool, stores: Mapping[str, Path]) -> Iterator[history.Record]:
    kit_project = cast(history.Record, read_json(WATCHER_CONFIG) or {}).get('ciKitProject')
    for proj in projs:
        checkout, slug, branch = Path(proj['checkout']), proj['github'], proj['branch']
        if refresh:
            refspec = '+refs/heads/%s:refs/remotes/origin/%s' % (branch, branch)
            git(checkout, *NETWORK, 'fetch', '--quiet', '--no-tags', '--no-recurse-submodules', 'origin', refspec,
                env=dict(os.environ, GIT_TERMINAL_PROMPT='0'))
        store_path = stores.get(slug)
        store = read_json(store_path) if store_path else None
        gate_store = cast(GateStore, {} if store is None else store)
        covered = covering(checkout, stored_batches(proj))
        log_ref = partial(log_reference, store_path.parent / 'logs' if store_path else None)
        try:
            output = git(checkout, 'log', '-z', '--first-parent', '--since=' + since,
                         '--format=%H%x00%P%x00%cI%x00%s%x00%b', 'refs/remotes/origin/' + branch)
            fields = iter(output.split('\x00'))
            log = [(commit, parents, at, *history.pr_and_title(subject, body))
                   for commit, parents, at, subject, body in zip(fields, fields, fields, fields, fields)
                   if history.iso(at)[:10] in days]
        except subprocess.CalledProcessError as error:
            print('history sync: skip landings of %s: %s' % (proj['project'], cast(str, error.stderr).strip()),
                  file=sys.stderr)
            continue
        pulls: dict[tuple[str, int | None], tuple[str, str]] = {}
        if proj['project'] == kit_project:
            needed = {(commit, pr) for commit, _, _, pr, _ in log if pr is not None}
            pulls = merged_pulls(slug, branch, since, needed)
        for commit, parents, at, pr, title in log:
            merged_at, title = pulls.get((commit, pr), (at, title))
            gate = (history.gate(row, gate_store.get('suites') or {}, log_ref, roots, counts)
                    if (row := gate_row(gate_store, parents.split(), pr)) is not None else None)
            batch = history.batch_summary(stored, merged_at, roots, counts) if (stored := covered.get(commit)) else None
            yield history.landing(proj['project'], commit, at, pr, title, gate, batch, roots, merged_at=merged_at)


def batches(projs: Iterable[Project], roots: Sequence[str], counts: history.Counts) -> Iterator[history.Record]:
    for proj in projs:
        log_ref = partial(log_reference, Path(proj['state']) / 'logs')
        yield from (history.batch(proj['project'], stored, log_ref, roots, counts) for stored in stored_batches(proj))


def deploys(cfg: Settings, roots: Sequence[str]) -> Iterator[history.Record]:
    try:
        lines = Path(cfg['deploy_log']).read_text(errors='replace').splitlines()
    except OSError:
        return
    for line in filter(None, map(str.strip, lines)):
        if (at := history.deploy_time(line, time.tzname)) is not None:
            yield history.deploy(line, at, roots)


def invalid_constant(_value: str) -> NoReturn:
    raise ValueError('invalid JSON')


def state_text(path: Path, spec: history_state.Schema, roots: Sequence[str], gate_days: Collection[str] | None,
               counts: history.Counts) -> str:
    cap = history.STATE_FILE_BYTES
    with path.open('rb') as stream:
        data = stream.read() if gate_days is not None else stream.read(cap + 1)
    if gate_days is None and len(data) > cap:
        raise ValueError('over %d bytes' % cap)
    try:
        value = cast(object, json.loads(data.decode('utf-8'), parse_constant=invalid_constant))
        if gate_days is not None:
            value = history_state.gate_posted_index(value, gate_days, counts)
        clean = history_state.project(value, spec, roots, counts)
        if clean is None:
            raise ValueError('invalid state root')
        if spec is history_state.STAGE_METRICS:
            history_state.mark_last_verdict(clean)
        output = json.dumps(clean, indent=1, sort_keys=True, ensure_ascii=False, allow_nan=False) + '\n'
    except ValueError:
        raise ValueError('invalid gate JSON' if gate_days is not None else 'invalid JSON') from None
    if len(output.encode('utf-8')) > cap:
        raise ValueError('copy over %d bytes' % cap)
    return output


def state_copy(path: Path, label: str, home: Path, roots: Sequence[str], days: set[str] | None,
               counts: history.Counts, copies: dict[str, str]) -> None:
    schema = history_state.schema_for(path, days)
    if schema is None:
        print('state file omitted: ' + label + ': no schema')
        return
    mode = path.lstat().st_mode
    if not stat.S_ISREG(mode):
        if not stat.S_ISLNK(mode):
            raise ValueError('not a regular file')
        return
    relative = ('state/' + str(path.relative_to(home)) if home in path.parents
                else 'state/external/' + hashlib.sha256(os.fsencode(path)).hexdigest())
    if relative in copies:
        raise ValueError('output path collision')
    copies[relative] = state_text(path, schema, roots, days, counts)


def state_copies(cfg: Settings, roots: Sequence[str], home: str | Path, now: datetime,
                 stores: Mapping[str, Path]) -> dict[str, str]:
    copies: dict[str, str] = {}
    skipped: list[str] = []
    seen: set[Path] = set()
    counts: Counter[str] = Counter()
    home_path = Path(os.path.abspath(home))
    gate_paths = {Path(cfg['gate_store']).resolve(), *(path.resolve() for path in stores.values())}
    gate_days = set(window(now, 7))
    for i, pattern in enumerate(cfg['state_files'], 1):
        matches = sorted(glob.glob(pattern)) if glob.has_magic(pattern) else [pattern]
        if not matches:
            skipped.append('state_files item %d: no matches for %s' %
                           (i, history.text(pattern, (str(home_path),))))
        for j, name in enumerate(matches, 1):
            path = Path(os.path.abspath(name))
            if path in seen:
                continue
            seen.add(path)
            label = 'state_files item %d, match %d' % (i, j)
            try:
                days = gate_days if path.resolve() in gate_paths else None
                state_copy(path, label, home_path, roots, days, counts, copies)
            except (OSError, RuntimeError, ValueError) as error:
                detail = ('file missing' if isinstance(error, FileNotFoundError)
                          else 'cannot read file' if isinstance(error, (OSError, RuntimeError)) else str(error))
                skipped.append(f'{label}: {detail}')
    print('state projection: files=%d wrong type=%d test names hashed=%d' %
          (len(copies), counts['wrong type'], counts['test names hashed']))
    if skipped:
        print('\n'.join('state file skipped: ' + reason for reason in skipped), file=sys.stderr)
        raise Refused('one or more configured state files could not be copied')
    return copies


def window(now: datetime, days: int) -> list[str]:
    today = now.astimezone(timezone.utc).date()
    return [(today - timedelta(days=back)).isoformat() for back in range(days, 0, -1)]


def write_tree(tree: Path, records: Iterable[history.Record], copies: Mapping[str, str]) -> None:
    groups: dict[str, list[history.Record]] = {}
    per_day: dict[str, list[int]] = {}
    skipped = 0
    for item in records:
        groups.setdefault(history.day_path(item), []).append(item)
    for relative, group in sorted(groups.items()):
        path = tree / relative
        existing = path.read_text() if path.is_file() else ''
        text, dropped = history.merge_day(existing, group)
        skipped += dropped
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        day = per_day.setdefault(cast(str, group[0]['at'])[:10], [0, 0])
        day[0] += len(group)
        day[1] += len(text.encode('utf-8'))
    shutil.rmtree(tree / 'state', ignore_errors=True)
    for relative, text in copies.items():
        (tree / relative).parent.mkdir(parents=True, exist_ok=True)
        (tree / relative).write_text(text)
    for day, (count, size) in sorted(per_day.items()):
        print('%s records=%d bytes=%d' % (day, count, size))
    if skipped:
        print('records skipped (day file full): %d' % skipped)


def reset(repo: Path, branch: str, base: str) -> None:
    """Check out `base` as `branch` with nothing else in the tree, or an empty branch when `base` is missing."""
    exists = subprocess.run(['git', '-C', str(repo), 'rev-parse', '--verify', '--quiet', base + '^{commit}'],
                            capture_output=True).returncode == 0
    if exists:
        git(repo, 'checkout', '--quiet', '-f', '-B', branch, base)
        git(repo, 'reset', '--quiet', '--hard', base)
    else:
        git(repo, 'symbolic-ref', 'HEAD', 'refs/heads/' + branch)
        git(repo, 'update-ref', '-d', 'refs/heads/' + branch)
        git(repo, 'read-tree', '--empty')
    git(repo, 'clean', '-q', '-ffdx')


def commit(repo: Path, days: Sequence[str]) -> bool:
    """Commit the tree: True when it changed. Same tree, parent and days give the same commit id."""
    git(repo, 'add', '-A')
    if subprocess.run(['git', '-C', str(repo), 'diff', '--cached', '--quiet'], capture_output=True).returncode == 0:
        return False
    stamp = days[-1] + 'T23:59:59+0000'
    env = dict(os.environ, **IDENTITY, GIT_AUTHOR_DATE=stamp, GIT_COMMITTER_DATE=stamp)
    git(repo, '-c', 'commit.gpgsign=false', 'commit', '--quiet', '--no-verify', '-m',
        'history: %s..%s' % (days[0], days[-1]), env=env)
    return True


def github_visibility(url: str | None) -> int | str:
    """Numeric GitHub repository ID on success, else a safe refusal reason."""
    found = GITHUB_URL.match(url or '')
    if not found:
        return 'repository is not a supported github.com URL'
    slug = '%s/%s' % found.groups()
    try:
        answer = subprocess.check_output(['gh', 'api', 'repos/' + slug], stderr=subprocess.PIPE, text=True, timeout=60)
    except (OSError, subprocess.SubprocessError):
        return 'GitHub repository lookup failed'
    try:
        data = cast(history.Record, json.loads(answer))
        private, visibility, repo_id = data.get('private'), data.get('visibility'), data.get('id')
    except (ValueError, AttributeError):
        return 'GitHub repository lookup gave no JSON object'
    if private is not True or visibility != 'private':
        return 'GitHub repository is not private'
    if type(repo_id) is not int or repo_id < 1:
        return 'GitHub repository lookup gave no numeric ID'
    return repo_id


def check_private(url: str | None, visibility: Callable[[str | None], int | str]) -> int:
    result = visibility(url)
    if isinstance(result, str):
        raise Refused(result)
    return result


@contextmanager
def managed_repo(repo: Path, repo_id: int | None, marker_name: object) -> Generator[None, None, None]:
    if (not isinstance(marker_name, str) or marker_name in ('', '.', '..') or '\0' in marker_name
            or Path(marker_name).name != marker_name):
        raise Refused('history_sync.work_marker must be a file name')
    if repo.is_symlink() or (repo.exists() and not repo.is_dir()):
        raise Refused('work directory is not a plain directory')
    repo.mkdir(mode=0o700, parents=True, exist_ok=True)
    metadata = repo / '.git'
    marker = metadata / marker_name
    expected = {'mode': 'dry-run' if repo_id is None else 'live', 'repository_id': repo_id}
    if not any(repo.iterdir()):
        metadata.mkdir(mode=0o700)
        git(repo, 'init', '--quiet')
        with marker.open('x', encoding='utf-8') as stream:
            json.dump(expected, stream)
    if metadata.is_symlink() or marker.is_symlink() or not marker.is_file():
        raise Refused('work directory is non-empty and has no history sync marker')
    with marker.open(encoding='utf-8') as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Refused('another history sync is using the work directory') from None
        try:
            stored = cast(object, json.load(stream))
        except ValueError:
            raise Refused('invalid history sync marker') from None
        if stored != expected:
            raise Refused('work directory mode or GitHub repository ID changed')
        top, git_dir = git(repo, 'rev-parse', '--show-toplevel', '--absolute-git-dir').splitlines()
        if Path(top).resolve() != repo.resolve() or Path(git_dir).resolve() != metadata.resolve():
            raise Refused('work directory Git metadata points to another checkout')
        yield


def export_files(tree: Path) -> list[Path]:
    paths: list[Path] = []
    for folder in ('history', 'state'):
        root = tree / folder
        if root.is_symlink() or (root.exists() and not root.is_dir()):
            raise Refused('invalid history or state directory')
        children = sorted(root.rglob('*'))
        if any(path.is_symlink() for path in children):
            raise Refused('history or state contains a symlink')
        paths.extend(filter(Path.is_file, children))
    return paths


def safe_state_text(value: object) -> bool:
    if isinstance(value, dict):
        return all(not key.startswith('_note') and history.valid_text(key) and safe_state_text(item)
                   for key, item in cast(history.Record, value).items())
    if isinstance(value, list):
        return all(map(safe_state_text, cast(list[object], value)))
    return not isinstance(value, str) or history.valid_text(value)


def scan_tree(tree: Path) -> None:
    counts: Counter[str] = Counter()
    invalid: set[str] = set()
    for path in export_files(tree):
        relative = path.relative_to(tree)
        contents = path.read_text(encoding='utf-8', errors='replace')
        counts.update(name for name, _ in history.scan(str(relative)))
        counts.update(name for name, _ in history.scan_file(contents))
        kind = relative.parts[0]
        try:
            valid = (all(map(history.safe_record_fields, history.day_records(contents))) if kind == 'history'
                     else safe_state_text(cast(object, json.loads(contents, parse_constant=invalid_constant))))
        except ValueError:
            valid = False
        if not valid:
            invalid.add(kind)
    print('redaction scan: %d matches' % sum(counts.values()))
    for name, count in sorted(counts.items()):
        print('redaction scan class %s: %d' % (name, count))
    if counts:
        raise Refused('export privacy scan failed')
    if 'state' in invalid:
        raise Refused('invalid text or JSON in exported state')
    if 'history' in invalid:
        raise Refused('unsupported history record schema; use a fresh export target')


def update_export(repo: Path, cfg: Settings, now: datetime, days: Sequence[str], refresh: bool,
                  gate_config: Iterable[str] | None, home: str | Path | None) -> bool:
    export_files(repo)
    config = site()
    projs = [cast(Project, cast(object, dict(row, project=name))) for name, row in sorted(config.enrolled().items())
             if Path(row['checkout']).is_dir()]
    roots = [proj['checkout'] for proj in projs]
    counts: Counter[str] = Counter()
    wanted, since = set(days), days[0] + 'T00:00:00Z'
    stores = gate_stores(cfg, gate_config)
    sources = {'landings': partial(landings, projs, roots, counts, since, wanted, refresh, stores),
               'batches': partial(batches, projs, roots, counts), 'deploys': partial(deploys, cfg, roots)}
    records = [item for kind in cfg['include'] if kind in sources for item in sources[kind]()
               if cast(str, item['at'])[:10] in wanted]
    print('history test names hashed: %d, wrong type: %d' % (counts['test names hashed'], counts['wrong type']))
    copies = (state_copies(cfg, roots, home or config.REAL_HOME, now, gate_stores(cfg, gate_config))
              if 'state' in cfg['include'] else {})
    try:
        write_tree(repo, records, copies)
    except (AttributeError, KeyError, TypeError, ValueError):
        raise Refused('invalid or unsupported history record schema') from None
    scan_tree(repo)
    return commit(repo, days)


def sync(cfg: Settings, now: datetime, out: Path | str | None = None,
         visibility: Callable[[str | None], int | str] = github_visibility,
         gate_config: Iterable[str] | None = None, home: Path | str | None = None) -> int:
    enabled = cfg.get('enabled') is True
    if not enabled and out is None:
        print('history sync is off')
        return 0
    days = window(now, cfg['days'])
    branch = cfg['branch']
    env = dict(os.environ, GIT_TERMINAL_PROMPT='0')
    try:
        expected_id = cfg.get('repository_id')
        if enabled and (type(expected_id) is not int or expected_id < 1):
            raise Refused('history_sync.repository_id must be a positive integer when enabled')
        repo = Path(out) if out is not None else Path(cfg['work_dir']) / 'repo'
        url = cfg.get('repository')
        repo_id = cast(int, expected_id) if out is None else None
        if repo_id is not None and check_private(url, visibility) != repo_id:
            raise Refused('GitHub repository ID does not match history_sync.repository_id')
        with managed_repo(repo, repo_id, cfg.get('work_marker', WORK_MARKER)):
            base = 'refs/heads/' + branch
            remote = cast(str, url)
            if repo_id is not None:
                remote_action = 'set-url' if 'origin' in git(repo, 'remote').splitlines() else 'add'
                git(repo, 'remote', remote_action, 'origin', remote)
                git(repo, *NETWORK, 'fetch', '--quiet', '--prune', 'origin', env=env)
                base = 'refs/remotes/origin/' + branch
            reset(repo, branch, base)
            changed = update_export(repo, cfg, now, days, repo_id is not None, gate_config, home)
            if repo_id is None:
                return 0
            if not changed:
                print('history sync: no change')
                return 0
            if check_private(url, visibility) != repo_id:
                raise Refused('GitHub repository ID changed before push')
            git(repo, *NETWORK, 'push', '--quiet', '--', remote, 'HEAD:refs/heads/' + branch, env=env)
            print('history sync: pushed %s..%s' % (days[0], days[-1]))
            return 0
    except Refused as error:
        print('history sync refused: ' + str(error), file=sys.stderr)
        return REFUSED
    except (OSError, subprocess.SubprocessError) as error:
        status = getattr(error, 'returncode', getattr(error, 'errno', None))
        print('history sync failed: %s (%s)' % (type(error).__name__, status), file=sys.stderr)
        return 1


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('command', choices=['run'])
    parser.add_argument('--now', help='the time of the run (ISO); default: now')
    parser.add_argument('--dry-run', action='store_true', help='write into --out only: no destination remote or source fetch')
    parser.add_argument('--out', help='the local Git repository of a dry run')
    args = parser.parse_args(argv)
    out = cast(Optional[str], args.out)
    stamp = cast(Optional[str], args.now)
    if cast(bool, args.dry_run) != bool(out):
        parser.error('--dry-run and --out go together')
    try:
        config = site()
        cfg = settings(config)
    except (KeyError, ValueError) as error:
        print(str(error), file=sys.stderr)
        return 2
    os.environ['HOME'] = config.gate_home()
    now = datetime.fromisoformat(stamp.replace('Z', '+00:00')) if stamp else datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return sync(cfg, now, out)


if __name__ == '__main__':
    sys.exit(main())
