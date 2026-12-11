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
import argparse
from collections import Counter
from contextlib import contextmanager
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

from engine import history, history_state

ROOT = Path(__file__).resolve().parents[1]
WATCHER_CONFIG = ROOT / 'config' / 'ops' / 'watcher.json'
KINDS = ('landings', 'batches', 'deploys', 'state')
MERGE_PR = re.compile(r'^Merge pull request #(\d+)')
SQUASH_PR = re.compile(r'\s*\(#(\d+)\)$')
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
GITHUB_URL = [re.compile(r'^https://github\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+?)(?:\.git)?/?$'),
              re.compile(r'^(?:ssh://)?git@github\.com[:/]([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+?)(?:\.git)?/?$')]
REFUSED = 3
WORK_MARKER = 'history-sync.json'


class Refused(Exception):
    pass


def site():
    router = str(ROOT / 'router')
    if router not in sys.path:
        sys.path.insert(0, router)
    import site_config
    return site_config


def settings():
    """The site setting history_sync with its paths made absolute (relative ones are under the current home)."""
    config = site()
    cfg = config.table('history_sync')
    for key in ('work_dir', 'gate_store', 'deploy_log'):
        cfg[key] = config.home_path('history_sync.' + key)
    cfg['state_files'] = [path if os.path.isabs(path) else os.path.join(config.REAL_HOME, path)
                          for path in cfg['state_files']]
    unknown = sorted(set(cfg['include']) - set(KINDS))
    if unknown or not isinstance(cfg['days'], int) or cfg['days'] < 1:
        raise ValueError('history_sync: include takes %s; days is a whole number above 0' % ', '.join(KINDS))
    return cfg


def gate_home():
    """paths.gate_home: the HOME whose gh login and Git credentials the pipeline uses."""
    return os.path.normpath(site().home_path('paths.gate_home'))


def git(repo, *args, env=None):
    return subprocess.run(['git', *(['-C', str(repo)] if repo else []), *args], check=True, capture_output=True,
                          text=True, env=env, timeout=600).stdout


def log_reference(root, path):
    if not isinstance(path, str):
        return None
    try:
        path = Path(path).resolve()
        if Path(root).resolve() not in path.parents or not path.is_file():
            return None
        digest = hashlib.sha256()
        with path.open('rb') as stream:
            for block in iter(lambda: stream.read(65536), b''):
                digest.update(block)
        return {'file': history.text(path.name), 'sha256': digest.hexdigest()}
    except (OSError, ValueError, RuntimeError):
        return None


def read_json(path):
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return None


def projects():
    """The enrolled projects that have a checkout on this host, each row with its name as `project`."""
    return [dict(row, project=name) for name, row in sorted(site().enrolled().items())
            if Path(row['checkout']).is_dir()]


def gate_stores(cfg, gate_config):
    """{GitHub slug: gate results.json} of the repositories the pre-merge gate serves: `gate_config` lists them, None
    reads the site enrollment (site_config.gate_repos). The first one keeps its store at gate_store; each other one
    under repos/OWNER/NAME beside it."""
    repos = list(site().gate_repos() if gate_config is None else gate_config)
    root = Path(cfg['gate_store']).parent
    return {slug: Path(cfg['gate_store']) if slug == repos[0] else root / 'repos' / slug / 'results.json'
            for slug in repos}


def stored_batches(proj):
    state = Path(proj['state'])
    found = []
    for path in sorted((state / 'batches').glob('*.json')):
        stored = read_json(path)
        if isinstance(stored, dict) and all(key in stored for key in ('id', 'tip', 'base', 'verdict', 'completedAt')):
            found.append(stored)
    return sorted(found, key=lambda stored: stored['completedAt'])


def landing_log(checkout, branch, since):
    out = git(checkout, 'log', '-z', '--first-parent', '--since=' + since, '--format=%H%x00%P%x00%cI%x00%s%x00%b',
              'refs/remotes/origin/' + branch)
    fields = iter(out.split('\x00'))
    yield from zip(fields, fields, fields, fields, fields)


def pr_and_title(subject, body):
    merge = MERGE_PR.match(subject)
    if merge:
        first = next((line.strip() for line in body.splitlines() if line.strip()), subject)
        return int(merge.group(1)), first
    squash = SQUASH_PR.search(subject)
    if squash:
        return int(squash.group(1)), subject[:squash.start()]
    return None, subject


def merged_pulls(slug, branch, since, needed):
    owner, repo = slug.split('/', 1)
    command = ['gh', 'api', 'graphql', '-f', 'query=' + MERGED_PULLS, '-f', 'owner=' + owner,
               '-f', 'repo=' + repo, '-f', 'branch=' + branch]
    pulls, cursor = {}, None
    while needed - pulls.keys():
        args = command + (['-f', 'after=' + cursor] if cursor else [])
        answer = subprocess.run(args, check=True, capture_output=True, text=True, timeout=60)
        try:
            page = json.loads(answer.stdout)['data']['repository']['pullRequests']
            for row in page['nodes']:
                commit = row.get('mergeCommit') or {}
                key = (commit.get('oid'), row['number'])
                if key in needed:
                    merged = history_state.timestamp(row['mergedAt'])
                    if merged and isinstance(row['title'], str) and row['title'].strip():
                        pulls[key] = merged, row['title']
            info = page['pageInfo']
            if not info['hasNextPage'] or (page['nodes'] and page['nodes'][-1]['updatedAt'] < since):
                break
            if not info['endCursor'] or info['endCursor'] == cursor:
                raise ValueError('missing next page')
            cursor = info['endCursor']
        except (AttributeError, KeyError, TypeError, ValueError):
            raise Refused('invalid GitHub merged pull request response') from None
    return pulls


def gate_row(store, parents, pr):
    """The posted gate status of a landing: its merge commit's second parent, else the newest `PR n:` status."""
    posted = store.get('posted') or {}
    if len(parents) == 2 and parents[1] in posted:
        return posted[parents[1]]
    if pr is None:
        return None
    prefix = 'PR %d:' % pr
    rows = [row for row in posted.values() if (row.get('detail') or row.get('description') or '').startswith(prefix)]
    return max(rows, key=lambda row: row.get('at') or '') if rows else None


def covering(checkout, batches):
    """[(set of first-parent commits, stored batch)]: each batch's window, base exclusive, tip inclusive."""
    out = []
    for stored in batches:
        try:
            commits = set(git(checkout, 'rev-list', '--first-parent', '%s..%s' % (stored['base'], stored['tip'])).split())
        except subprocess.CalledProcessError:
            continue
        out.append((commits, stored))
    return out


def landings(inputs):
    kit_project = (read_json(WATCHER_CONFIG) or {}).get('ciKitProject')
    for proj in inputs['projects']:
        checkout, roots = Path(proj['checkout']), inputs['roots']
        slug = proj['github']
        branch = proj['branch']
        if inputs['refresh']:
            refspec = '+refs/heads/%s:refs/remotes/origin/%s' % (branch, branch)
            git(checkout, *NETWORK, 'fetch', '--quiet', '--no-tags', '--no-recurse-submodules', 'origin', refspec,
                env=dict(os.environ, GIT_TERMINAL_PROMPT='0'))
        store_path = inputs['gate_stores'].get(slug)
        store = read_json(store_path) if store_path else None
        windows = covering(checkout, stored_batches(proj))
        log_ref = partial(log_reference, store_path.parent / 'logs') if store_path else None
        try:
            log = [(commit, parents, at, *pr_and_title(subject, body))
                   for commit, parents, at, subject, body in landing_log(checkout, branch, inputs['since'])
                   if history.iso(at)[:10] in inputs['days']]
        except subprocess.CalledProcessError as error:
            print('history sync: skip landings of %s: %s' % (proj['project'], error.stderr.strip()), file=sys.stderr)
            continue
        pulls = {}
        if proj['project'] == kit_project:
            needed = {(commit, pr) for commit, _, _, pr, _ in log if pr is not None}
            pulls = merged_pulls(slug, branch, inputs['since'], needed)
        for commit, parents, at, pr, title in log:
            merged_at, title = pulls.get((commit, pr), (at, title))
            gate = None
            if store is not None:
                row = gate_row(store, parents.split(), pr)
                if row is not None:
                    gate = history.gate(row, store.get('suites') or {},
                                        log_ref, roots, inputs['counts'])
            covered = next((stored for commits, stored in windows if commit in commits), None)
            batch = history.batch_summary(covered, merged_at, roots, inputs['counts']) if covered else None
            yield history.landing(proj['project'], commit, at, pr, title, gate, batch, roots, merged_at=merged_at)


def batches(inputs):
    for proj in inputs['projects']:
        log_ref = partial(log_reference, Path(proj['state']) / 'logs')
        for stored in stored_batches(proj):
            yield history.batch(proj['project'], stored, log_ref, inputs['roots'], inputs['counts'])


def deploys(inputs):
    try:
        lines = Path(inputs['cfg']['deploy_log']).read_text(errors='replace').splitlines()
    except OSError:
        return
    for line in lines:
        at = history.deploy_time(line.strip(), time.tzname) if line.strip() else None
        if at is not None:
            yield history.deploy(line.strip(), at, inputs['roots'])


SOURCES = {'landings': landings, 'batches': batches, 'deploys': deploys}


def invalid_constant(_value):
    raise ValueError('invalid JSON')


def state_text(path, roots, gate_days, counts=None):
    spec = history_state.schema_for(path, gate_days)
    if spec is None:
        raise ValueError('no schema')
    if counts is None:
        counts = Counter()
    cap = history.STATE_FILE_BYTES
    with path.open('rb') as stream:
        data = stream.read() if gate_days is not None else stream.read(cap + 1)
    if gate_days is None and len(data) > cap:
        raise ValueError('over %d bytes' % cap)
    try:
        value = json.loads(data.decode('utf-8'), parse_constant=invalid_constant)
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


def state_copies(cfg, roots, home, now, gate_config=None):
    """Return projected state and copy errors for files with a schema."""
    copies, sources, skipped = {}, {}, []
    seen = set()
    counts = Counter()
    home = Path(os.path.abspath(home))
    gate_paths = {Path(cfg['gate_store']).resolve(), *(path.resolve() for path in gate_stores(cfg, gate_config).values())}
    gate_days = set(window(now, 7))
    for i, pattern in enumerate(cfg['state_files'], 1):
        matches = sorted(glob.glob(pattern)) if glob.has_magic(pattern) else [pattern]
        if not matches:
            skipped.append('state_files item %d: no matches for %s' %
                           (i, history.text(pattern, (str(home),))))
        for j, name in enumerate(matches, 1):
            path = Path(os.path.abspath(name))
            if path in seen:
                continue
            seen.add(path)
            label = 'state_files item %d, match %d' % (i, j)
            try:
                days = gate_days if path.resolve() in gate_paths else None
                schema = history_state.schema_for(path, days)
                if schema is None:
                    print('state file omitted: ' + label + ': no schema')
                    continue
                mode = path.lstat().st_mode
                if stat.S_ISLNK(mode):
                    continue
                if not stat.S_ISREG(mode):
                    raise ValueError('not a regular file')
                if home in path.parents:
                    relative = 'state/' + str(path.relative_to(home))
                else:
                    relative = 'state/external/' + hashlib.sha256(os.fsencode(path)).hexdigest()
                if relative in sources:
                    raise ValueError('output path collision')
                copies[relative] = state_text(path, roots, days, counts)
                sources[relative] = path
            except FileNotFoundError:
                skipped.append(label + ': file missing')
            except (OSError, RuntimeError):
                skipped.append(label + ': cannot read file')
            except ValueError as error:
                skipped.append(label + ': ' + str(error))
    print('state projection: files=%d wrong type=%d test names hashed=%d' %
          (len(copies), counts['wrong type'], counts['test names hashed']))
    return copies, skipped


def window(now, days):
    today = now.astimezone(timezone.utc).date()
    return [(today - timedelta(days=back)).isoformat() for back in range(days, 0, -1)]


def collect(cfg, days, gate_config, refresh):
    projs = projects()
    roots = [proj['checkout'] for proj in projs]
    counts = Counter()
    wanted = set(days)
    inputs = {'cfg': cfg, 'projects': projs, 'counts': counts, 'roots': roots, 'since': days[0] + 'T00:00:00Z',
              'days': wanted, 'refresh': refresh,
              'gate_stores': gate_stores(cfg, gate_config)}
    records = [item for kind in cfg['include'] if kind in SOURCES for item in SOURCES[kind](inputs)
               if item['at'][:10] in wanted]
    print('history test names hashed: %d, wrong type: %d' % (counts['test names hashed'], counts['wrong type']))
    return records, roots


def write_tree(tree, records, copies):
    """Merge the records into their day files and replace the state copies. {day: [records, bytes]}, skipped."""
    groups, per_day, skipped = {}, {}, 0
    for item in records:
        groups.setdefault(history.day_path(item), []).append(item)
    for relative, group in sorted(groups.items()):
        path = tree / relative
        existing = path.read_text() if path.is_file() else ''
        text, dropped = history.merge_day(existing, group)
        skipped += dropped
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        day = per_day.setdefault(group[0]['at'][:10], [0, 0])
        day[0] += len(group)
        day[1] += len(text.encode('utf-8'))
    shutil.rmtree(tree / 'state', ignore_errors=True)
    for relative, text in copies.items():
        (tree / relative).parent.mkdir(parents=True, exist_ok=True)
        (tree / relative).write_text(text)
    return per_day, skipped


def reset(repo, branch, base):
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


def commit(repo, days):
    """Commit the tree: True when it changed. Same tree, parent and days give the same commit id."""
    git(repo, 'add', '-A')
    if subprocess.run(['git', '-C', str(repo), 'diff', '--cached', '--quiet'], capture_output=True).returncode == 0:
        return False
    stamp = days[-1] + 'T23:59:59+0000'
    env = dict(os.environ, **IDENTITY, GIT_AUTHOR_DATE=stamp, GIT_COMMITTER_DATE=stamp)
    git(repo, '-c', 'commit.gpgsign=false', 'commit', '--quiet', '--no-verify', '-m',
        'history: %s..%s' % (days[0], days[-1]), env=env)
    return True


def github_visibility(url):
    """Numeric GitHub repository ID on success, else a safe refusal reason."""
    found = next((match for pattern in GITHUB_URL for match in [pattern.match(url or '')] if match), None)
    if not found:
        return 'repository is not a supported github.com URL'
    slug = '%s/%s' % found.groups()
    try:
        answer = subprocess.run(['gh', 'api', 'repos/' + slug], capture_output=True, text=True, timeout=60)
    except (OSError, subprocess.SubprocessError):
        return 'GitHub repository lookup failed'
    if answer.returncode != 0:
        return 'GitHub repository lookup failed'
    try:
        data = json.loads(answer.stdout)
        private, visibility, repo_id = data.get('private'), data.get('visibility'), data.get('id')
    except (ValueError, AttributeError):
        return 'GitHub repository lookup gave no JSON object'
    if private is not True or visibility != 'private':
        return 'GitHub repository is not private'
    if type(repo_id) is not int or repo_id < 1:
        return 'GitHub repository lookup gave no numeric ID'
    return repo_id


def check_private(url, visibility):
    result = visibility(url)
    if isinstance(result, str):
        raise Refused(result)
    if type(result) is not int or result < 1:
        raise Refused('GitHub repository lookup gave no numeric ID')
    return result


@contextmanager
def managed_repo(repo, repo_id, marker_name):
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
            stored = json.load(stream)
        except ValueError:
            raise Refused('invalid history sync marker') from None
        if stored != expected:
            raise Refused('work directory mode or GitHub repository ID changed')
        top, git_dir = git(repo, 'rev-parse', '--show-toplevel', '--absolute-git-dir').splitlines()
        if Path(top).resolve() != repo.resolve() or Path(git_dir).resolve() != metadata.resolve():
            raise Refused('work directory Git metadata points to another checkout')
        yield


def export_files(tree):
    paths = []
    for folder in ('history', 'state'):
        root = tree / folder
        if root.is_symlink() or (root.exists() and not root.is_dir()):
            raise Refused('invalid history or state directory')
        for path in sorted(root.rglob('*')):
            if path.is_symlink():
                raise Refused('history or state contains a symlink')
            if path.is_file():
                paths.append(path)
    return paths


def safe_state_text(value):
    if isinstance(value, dict):
        return all(not key.startswith('_note') and history.valid_text(key) and safe_state_text(item)
                   for key, item in value.items())
    if isinstance(value, list):
        return all(map(safe_state_text, value))
    return not isinstance(value, str) or history.valid_text(value)


def scan_tree(tree):
    counts = Counter()
    invalid_history = False
    invalid_state = False
    for path in export_files(tree):
        relative = path.relative_to(tree)
        contents = path.read_text(encoding='utf-8', errors='replace')
        counts.update(name for name, _ in history.scan(str(relative)))
        counts.update(name for name, _ in history.scan_file(contents))
        if relative.parts[0] == 'history':
            try:
                for item in history.day_records(contents):
                    if not history.safe_record_fields(item):
                        invalid_history = True
            except ValueError:
                invalid_history = True
        else:
            try:
                if not safe_state_text(json.loads(contents, parse_constant=invalid_constant)):
                    invalid_state = True
            except ValueError:
                invalid_state = True
    print('redaction scan: %d matches' % sum(counts.values()))
    for name, count in sorted(counts.items()):
        print('redaction scan class %s: %d' % (name, count))
    if counts:
        raise Refused('export privacy scan failed')
    if invalid_state:
        raise Refused('invalid text or JSON in exported state')
    if invalid_history:
        raise Refused('unsupported history record schema; use a fresh export target')


def summary(per_day, skipped):
    for day, (count, size) in sorted(per_day.items()):
        print('%s records=%d bytes=%d' % (day, count, size))
    if skipped:
        print('records skipped (day file full): %d' % skipped)


def sync(cfg, now, out=None, visibility=github_visibility, gate_config=None, home=None):
    """One run; the exit code. `out`: a dry run into that local repository."""
    if cfg.get('enabled') is not True and out is None:
        print('history sync is off')
        return 0
    days = window(now, cfg['days'])
    branch = cfg['branch']
    env = dict(os.environ, GIT_TERMINAL_PROMPT='0')
    try:
        expected_id = cfg.get('repository_id')
        if cfg.get('enabled') is True and (type(expected_id) is not int or expected_id < 1):
            raise Refused('history_sync.repository_id must be a positive integer when enabled')
        repo = Path(out) if out is not None else Path(cfg['work_dir']) / 'repo'
        url = cfg.get('repository') if out is None else None
        if out is None and check_private(url, visibility) != expected_id:
            raise Refused('GitHub repository ID does not match history_sync.repository_id')
        with managed_repo(repo, expected_id if out is None else None, cfg.get('work_marker', WORK_MARKER)):
            if out is None:
                if 'origin' in git(repo, 'remote').splitlines():
                    git(repo, 'remote', 'set-url', 'origin', url)
                else:
                    git(repo, 'remote', 'add', 'origin', url)
                git(repo, *NETWORK, 'fetch', '--quiet', '--prune', 'origin', env=env)
                reset(repo, branch, 'refs/remotes/origin/' + branch)
            else:
                reset(repo, branch, 'refs/heads/' + branch)
            export_files(repo)
            records, roots = collect(cfg, days, gate_config, refresh=out is None)
            copies, state_skipped = (state_copies(cfg, roots, home or site().REAL_HOME, now, gate_config)
                                     if 'state' in cfg['include'] else ({}, []))
            if state_skipped:
                for reason in state_skipped:
                    print('state file skipped: ' + reason, file=sys.stderr)
                raise Refused('one or more configured state files could not be copied')
            try:
                per_day, skipped = write_tree(repo, records, copies)
            except (AttributeError, KeyError, TypeError, ValueError):
                raise Refused('invalid or unsupported history record schema') from None
            summary(per_day, skipped)
            scan_tree(repo)
            changed = commit(repo, days)
            if out is not None:
                return 0
            if not changed:
                print('history sync: no change')
                return 0
            if check_private(url, visibility) != expected_id:
                raise Refused('GitHub repository ID changed before push')
            git(repo, *NETWORK, 'push', '--quiet', '--', url, 'HEAD:refs/heads/' + branch, env=env)
            print('history sync: pushed %s..%s' % (days[0], days[-1]))
            return 0
    except Refused as error:
        print('history sync refused: ' + str(error), file=sys.stderr)
        return REFUSED
    except (OSError, subprocess.SubprocessError) as error:
        status = getattr(error, 'returncode', getattr(error, 'errno', None))
        print('history sync failed: %s (%s)' % (type(error).__name__, status), file=sys.stderr)
        return 1


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('command', choices=['run'])
    parser.add_argument('--now', help='the time of the run (ISO); default: now')
    parser.add_argument('--dry-run', action='store_true', help='write into --out only: no destination remote or source fetch')
    parser.add_argument('--out', help='the local Git repository of a dry run')
    args = parser.parse_args(argv)
    if args.dry_run != bool(args.out):
        parser.error('--dry-run and --out go together')
    try:
        cfg = settings()
    except (KeyError, ValueError) as error:
        print(str(error), file=sys.stderr)
        return 2
    os.environ['HOME'] = gate_home()      # git and gh inherit it
    now = datetime.fromisoformat(args.now.replace('Z', '+00:00')) if args.now else datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    return sync(cfg, now, args.out)


if __name__ == '__main__':
    sys.exit(main())
