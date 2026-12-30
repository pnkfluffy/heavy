"""Remove idle generated router and observer releases only when their source commit is available.

Each store (STORES) has its own writer lock and pointers: deploy.py moves current and previous to releases/<commit>
under deploy.lock, and observers-current to observer-releases/<commit> under observers.lock. Every release carries
the marker the deploy wrote with its commit and content hash.

Rule is the router_releases rule of config/routing.json (protected_commits may be absent). Remote is the JSON that
cleanup.py sends on stdin when it runs this file on another host."""
import json, os, re, shutil, subprocess, sys, time
from collections.abc import Iterable
from typing import Callable, NamedTuple, Optional, TypedDict, Union, cast

import locks
import release_lease
from remote.cleanup_pass import same_entry
from remote import cr_remote

contains_mount = cast("Callable[[str], bool]", cr_remote.contains_mount)
copy_has_process = cast("Callable[[str], bool]", cr_remote.copy_has_process)


class Store(NamedTuple):
    """A release store: its folder, the writer lock and pointers deploy.py moves, and the marker and its digest key."""
    folder: str
    writer: str
    pointers: tuple[str, ...]
    marker: str
    digest: str


Rule = TypedDict('Rule', {'keep': int, 'min_age_h': float, 'protected_commits': list[str]})
Remote = TypedDict('Remote', {'rule': Rule, 'dry': bool, 'verified_commits': list[str], 'kind': str})
STORES = {
    'router-releases': Store('releases', 'deploy', ('current', 'previous'), 'DEPLOY.json', 'live_hash'),
    'observer-releases': Store('observer-releases', 'observers', ('observers-current',), 'OBSERVER.json', 'tree_hash'),
}


def release_pointer(base: str, name: str, store: Store) -> str:
    path = os.path.join(base, name)
    if not os.path.islink(path):
        raise ValueError('missing release pointer: ' + name)
    target = os.path.realpath(path)
    parent, commit = os.path.split(target)
    if (parent != os.path.join(base, store.folder) or not re.fullmatch('[0-9a-f]{40}', commit)
            or not os.path.isdir(target)):
        raise ValueError('unsafe release pointer: ' + name)
    return commit


def eligible(path: str, commit: str, cutoff: float, store: Store = STORES['router-releases']) -> bool:
    """Do not move altered layouts, evidence, fresh files, links that leave the release, or mounted trees.

    A relative link that resolves inside the release (a link the commit tracks) goes with it: rmtree unlinks links
    and never follows them."""
    marker = os.path.join(path, store.marker)
    if os.path.islink(path) or contains_mount(path):
        return False
    try:
        with os.fdopen(os.open(marker, os.O_RDONLY | os.O_NOFOLLOW)) as stream:
            record = cast("dict[str, str]", json.load(stream))
        if record.get('commit') != commit or not re.fullmatch('[0-9a-f]{64}', record.get(store.digest, '')):
            return False
        for root, dirs, files in os.walk(path, followlinks=False):
            if {'KEEP', 'results', 'proofs', '.git'} & set(dirs):
                return False
            for entry in [root] + [os.path.join(root, n) for n in dirs + files]:
                if os.path.islink(entry):
                    # deploy.py installs this one runtime link in every release. rmtree unlinks it;
                    # it must never traverse or remove the shared cache itself.
                    cache = os.path.normpath(os.path.join(path, '../../../compute-router/toolchain/cache'))
                    target = os.readlink(entry)
                    inside = not os.path.isabs(target) and os.path.realpath(entry).startswith(path + os.sep)
                    if not inside and (os.path.relpath(entry, path) != 'router/toolchain/cache' or target != cache):
                        return False
                elif os.lstat(entry).st_mtime > cutoff:
                    return False
        return True
    except (OSError, ValueError, TypeError, AttributeError):
        return False


def known_commits(repo: str) -> list[str]:
    return subprocess.run(['git', '-C', repo, 'rev-list', '--all'], capture_output=True, text=True, check=True,
                          timeout=60).stdout.splitlines()


def stale_start(link: str) -> float:
    """The newest start of a process of this user that runs a file through link and started before link last moved,
    else 0. Such a process may still run the release that was current then: deploy.py does not restart keyed
    observers, and node resolves its main module to the real release path, so no process check sees it. A command
    matches on the last two parts of link, so a resolved and an unresolved home path both count."""
    rows = subprocess.run(['ps', '-ww', '-u', str(os.getuid()), '-o', 'lstart=', '-o', 'args='], capture_output=True,
                          text=True, check=True, timeout=30, env=dict(os.environ, LC_ALL='C')).stdout.splitlines()
    starts = [time.mktime(time.strptime(' '.join(row.split()[:5]), '%a %b %d %H:%M:%S %Y'))
              for row in rows if '/%s/%s/' % tuple(link.split('/')[-2:]) in row]
    return max([start for start in starts if start < os.lstat(link).st_mtime - 2], default=0)


def protect(base: str, store: Store, rule: Rule, entries: 'list[os.DirEntry[str]]') -> set[str]:
    """The pointer targets, the evidence pins, the newest rule['keep'] entries, and each release whose folder mtime
    (the time the deploy wrote its marker) is not after the newest stale_start() of the first pointer. A pin that is
    not a string raises TypeError."""
    pins = rule.get('protected_commits', [])
    pin_file = os.path.join(base, 'release-evidence.json')
    if os.path.lexists(pin_file):
        with os.fdopen(os.open(pin_file, os.O_RDONLY | os.O_NOFOLLOW)) as stream:
            pins = pins + cast("list[str]", json.load(stream))
    if not isinstance(cast(object, pins), list) or not all(re.fullmatch('[0-9a-f]{40}', p) for p in pins):
        raise ValueError('invalid evidence pins')
    since = stale_start(os.path.join(base, store.pointers[0]))
    return ({release_pointer(base, n, store) for n in store.pointers} | set(pins)
            | {e.name for e in entries[:max(2, int(rule['keep']))]}
            | {e.name for e in entries if e.stat(follow_symlinks=False).st_mtime <= since + 2})


def retire(entry: 'os.DirEntry[str]', store: Store, cutoff: float, dry: bool, available: Callable[[str], bool]
           ) -> Union[str, dict[str, object]]:
    """The deleted row of one unprotected release, or the reason it stays."""
    if not eligible(entry.path, entry.name, cutoff, store):
        return 'fresh, unknown or contains evidence'
    if not available(entry.name):
        return 'source commit absent from router repo'
    identity = entry.stat(follow_symlinks=False)
    if copy_has_process(entry.path):
        return 'process or failed use check'
    scan = subprocess.run(['du', '-xsk', entry.path], capture_output=True, text=True, check=True, timeout=300)
    if not dry and (not same_entry(identity, os.lstat(entry.path))
                    or not eligible(entry.path, entry.name, cutoff, store) or copy_has_process(entry.path)):
        return 'changed during check'
    with release_lease.exclusive(entry.path):
        if not dry:
            shutil.rmtree(entry.path)
    return {'commit': entry.name, 'bytes': int(scan.stdout.split()[0]) * 1024, 'source_commit_verified': True}


def clean_releases(base: str, repo: str, rule: Rule, dry: bool = False, now: Optional[float] = None,
                   verified_commits: Optional[Iterable[str]] = None, kind: str = 'router-releases'
                   ) -> dict[str, object]:
    store, deleted, kept = STORES[kind], cast('list[dict[str, object]]', []), cast('list[dict[str, str]]', [])
    errors: list[str] = []
    out: dict[str, object] = {'kind': kind, 'dry': dry, 'deleted': deleted, 'kept': kept, 'errors': errors}
    folder = os.path.join(base, store.folder)
    if os.path.islink(base) or os.path.islink(folder) or not os.path.isdir(folder):
        return dict(out, skipped='release store absent or linked')
    base = os.path.realpath(base)  # Darwin's /var and /tmp parents are system links.
    disk = os.statvfs(base)
    out['free_bytes_before'] = disk.f_bavail * disk.f_frsize
    verified = None if verified_commits is None else set(verified_commits)

    def available(commit: str) -> bool:
        return commit in verified if verified is not None else not subprocess.run(
            ['git', '-C', repo, 'cat-file', '-e', commit + '^{commit}'], capture_output=True, timeout=30).returncode
    try:
        cutoff = (time.time() if now is None else now) - max(24.0, float(rule['min_age_h'])) * 3600
        # The writer holds this same inode through pointer switches. Never wait on it.
        with locks.attempt(os.path.join(base, store.writer + '.lock')) as lock:
            if lock is None:
                return dict(out, skipped=store.writer + ' writer active')
            entries = [e for e in os.scandir(os.path.join(base, store.folder))
                       if re.fullmatch('[0-9a-f]{40}', e.name) and e.is_dir(follow_symlinks=False)]
            entries.sort(key=lambda e: e.stat(follow_symlinks=False).st_mtime, reverse=True)
            protected = protect(base, store, rule, entries)
            out['protected'] = sorted(protected)
            for entry in (e for e in entries if e.name not in protected):
                try:
                    row = retire(entry, store, cutoff, dry, available)
                except BlockingIOError:
                    row = 'release in use by a live process'
                except (OSError, ValueError, subprocess.SubprocessError) as error:
                    errors.append(str(error))
                    continue
                if isinstance(row, dict):
                    deleted.append(row)
                else:
                    kept.append({'commit': entry.name, 'reason': row})
    except (OSError, ValueError, KeyError, TypeError) as error:
        errors.append(str(error))
    disk = os.statvfs(base)
    out['free_bytes_after'] = disk.f_bavail * disk.f_frsize
    return out


if __name__ == '__main__':
    from remote.heavy_home import heavy_home
    base = os.path.join(heavy_home(), '.local/share/compute-router-repo')
    print(json.dumps(clean_releases(base, os.path.join(base, 'src'), **cast(Remote, json.load(sys.stdin)))))
