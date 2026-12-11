"""Remove idle generated router releases only when their source commit is available."""
import fcntl
import json
import os
import re
import shutil
import subprocess
import sys
import time

import release_lease
from remote.cr_remote import contains_mount, copy_has_process
from remote.heavy_home import heavy_home


def release_pointer(base, name):
    path = os.path.join(base, name)
    if not os.path.islink(path):
        raise ValueError('missing release pointer: ' + name)
    target = os.path.realpath(path)
    parent, commit = os.path.split(target)
    if parent != os.path.join(base, 'releases') or not re.fullmatch('[0-9a-f]{40}', commit) or not os.path.isdir(target):
        raise ValueError('unsafe release pointer: ' + name)
    return commit


def eligible(path, commit, cutoff):
    """Do not move altered layouts, evidence, fresh files, links that leave the release, or mounted trees.

    A relative link that resolves inside the release (a link the commit tracks) goes with it: rmtree unlinks links
    and never follows them."""
    marker = os.path.join(path, 'DEPLOY.json')
    if os.path.islink(path) or os.path.islink(marker) or contains_mount(path):
        return False
    try:
        with open(marker) as stream:
            record = json.load(stream)
        if record.get('commit') != commit or not re.fullmatch('[0-9a-f]{64}', record.get('live_hash', '')):
            return False
        for root, dirs, files in os.walk(path, followlinks=False):
            if {'KEEP', 'results', 'proofs', '.git'} & set(dirs):
                return False
            for entry in [root] + [os.path.join(root, n) for n in dirs + files]:
                if os.path.islink(entry):
                    # deploy.py installs this one runtime link in every release. rmtree unlinks it;
                    # it must never traverse or remove the shared cache itself.
                    cache = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(path))),
                                         'compute-router', 'toolchain', 'cache')
                    target = os.readlink(entry)
                    inside = not os.path.isabs(target) and os.path.realpath(entry).startswith(path + os.sep)
                    if not inside and (os.path.relpath(entry, path) != 'router/toolchain/cache' or target != cache):
                        return False
                elif os.lstat(entry).st_mtime > cutoff:
                    return False
        return True
    except (OSError, ValueError, TypeError, AttributeError):
        return False


def known_commits(repo):
    result = subprocess.run(['git', '-C', repo, 'rev-list', '--all'], capture_output=True, text=True,
                            check=True, timeout=60)
    return result.stdout.splitlines()


def clean_releases(base, repo, rule, dry=False, now=None, verified_commits=None):
    out = {'kind': 'router-releases', 'dry': dry, 'deleted': [], 'kept': [], 'errors': []}
    base = os.path.abspath(base)
    if (os.path.islink(base) or os.path.islink(os.path.join(base, 'releases'))
            or not os.path.isdir(os.path.join(base, 'releases'))):
        return dict(out, skipped='release store absent or linked')
    base = os.path.realpath(base)  # Darwin's /var and /tmp parents are system links.
    disk = os.statvfs(base)
    out['free_bytes_before'] = disk.f_bavail * disk.f_frsize
    try:
        keep = max(2, int(rule['keep']))
        age = max(24.0, float(rule['min_age_h']))
        cutoff = (time.time() if now is None else now) - age * 3600
        # The deploy writer holds this same inode through pointer switches. Never wait on it.
        with open(os.path.join(base, 'deploy.lock'), 'a') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return dict(out, skipped='deploy writer active')
            protected = {release_pointer(base, n) for n in ('current', 'previous')}
            pins = rule.get('protected_commits', [])
            pin_file = os.path.join(base, 'release-evidence.json')
            if os.path.lexists(pin_file):
                if os.path.islink(pin_file):
                    raise ValueError('linked evidence pins')
                with open(pin_file) as stream:
                    pins = pins + json.load(stream)
            if not isinstance(pins, list) or any(not isinstance(p, str) or not re.fullmatch('[0-9a-f]{40}', p) for p in pins):
                raise ValueError('invalid evidence pins')
            protected.update(pins)
            if verified_commits is not None:
                verified_commits = set(verified_commits)
            entries = [e for e in os.scandir(os.path.join(base, 'releases'))
                       if re.fullmatch('[0-9a-f]{40}', e.name) and e.is_dir(follow_symlinks=False)]
            entries.sort(key=lambda e: e.stat(follow_symlinks=False).st_mtime, reverse=True)
            protected.update(e.name for e in entries[:keep])
            out['protected'] = sorted(protected)
            for entry in entries:
                if entry.name in protected:
                    continue
                if not eligible(entry.path, entry.name, cutoff):
                    out['kept'].append({'commit': entry.name, 'reason': 'fresh, unknown or contains evidence'})
                    continue
                try:
                    if verified_commits is None:
                        available = subprocess.run(['git', '-C', repo, 'cat-file', '-e', entry.name + '^{commit}'],
                                                   capture_output=True, timeout=30).returncode == 0
                    else:
                        available = entry.name in verified_commits
                    if not available:
                        out['kept'].append({'commit': entry.name, 'reason': 'source commit absent from router repo'})
                        continue
                    identity = entry.stat(follow_symlinks=False)
                    if copy_has_process(entry.path):
                        out['kept'].append({'commit': entry.name, 'reason': 'process or failed use check'})
                        continue
                    scan = subprocess.run(['du', '-xsk', entry.path], capture_output=True, text=True,
                                          check=True, timeout=300)
                    size = int(scan.stdout.split()[0]) * 1024
                    if not dry:
                        current = os.lstat(entry.path)
                        if ((identity.st_dev, identity.st_ino, identity.st_mtime_ns) !=
                                (current.st_dev, current.st_ino, current.st_mtime_ns)
                                or not eligible(entry.path, entry.name, cutoff) or copy_has_process(entry.path)):
                            out['kept'].append({'commit': entry.name, 'reason': 'changed during check'})
                            continue
                    with release_lease.exclusive(entry.path):
                        if not dry:
                            shutil.rmtree(entry.path)
                    out['deleted'].append({'commit': entry.name, 'bytes': size, 'source_commit_verified': True})
                except BlockingIOError:
                    out['kept'].append({'commit': entry.name, 'reason': 'release in use by a live process'})
                except (OSError, ValueError, subprocess.SubprocessError) as error:
                    out['errors'].append(str(error))
    except (OSError, ValueError, KeyError, TypeError) as error:
        out['errors'].append(str(error))
    disk = os.statvfs(base)
    out['free_bytes_after'] = disk.f_bavail * disk.f_frsize
    return out


if __name__ == '__main__':
    home = heavy_home()
    req = json.load(sys.stdin)
    base = os.path.join(home, '.local/share/compute-router-repo')
    print(json.dumps(clean_releases(base, os.path.join(base, 'src'), req['rule'], req.get('dry', False),
                                    verified_commits=req.get('verified_commits'))))
