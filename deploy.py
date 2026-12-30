#!/usr/bin/python3
"""Deploy compute router releases through one shared release pointer.

A release is BASE/releases/<commit>. BASE/current points to the live release.
Every managed live file is an absolute symlink to BASE/current/<section>/<path>.
BASE/enrolled-sections.json names the linked sections (default: router, config).

usage:
  deploy.py --status                     show enrollment and drift (read-only)
  deploy.py --enroll [--commit C]        first enrollment of the live paths
  deploy.py --enroll --dry-run           check and build in a temp folder only
  deploy.py [--commit C]                 switch to a main commit with green ci-cd/batch
  deploy.py --dry-run --baseline C       check a commit before enrollment
  deploy.py --rollback [COMMIT]          switch back to an existing release
  deploy.py --adopt FILE...              copy changed live files into the repo
  deploy.py --unenroll                   replace links by regular files (--unenroll-section NAME: one section)
  deploy.py --undo-enroll BACKUP         restore files from an enrollment backup
  deploy.py --enroll-section NAME [--dry-run]   link another section into current
  deploy.py --undo-enroll-section NAME BACKUP  restore a section from backup
  deploy.py --hosts H[,H] [--commit C]   deploy here, then the same release on hosts H
  deploy.py --sync-hosts H[,H] [--dry-run] sync this host's release to hosts H
  deploy.py --status --hosts H[,H]       also show the current release of hosts H
  deploy.py --publish-current           retry the GitHub main push of the live release (--plugs: rerun its plug step)
  deploy.py --only-observers [--commit C]  put a green main commit in BASE/observers-current and restart the
                                         observer units (Factory, watchers); current and deploy.lock stay untouched
  Hosts are set in config/system.json (primary, hosts with deploy true). --hosts and --sync-hosts stop before any
  switch when a host cannot be read.
  A failure on any host puts every node back on the commit it ran before; the error names a node it could not.

Observers only read, so they deploy on their own pointer, BASE/observers-current -> observer-releases/<commit>.
A unit is an observer when its ExecStart runs from observers-current. Link it
to BASE/observers-current/systemd/<unit>.

exit codes: 0 ok, 1 error, 3 not enrolled (--status), 4 drift (--status), 5 shim refresh failed
"""
import argparse, collections, contextlib, datetime, fcntl, hashlib, importlib.util, json, os, re
import shlex, shutil, socket, subprocess, sys, tempfile, time, urllib.request, uuid
from pathlib import Path, PurePosixPath

REPO = Path(__file__).resolve().parent
sys.path.insert(0, str(REPO / 'router'))

def load_module(name, rel):
    spec = importlib.util.spec_from_file_location(name, REPO / rel)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


SITE = load_module('deploy_site_config', 'router/site_config.py')
HOME = Path(SITE.REAL_HOME)
SYSTEM = load_module('deploy_system_config', 'router/system_config.py')
GATE_STATUS = load_module('deploy_gate_status', 'router/gate_status.py')
PLUGS = load_module('deploy_plugs', 'plugs/install.py')
FLEET = load_module('deploy_fleet', 'deploy_fleet.py')
DeployError, ShimRefreshError, BASE_REL, ssh_argv = FLEET.DeployError, FLEET.ShimRefreshError, FLEET.BASE_REL, FLEET.ssh_argv
RECORDS = load_module('deploy_records', 'deploy_records.py')
SURFACE = load_module('deploy_admission_surface', 'router/admission_surface.py')
TRASH = HOME / '.local/share/Trash/files'
BASE = Path(os.environ['COMPUTE_DEPLOY_BASE']) if os.environ.get('COMPUTE_DEPLOY_BASE') else REPO.parent
SECTIONS = {
    'router': HOME / '.local/share/compute-router',
    'config': HOME / '.config/compute',
    # the shared CI engine (pipeline/). Opt-in (--enroll-section pipeline); code only, its state
    # lives in ~/.local/state/ci-pipeline/<project> (site setting pipeline.state_root).
    'pipeline': HOME / '.local/share/ci-pipeline',
}
OLD_SECTIONS = ('watcher', 'actions-agent')
DEFAULT_ENROLLED = ('router', 'config')
EXCLUDE = {name: tuple(files) for name, files in SITE.get('deploy.exclude').items()}
HOSTS_FILE = REPO / 'config/system.json'
CANONICAL_ORIGIN = SITE.get('deploy.origin')
GATE_CONTEXT = 'ci-cd/gate'
BATCH_CONTEXT = 'ci-cd/batch'
DASHBOARD_UNIT = 'ci-factory-dashboard.service'
OBSERVERS = 'observers-current'
OBSERVER_RELEASES = 'observer-releases'
OBSERVER_MARK = 'compute-router-repo/' + OBSERVERS + '/'
# A unit that reads its keys from a runtime file at start loses them on a plain restart.
KEYED = re.compile(r'^EnvironmentFile=-%t/', re.M)
# The live CIQ release of this host (its client is the one heavy imports); the pair check reads its ciq.py.
CIQ_CURRENT = Path(os.environ.get('CIQ_DIR') or HOME / '.local/share/ciq') / 'current' / 'ciq.py'
RETIREMENTS = 'notes/deploy-retirements.json'

def enrolled_file(base=None):
    return (base or BASE) / 'enrolled-sections.json'

def enrolled(base=None):
    path = enrolled_file(base)
    try:
        names = json.loads(path.read_text())
    except FileNotFoundError:
        return list(DEFAULT_ENROLLED)
    except (OSError, ValueError) as error:
        raise DeployError('cannot read ' + str(path) + ': ' + describe(error))
    for name in OLD_SECTIONS:
        if isinstance(names, list) and name in names:
            raise DeployError('section ' + name + ' is no longer deployed; first run ' + str((base or BASE) / 'current/deploy.py')
                              + ' --unenroll-section ' + name)
    if not isinstance(names, list) or any((len(set(names)) != len(names),
                                           not set(DEFAULT_ENROLLED).issubset(names), not set(names).issubset(SECTIONS))):
        raise DeployError('invalid ' + str(path) + ': ' + json.dumps(names))
    return [name for name in SECTIONS if name in names]

def write_enrolled(names):
    names = [name for name in SECTIONS if name in names]
    path = enrolled_file()
    temp = side_path(path, 'new')
    temp.write_text(json.dumps(names) + '\n')
    os.replace(temp, path)

def live_sections(base=None):
    """LIVE: the live folder of each enrolled section."""
    return {name: SECTIONS[name] for name in enrolled(base)}

def describe(error):
    if isinstance(error, DeployError):
        return str(error)
    return type(error).__name__ + (': ' + str(error) if str(error) else '')

def git(*args):
    return subprocess.check_output(['git', '-C', str(REPO), *args], text=True).strip()

def resolve(ref):
    return git('rev-parse', '--verify', ref + '^{commit}')

def is_commit(value):
    return bool(re.fullmatch('[0-9a-f]{40}', value))

def files(tree, runtime_links=None, sections=None):
    runtime_links = runtime_links or {}
    for rel, target in runtime_links.items():
        link = tree / rel
        if not link.is_symlink() or os.readlink(link) != str(target):
            raise DeployError('invalid release runtime link: ' + str(rel))
    result = []
    for folder in (enrolled() if sections is None else sections):
        excluded = {Path(folder) / name for name in EXCLUDE.get(folder, ())}
        entries = list((tree / folder).rglob('*'))
        if any(path.is_symlink() and path.relative_to(tree) not in runtime_links for path in entries):
            raise DeployError('release contains a symlink in ' + folder)
        # bytecode caches are not release files (git ignores them; python on a host can write them)
        selected = [path.relative_to(tree) for path in entries
                    if not path.is_symlink() and path.is_file() and path.relative_to(tree) not in excluded
                    and '__pycache__' not in path.relative_to(tree).parts and path.suffix != '.pyc']
        if not selected:
            raise DeployError('release has no files in ' + folder)
        result.extend(selected)
    return sorted(result)

def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def manifest(tree, runtime_links=None, sections=None):
    """Managed files of the enrolled sections (or of the named sections) with their hashes."""
    return {str(rel): sha(tree / rel) for rel in files(tree, runtime_links, sections)}

def retirement_entries(tree):
    try:
        return PLUGS.retirement_entries(tree, RETIREMENTS, (*SECTIONS, *OLD_SECTIONS))
    except ValueError as error:
        raise DeployError(str(error)) from error

def sections_hash(tree, runtime_links, sections):
    """The live hash of a release from before seal 2: the managed files of those sections and the retirement lists."""
    contents = manifest(tree, runtime_links, sections)
    raw, _ = retirement_entries(tree)
    if raw:
        contents[RETIREMENTS] = hashlib.sha256(raw).hexdigest()
    return digest(contents)

def release_hash(tree, runtime_links=None):
    """The live hash of seal 2: every source file of the tree, whose sections and retirement lists must be valid.
    The tested tree, the tree a controller ships and the release built from it have the same one."""
    files(tree, runtime_links, list(SECTIONS))
    retirement_entries(tree)
    return RECORDS.source_hash(tree, runtime_links)

def live_path(rel, live=None):
    rel = Path(rel)
    return (live or live_sections())[rel.parts[0]].joinpath(*rel.parts[1:])

def anchor(rel, base=None):
    return (base or BASE) / 'current' / rel

def side_path(path, tag):
    return path.with_name('.' + path.name + '.' + tag)

def live_hashes(paths, live=None):
    result = {}
    for key in paths:
        path = live_path(key, live)
        if not path.is_file():
            raise DeployError('missing live file: ' + str(path))
        result[key] = sha(path)
    return result

def verify_live(tree, live=None, runtime_links=None):
    expected = manifest(tree, runtime_links)
    actual = live_hashes(expected, live)
    mismatch = sorted(key for key in expected if expected[key] != actual[key])
    if mismatch:
        raise DeployError('live differs from baseline: ' + ', '.join(mismatch))
    return expected

def verify_anchors(tree, base=None, live=None, runtime_links=None):
    for rel in files(tree, runtime_links):
        path = live_path(rel, live)
        if not path.is_symlink() and path.is_file():
            raise DeployError('live path is not enrolled (replaced by a regular file; see --adopt): ' + str(path))
        if not path.is_symlink() or os.readlink(path) != str(anchor(rel, base)):
            raise DeployError('live path is not enrolled in the shared release pointer: ' + str(path))

def release_links():
    return {Path('router/toolchain/cache'): SECTIONS['router'] / 'toolchain/cache'}

def archive(commit, dest):
    dest.mkdir(mode=0o700)
    producer = subprocess.Popen(['git', '-C', str(REPO), 'archive', commit], stdout=subprocess.PIPE)
    try:
        subprocess.run(['/usr/bin/tar', '-xf', '-', '-C', str(dest)], stdin=producer.stdout, check=True)
    finally:
        producer.stdout.close()
    if producer.wait() != 0:
        raise DeployError('git archive failed')

digest = RECORDS.digest

def read_pointer(name, base=None):
    link = (base or BASE) / name
    if not link.is_symlink():
        return None
    value = os.readlink(link)
    if any((not value.startswith('releases/'), '/' in value[len('releases/'):])):
        raise DeployError('invalid ' + name + ' release pointer')
    commit = value[len('releases/'):]
    if not is_commit(commit):
        raise DeployError('invalid ' + name + ' release commit')
    return commit

def current_commit(base=None):
    return read_pointer('current', base)

def previous_commit(base=None):
    return read_pointer('previous', base)

def set_pointer(name, commit, folder='releases'):
    path = BASE / name
    if commit is None:
        if os.path.lexists(path):
            os.unlink(path)
        return
    temp = BASE / (name + '.new.' + str(os.getpid()))
    if os.path.lexists(temp):
        os.unlink(temp)
    os.symlink(folder + '/' + commit, temp)
    os.replace(temp, path)

@contextlib.contextmanager
def writer_lock(name='deploy.lock', *, dry_run=False):
    BASE.mkdir(mode=0o700, exist_ok=True)
    with open(BASE / name, 'a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise DeployError('another deployment holds the writer lock ' + name)
        try:
            journal = RECORDS.read(journal_file()) if name == 'deploy.lock' else None
        except ValueError as error:
            raise DeployError('unreadable switch journal: ' + describe(error))
        if journal is not None:
            if dry_run:
                raise DeployError('unfinished switch requires recovery before a dry run')
            left = undo_switch(journal)
            print('deploy: the switch to %s did not finish; this host is back on %s%s' % (
                journal['commit'], journal['previous'], ', but NOT its units (' + left + ')' if left else ''), file=sys.stderr)
        yield

def scratch():
    temp_root = os.environ.get('TMPDIR')
    if not temp_root or not Path(temp_root).is_dir():
        raise DeployError('TMPDIR must name this job’s scratch directory')
    return Path(tempfile.mkdtemp(prefix='compute-deploy-', dir=temp_root))

def read_metadata(release, name='DEPLOY.json'):
    try:
        return json.loads((release / name).read_text())
    except (OSError, ValueError):
        return None

def metadata_sections(release, commit, runtime_links=None):
    """Sections that DEPLOY.json of a release covers, or None when it does not match.

    DEPLOY.json names the sections covered by the hash (key "sections").
    A release from before that key covers router and config only. With the key "seal" the hash covers every
    source file and the seal covers the compiled bytecode; a release from before it keeps its sections hash.
    """
    metadata = read_metadata(release)
    if not isinstance(metadata, dict):
        return None
    sections = metadata.get('sections', list(DEFAULT_ENROLLED))
    if not isinstance(sections, list) or any(name not in (*SECTIONS, *OLD_SECTIONS) for name in sections):
        return None
    try:
        if 'seal' in metadata:
            expected = sealed_metadata(release, commit, runtime_links, sections, metadata['seal'])
        else:
            expected = {'commit': commit, 'live_hash': sections_hash(release, runtime_links, sections)}
            if 'sections' in metadata:
                expected['sections'] = sections
    except DeployError:
        return None
    return sections if metadata == expected else None

def sealed_metadata(release, commit, runtime_links=None, sections=None, like=None):
    return {'commit': commit, 'live_hash': release_hash(release, runtime_links),
            'sections': list(SECTIONS) if sections is None else sections, 'seal': RECORDS.seal(release, runtime_links, like)}

def build_release(commit, tree, releases):
    releases.mkdir(mode=0o700, parents=True, exist_ok=True)
    release = releases / commit
    runtime_links = release_links()
    full = release_hash(tree)
    if release.is_symlink():
        raise DeployError('release path is a symlink')
    if release.exists():
        if release_hash(release, runtime_links) != full:
            raise DeployError('existing release contents differ from commit')
        if metadata_sections(release, commit, runtime_links) is None:
            raise DeployError('existing release metadata differs from commit')
        if 'seal' not in read_metadata(release):
            # A release from before the seal: its sources equal the commit, so compile them again and seal it.
            RECORDS.compile_tree(release, release)
            RECORDS.write(release / 'DEPLOY.json', sealed_metadata(release, commit, runtime_links))
    else:
        staged = releases / ('.pending-' + uuid.uuid4().hex)
        shutil.copytree(tree, staged, symlinks=True, ignore=shutil.ignore_patterns(RECORDS.CACHE))
        if release_hash(staged) != full:
            raise DeployError('staged release differs from tested commit')
        RECORDS.compile_tree(staged, release)
        for rel, target in runtime_links.items():
            link = staged / rel
            link.parent.mkdir(parents=True, exist_ok=True)
            os.symlink(str(target), link)
        (staged / 'DEPLOY.json').write_text(json.dumps(sealed_metadata(staged, commit, runtime_links), sort_keys=True) + '\n')
        os.rename(staged, release)
    return release, manifest(tree)

def check_release(commit):
    """Verify a release against its DEPLOY.json; return its enrolled-section files."""
    release = BASE / 'releases' / commit
    if release.is_symlink() or not release.is_dir():
        raise DeployError('release not found: ' + str(release))
    runtime_links = release_links()
    covered = metadata_sections(release, commit, runtime_links)
    if covered is None:
        raise DeployError('release DEPLOY.json does not match its contents: ' + commit)
    missing = [name for name in enrolled() if name not in covered]
    if missing:
        raise DeployError('release ' + commit + ' was built before the tool verified section(s) '
                          + ', '.join(missing) + '; its DEPLOY.json does not cover them')
    return release, manifest(release, runtime_links)

def new_backup(section=None):
    stamp = datetime.datetime.utcnow().strftime('%Y%m%dT%H%M%SZ')
    for number in range(1, 100):
        path = BASE / ('enroll-backup-' + stamp + ('' if number == 1 else '-' + str(number))
                       + ('-' + section if section else ''))
        try:
            path.mkdir(mode=0o700)
            return path
        except FileExistsError:
            continue
    raise DeployError('cannot create a backup folder')

def back_up(rel, backup, expected, live=None):
    path = live_path(rel, live)
    saved = backup / rel
    saved.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    shutil.copy2(path, saved)
    if sha(saved) != expected or sha(path) != expected:
        raise DeployError('live file changed during enrollment: ' + str(rel))

def link_live(rel, expected, live=None):
    path = live_path(rel, live)
    target = anchor(rel)
    temp = side_path(path, 'deploy-link')
    if os.path.lexists(temp):
        if not temp.is_symlink():
            raise DeployError('unexpected file in the way: ' + str(temp))
        temp.unlink()
    os.symlink(str(target), temp)
    os.replace(temp, path)
    if os.readlink(path) != str(target) or sha(path) != expected:
        raise DeployError('enrolled link check failed: ' + str(path))

def check_new_paths(rels):
    for rel in rels:
        if os.path.lexists(live_path(rel)):
            raise DeployError('new managed path already exists: ' + rel)

def planned_retirements(tree, old_files, new_files):
    _, approved = retirement_entries(tree)
    removed = set(old_files) - set(new_files)
    unapproved = sorted(removed - approved)
    if unapproved:
        raise DeployError('managed file removal requires explicit approval: ' + ', '.join(unapproved))
    for rel in sorted(removed):
        if os.path.lexists(tree / rel):
            raise DeployError('retirement path still exists in candidate: ' + rel)
    return {rel: old_files[rel] for rel in sorted(removed)}

def verify_retirements(retired):
    for rel, expected in retired.items():
        path = live_path(rel)
        if (not path.is_symlink() or os.readlink(path) != str(anchor(rel))
                or not path.is_file() or sha(path) != expected):
            raise DeployError('retirement requires the original enrolled link: ' + rel)

def link_plan(candidate):
    """(add, relink) for the managed files of a release on a host that may not link them yet: the paths with no live
    entry, and the regular files whose bytes equal the release as {rel: (hash now, hash after the switch)}."""
    add, relink = [], {}
    for rel in sorted(candidate):
        path = live_path(rel)
        if path.is_symlink() and os.readlink(path) == str(anchor(rel)):
            continue
        if path.is_symlink() or (path.exists() and not path.is_file()):
            raise DeployError('live path in the way: ' + str(path))
        if not path.is_file():
            add.append(rel)
        elif sha(path) != candidate[rel]:
            raise DeployError('live file differs from the release: ' + str(path))
        else:
            relink[rel] = (candidate[rel], candidate[rel])
    return add, relink

def journal_file():
    return BASE / 'switch-journal.json'

def require_admission_pin(release, switched):
    """refuse RELEASE when a kit pins another admission surface; once switched, check the live files."""
    try:
        pin, rel = BASE / SURFACE.PIN_FILE.name, 'config/routing.json'
        if SURFACE.read_pin(pin) is None:
            return
        config = live_path(rel)
        config = release / rel if not switched and config.is_symlink() and os.readlink(config) == str(anchor(rel)) else config
        SURFACE.require_pin_allows(SURFACE.surface(release, config)['surface'], 'release ' + release.name, pin)
    except (OSError, ValueError, KeyError) as error:
        raise DeployError(describe(error)) from None

@contextlib.contextmanager
def switch_release(commit, previous, retired=None, extra=(), plugs=None, add=(), relink=None,
                   failed='switch failed; restored the previous release'):
    """Move this host from release `previous` to `commit` as one transaction: the journal, then the parked links
    (retired or extra), the pointers, the links to add, the regular files to relink, the caller's checks (the
    with body) and the plugs. undo_switch takes a failure back here; a process that dies leaves the
    journal, and the next writer takes it back (writer_lock). Yields the backup folder of the relinked files."""
    remove, relink = sorted(retired or extra), relink or {}
    if retired:
        verify_retirements(retired)
    require_admission_pin(BASE / 'releases' / commit, False)
    for rel in remove:
        if not live_path(rel).is_symlink() or os.readlink(live_path(rel)) != str(anchor(rel)):
            raise DeployError('managed path is not an enrolled link: ' + rel)
    check_new_paths(add)
    journal = {'commit': commit, 'previous': previous, 'old_previous': previous_commit(), 'remove': remove,
               'parked': str(new_backup('retired-paths')) if remove else None, 'add': list(add),
               'relink': sorted(relink), 'backup': str(new_backup()) if relink else None, 'units': None}
    try:
        RECORDS.write(journal_file(), journal)
        for rel in remove:
            saved = Path(journal['parked']) / rel
            saved.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            os.replace(live_path(rel), saved)
        if previous and previous != commit:
            set_pointer('previous', previous)
        set_pointer('current', commit)
        for rel in add:
            live_path(rel).parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            os.symlink(str(anchor(rel)), live_path(rel))  # exclusive: never replace owner files
        for rel in journal['relink']:
            back_up(rel, Path(journal['backup']), relink[rel][0])
            link_live(rel, relink[rel][1])
        yield journal['backup']
        require_admission_pin(BASE / 'releases' / commit, True)
        if retired:
            RECORDS.write(Path(journal['parked']) / 'DEPLOY.json', {'commit': commit, 'previous': previous, 'removed': [
                {'path': rel, 'sha256': value} for rel, value in retired.items()]})
        if plugs is not None:
            journal['units'] = RECORDS.pinned_release(HOME / '.config/systemd/user', previous)
            RECORDS.write(journal_file(), journal)
            activate_plugs(plugs)
        os.unlink(journal_file())
    except BaseException as error:
        try:
            left = undo_switch(journal)
        except BaseException as undo_error:
            raise DeployError('switch failed: ' + describe(error) + '; restore failed: ' + describe(undo_error)
                              + '; the next deploy.py run restores again') from error
        raise DeployError((failed + ', but NOT the units (' + left + ')' if left else failed) + ': ' + describe(error)) from error
    if retired:
        print('retirement receipt ' + str(Path(journal['parked']) / 'DEPLOY.json'))

def undo_switch(journal):
    """Put this host back on the release of before the switch that the journal describes: pointers, live links,
    and the units once the switch reached them (journal['units'] names the release they ran before). Each step
    reads the host, so it also finishes an undo that stopped half-way. A unit that cannot go back must not stop
    every later deploy: that is returned as text, not raised."""
    previous, parked = journal['previous'], Path(journal['parked'] or '')
    set_pointer('current', previous)
    set_pointer('previous', journal['old_previous'])
    for rel in journal['add']:
        if live_path(rel).is_symlink() and os.readlink(live_path(rel)) == str(anchor(rel)):
            os.unlink(live_path(rel))
    if journal['backup']:
        undo_links(Path(journal['backup']), journal['relink'])
    for rel in journal['remove']:
        if not os.path.lexists(live_path(rel)):
            if (parked / rel).is_symlink():
                os.replace(parked / rel, live_path(rel))
            else:
                os.symlink(str(anchor(rel)), live_path(rel))
    if journal['remove'] and (parked / 'DEPLOY.json').is_file():
        os.replace(parked / 'DEPLOY.json', parked / 'DEPLOY.failed.json')
    left = []
    if journal['units']:
        try:
            activate_plugs(BASE / 'releases' / journal['units'])  # 'none' is no folder: no plug
        except Exception as error:
            left.append(describe(error))
    if os.path.lexists(journal_file()):
        os.unlink(journal_file())
    return '; '.join(left)

def restore_file(rel, backup, live=None):
    path = live_path(rel, live)
    temp = side_path(path, 'deploy-restore')
    if os.path.lexists(temp):
        os.unlink(temp)
    shutil.copy2(backup / rel, temp)
    os.replace(temp, path)

def undo_links(backup, rels, live=None):
    restored = 0
    for rel in rels:
        path = live_path(rel, live)
        temp = side_path(path, 'deploy-link')
        if temp.is_symlink():
            temp.unlink()
        if path.is_symlink() and os.readlink(path) == str(anchor(rel)) and (backup / rel).is_file():
            restore_file(rel, backup, live)
            restored += 1
    return restored

def read_backup(backup):
    try:
        data = json.loads((backup / 'ENROLL.json').read_text())
        if not isinstance(data, dict) or not is_commit(data['commit']):
            raise ValueError
        return data
    except (OSError, ValueError, KeyError, TypeError):
        raise DeployError('not an enrollment backup: ' + str(backup))

def section_backups(name):
    return sorted(BASE.glob('enroll-backup-*-' + name))

def undo_enroll(backup):
    """Restore an enrollment from its backup; safe to interrupt and re-run."""
    backup = Path(backup)
    data = read_backup(backup)
    if 'section' in data:
        raise DeployError('this is the backup of section ' + str(data['section']) + '; use --undo-enroll-section '
                          + str(data['section']) + ' ' + str(backup))
    commit = data['commit']
    if os.path.lexists(BASE / 'current') and current_commit() != commit:
        raise DeployError('current points to another release; use --unenroll')
    live = live_sections()
    covered = data.get('sections', list(DEFAULT_ENROLLED))
    extra = [name for name in live if name not in covered]
    if extra and os.path.lexists(BASE / 'current'):
        raise DeployError('section(s) ' + ', '.join(extra) + ' enrolled after this backup; undo them first: '
                          + '; '.join(str(REPO / 'deploy.py') + ' --undo-enroll-section ' + name + ' '
                                      + str((section_backups(name) or ['BACKUP'])[-1]) for name in extra))
    rels = sorted(str(path.relative_to(backup)) for path in backup.rglob('*')
                  if path.is_file() and not path.is_symlink() and path.relative_to(backup).parts[0] in live)
    restored = undo_links(backup, rels, live)
    set_pointer('current', None)
    return restored

def old_tools():
    rsync = '/opt/homebrew/bin/rsync' if os.path.exists('/opt/homebrew/bin/rsync') else '/usr/bin/rsync'
    old = []
    for path, floor in (('git', (2, 40)), (rsync, (3, 1))):
        try:
            out = subprocess.run([path, '--version'], capture_output=True, text=True, timeout=30).stdout
        except (OSError, subprocess.TimeoutExpired):
            out = ''
        found = re.search(r'version (\d+)\.(\d+)', out or '')
        if not found or tuple(map(int, found.groups())) < floor:
            old.append('%s %s (needs %d.%d or later)' % (path, found.group(0) if found else 'not found', *floor))
    return old

def enroll(commit, dry_run):
    if os.path.lexists(BASE / 'current'):
        raise DeployError('already enrolled: ' + str(BASE / 'current') + ' exists')
    if old := old_tools():
        raise DeployError('enroll refuses old tools: ' + ', '.join(old))
    work = scratch()
    tree = work / 'candidate'
    archive(commit, tree)
    if not (tree / 'tests' / 'run.sh').is_file():
        raise DeployError('commit has no tests/run.sh; refusing to enroll')
    expected = manifest(tree)
    problems = []
    for rel in sorted(expected):
        path = live_path(rel)
        if path.is_symlink():
            problems.append(rel + ' (symlink)')
        elif not path.is_file():
            problems.append(rel + ' (missing)')
        elif sha(path) != expected[rel]:
            problems.append(rel + ' (differs)')
    if problems:
        raise DeployError('live differs from commit ' + commit + ': ' + ', '.join(problems))
    runtime_links = release_links()
    if dry_run:
        release, candidate = build_release(commit, tree, work / 'releases')
        for rel in sorted(candidate):
            print('would replace ' + str(live_path(rel)) + ' -> ' + str(anchor(rel)))
        print('would create ' + str(BASE / 'current') + ' -> releases/' + commit)
        print('dry run verified enrollment of ' + str(len(candidate)) + ' files at ' + commit)
        print('live hash ' + digest(candidate))
        return 0
    release, candidate = build_release(commit, tree, BASE / 'releases')
    backup = new_backup()
    (backup / 'ENROLL.json').write_text(json.dumps({'commit': commit, 'sections': enrolled()}, sort_keys=True) + '\n')
    set_pointer('current', commit)
    try:
        for rel in sorted(candidate):
            back_up(rel, backup, candidate[rel])
            link_live(rel, candidate[rel])
        verify_anchors(release, runtime_links=runtime_links)
        observed = digest(verify_live(release, runtime_links=runtime_links))
    except BaseException as error:
        try:
            restored = undo_enroll(backup)
        except BaseException as undo_error:
            raise DeployError('enroll failed: ' + describe(error) + '; undo failed: ' + describe(undo_error)
                              + '; re-run: ' + str(REPO / 'deploy.py') + ' --undo-enroll ' + str(backup))
        raise DeployError('enroll failed: ' + describe(error) + '; restored ' + str(restored)
                          + ' files from ' + str(backup) + ' and removed ' + str(BASE / 'current'))
    print('enrolled ' + commit)
    print('files ' + str(len(candidate)))
    print('backup ' + str(backup))
    print('live hash ' + observed)
    print('back out: ' + str(REPO / 'deploy.py') + ' --undo-enroll ' + str(backup))
    return 0

def unenroll(name=None):
    if name is not None and name not in enrolled():
        print('section ' + name + ' is not enrolled; nothing to do')
        return 0
    current = current_commit()
    if not current:
        raise DeployError('live is not enrolled: no current release pointer')
    release = BASE / 'releases' / current
    expected = manifest(release, release_links(), None if name is None else [name])
    plan, regular, problems = [], [], []
    for rel in sorted(expected):
        path = live_path(rel)
        if path.is_symlink() and os.readlink(path) == str(anchor(rel)) and path.is_file():
            plan.append(rel)
        elif not path.is_symlink() and path.is_file():
            regular.append(rel)
        else:
            problems.append(rel + (' (link to another target or broken)' if path.is_symlink() else ' (missing)'))
    if problems:
        raise DeployError('cannot unenroll; fix these live paths first: ' + ', '.join(problems))
    for rel in plan:
        restore_file(rel, release)
        if live_path(rel).is_symlink() or sha(live_path(rel)) != expected[rel]:
            raise DeployError('unenroll copy check failed: ' + str(live_path(rel)))
    for rel in regular:
        print('already a regular file, left alone: ' + rel)
    if name is not None:
        write_enrolled([n for n in enrolled() if n != name])
        print('unenrolled ' + str(len(plan)) + ' files of section ' + name + ' from release ' + current)
        return 0
    set_pointer('current', None)
    print('unenrolled ' + str(len(plan)) + ' files from release ' + current)
    print('removed ' + str(BASE / 'current'))
    print('enrolled sections stay recorded (' + ', '.join(enrolled()) + '); --enroll links them again')
    return 0

def live_snapshot(old_files, new_files):
    hashes, regular, problems = {}, [], []
    for rel in sorted(old_files):
        path = live_path(rel)
        if path.is_symlink() and os.readlink(path) != str(anchor(rel)):
            raise DeployError('live path is not enrolled in the shared release pointer: ' + str(path))
        if not path.is_file():
            raise DeployError('missing live file: ' + str(path))
        actual = sha(path)
        hashes[rel] = actual
        if not path.is_symlink():
            regular.append(rel)
            if actual not in (old_files[rel], new_files.get(rel)):
                problems.append(rel + ' (regular file matches neither deployed nor target release)')
        elif actual not in (old_files[rel], new_files.get(rel)):
            problems.append(rel + ' (differs from deployed release)')
    if problems:
        raise DeployError('live differs: ' + ', '.join(problems))
    return hashes, regular

def tree_entries(tree):
    result = {}
    for path in tree.rglob('*'):
        rel = str(path.relative_to(tree))
        if path.is_symlink():
            result[rel] = ('link', os.readlink(path))
        elif path.is_file():
            result[rel] = ('file', path.stat().st_mode & 0o111, sha(path))
    return result

def check_config_json(tree, changed):
    for rel in changed:
        path = tree / rel
        if all((rel.endswith('.json'), path.is_file(), not path.is_symlink())):
            try:
                with open(path, encoding='utf-8') as handle:
                    json.load(handle)
            except ValueError as error:
                raise DeployError('invalid JSON in ' + rel + ': ' + str(error))

def verify_live_base(live, candidate):
    """A deploy may add commits to live, but cannot replace it with a stale branch."""
    try:
        base = git('merge-base', live, candidate)
    except subprocess.CalledProcessError:
        base = None
    if base != live:
        raise DeployError(f'candidate is not based on live release {live}; deploy a green main commit that contains it')

def github_main_head():
    try:
        result = git('ls-remote', '--exit-code', CANONICAL_ORIGIN, 'refs/heads/main').split()
    except (OSError, subprocess.SubprocessError):
        result = []
    if len(result) != 2 or any((not is_commit(result[0]), result[1] != 'refs/heads/main')):
        raise DeployError('cannot verify the current GitHub main HEAD')
    return result[0]

def github_repo_slug():
    match = re.fullmatch(r'https://github\.com/([^/]+/[^/]+?)(?:\.git)?', CANONICAL_ORIGIN or '')
    if not match:
        raise DeployError('deploy.origin is not a GitHub HTTPS URL')
    return match.group(1)

def gate_state(commit, context=GATE_CONTEXT):
    """The state of status `context` on commit, as the site's gate publisher posted it: success, pending, failure,
    error or None."""
    try:
        return GATE_STATUS.read(github_repo_slug(), commit, SITE.gate_publisher(), context=context)
    except (OSError, subprocess.SubprocessError, ValueError) as error:
        raise DeployError('cannot read the ' + context + ' status of ' + commit + ': ' + describe(error))


# Infer the supported protocols when a release predates explicit version numbers.
    # Protocol 3 adds CPU placement turns. Older queues can only offer protocol 2.
def ciq_proto_of(text):
    if found := re.search(r'^PROTO = \((\d+), (\d+)\)', text, re.M):
        return int(found.group(1)), int(found.group(2))
    return (3, 3) if re.search(r'^    def take_turn\(', text, re.M) else (2, 2)

def router_proto_of(text):
    if found := re.search(r'^CIQ_PROTO = \((\d+), (\d+)\)', text, re.M):
        return int(found.group(1)), int(found.group(2))
    if 'ciq_proto() >= 3' in text:
        return 2, 3
    return (3, 3) if 'host requires CIQ CPU placement' in text else (2, 3)

def pair_problem(ciq_text, heavy_text):
    """None when this router release takes the protocol that the live CIQ client speaks; else the refusal and the order."""
    speaks = ciq_proto_of(ciq_text)[1]
    low, high = router_proto_of(heavy_text)
    if low <= speaks <= high:
        return None
    if speaks < low:
        fix = 'deploy a CIQ that speaks protocol ' + str(low) + ' first, then this router'
    else:
        fix = ('roll CIQ back first to a release that speaks protocol ' + str(high) + ' or lower, or deploy a router '
               'that takes ' + str(speaks))
    return ('unsupported pair: this router takes queue protocol ' + str(low) + '-' + str(high) + ', the live CIQ speaks '
            + str(speaks) + '. Order: deploy CIQ before the router, roll back the router before CIQ. Now: ' + fix)

def verify_pair(tree):
    """Refuse a router release that cannot use the live CIQ release. CIQ_PAIR_OVERRIDE=<numeric approval ID> overrides."""
    heavy = tree / 'router' / 'heavy.py'
    if not CIQ_CURRENT.is_file() or not heavy.is_file():
        print('pair check: no CIQ release at ' + str(CIQ_CURRENT) + ' or no router/heavy.py; not checked')
        return
    problem = pair_problem(CIQ_CURRENT.read_text(), heavy.read_text())
    if problem is None:
        return
    owner = os.environ.get('CIQ_PAIR_OVERRIDE', '')
    if not owner.isdigit():
        raise DeployError(problem + '; CIQ_PAIR_OVERRIDE=<numeric approval ID> overrides the pair check')
    print('pair check overridden: approval ' + owner + ': ' + problem)

def verify_green(commit, context):
    state = gate_state(commit, context)
    if state != 'success':
        wait = 'its merge batch' if context == BATCH_CONTEXT else 'the gate'
        raise DeployError(f'main {commit} is not green: {context} is {state or "missing"}; '
                          f'wait for {wait} or fix main with a new PR')

def restart_units(names):
    """Restart user units after a daemon-reload; check that each runs and that Factory answers /healthz."""
    systemctl = ['systemctl', '--user']
    subprocess.run(systemctl + ['daemon-reload'], check=True, timeout=30)
    for name in names:
        subprocess.run(systemctl + ['restart', name], check=True, timeout=60)
        if name == DASHBOARD_UNIT:
            factory_health()
        else:
            subprocess.run(systemctl + ['is-active', '--quiet', name], check=True, timeout=30)

def factory_port(timeout=30):
    env = subprocess.check_output(['systemctl', '--user', 'show', '-p', 'Environment', '--value', DASHBOARD_UNIT],
                                  text=True, timeout=timeout)
    return int(dict(item.split("=", 1) for item in shlex.split(env))["PORT"])

def factory_health():
    url = f'http://127.0.0.1:{factory_port()}/healthz'
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1) as response:
                if response.read(4) == b'ok\n':
                    return
        except OSError:
            pass
        time.sleep(0.2)
    raise DeployError(DASHBOARD_UNIT + ' did not answer ' + url)

def warn_factory_build_err(commit):
    if any((BASE.resolve() != (HOME / BASE_REL).resolve(), DASHBOARD_UNIT not in linked_observers())):
        return
    try:
        with urllib.request.urlopen(f'http://127.0.0.1:{factory_port(3)}/factory/api', timeout=3) as reply:
            err = json.loads(reply.read()).get('build_err')
    except Exception:
        err = None
    try:
        print(f'warning: Factory page has a build error ({err}); run {REPO / "deploy.py"} --only-observers --commit {commit}',
              file=sys.stderr, flush=True) if err else None
    except Exception:
        sys.stderr = open(os.devnull, 'w')

def observer_commit():
    link = BASE / OBSERVERS
    if not link.is_symlink():
        return None
    value = os.readlink(link)
    commit = value[len(OBSERVER_RELEASES) + 1:] if value.startswith(OBSERVER_RELEASES + '/') else ''
    if not is_commit(commit):
        raise DeployError('invalid ' + OBSERVERS + ' pointer: ' + value)
    return commit

def tree_hash(tree):
    return digest({str(path.relative_to(tree)): sha(path) for path in sorted(tree.rglob('*'))
                   if all((path.is_file(), not path.is_symlink(), path.name != 'OBSERVER.json'))})

def build_observer_release(commit):
    """BASE/observer-releases/<commit>: the whole tree of the commit. Observers run with -B, so no bytecode."""
    releases = BASE / OBSERVER_RELEASES
    releases.mkdir(mode=0o700, exist_ok=True)
    release = releases / commit
    staged = releases / ('.pending-' + uuid.uuid4().hex)
    archive(commit, staged)
    try:
        metadata = {'commit': commit, 'tree_hash': tree_hash(staged)}
        if release.is_symlink():
            raise DeployError('observer release path is a symlink')
        if release.exists():
            if tree_hash(release) != metadata['tree_hash'] or read_metadata(release, 'OBSERVER.json') != metadata:
                raise DeployError('existing observer release contents differ from commit ' + commit)
            return release
        (staged / 'OBSERVER.json').write_text(json.dumps(metadata, sort_keys=True) + '\n')
        os.rename(staged, release)
        return release
    finally:
        if staged.exists():
            shutil.rmtree(staged)

def linked_observers():
    """The units installed here as links into observers-current."""
    units = HOME / '.config/systemd/user'
    target = str(BASE / OBSERVERS / 'systemd')
    return sorted(path.name for path in units.glob('*.service')
                  if path.is_symlink() and os.readlink(path) == target + '/' + path.name)

def check_observer_release(release):
    """Refuse a release that would leave a linked observer unit missing or running from current."""
    for name in linked_observers():
        unit = release / 'systemd' / name
        if not unit.is_file() or not any(OBSERVER_MARK in line for line in unit.read_text().splitlines()
                                          if line.startswith('ExecStart')):
            raise DeployError(f'{release.name} does not run {name} from {OBSERVERS}; pick a newer green commit')

def restart_observers(release):
    if BASE.resolve() != (HOME / BASE_REL).resolve():
        return      # a rehearsal base: the live units do not follow it
    linked = linked_observers()
    keyed = [name for name in linked if KEYED.search((release / 'systemd' / name).read_text())]
    restart_units([name for name in linked if name not in keyed])
    for name in keyed:
        print(f'{name} keeps its running release until a restart with its keys. '
              'Use the restart procedure for your deployment.')

def verify_green_main(commit, context):
    verify_green(commit, context)
    main = github_main_head()
    try:
        git('merge-base', '--is-ancestor', commit, main)
    except subprocess.CalledProcessError:
        raise DeployError(f'{commit} is not on GitHub main {main} (fetch origin first if main is newer here)') from None

def deploy_observers(commit):
    """Switch BASE/observers-current to a green main commit and restart the observer units that follow it."""
    verify_green_main(commit, GATE_CONTEXT)
    with writer_lock('observers.lock'):
        release = build_observer_release(commit)
        check_observer_release(release)
        previous = observer_commit()
        set_pointer(OBSERVERS, commit, OBSERVER_RELEASES)
        try:
            restart_observers(release)
        except BaseException as error:
            set_pointer(OBSERVERS, previous, OBSERVER_RELEASES)
            try:
                if previous:
                    restart_observers(BASE / OBSERVER_RELEASES / previous)
            except BaseException as restore:
                raise DeployError('observer restart failed: ' + describe(error) + '; restore failed: '
                                  + describe(restore)) from error
            raise DeployError('observer restart failed; ' + OBSERVERS + ' is back on '
                              + str(previous) + ': ' + describe(error)) from error
    print('observers on ' + commit + (' (was ' + previous + ')' if previous and previous != commit else ''))
    return 0

def seed_observers(commit):
    """The first router release also starts the observer pointer, so an observer unit never runs from a missing path."""
    if os.path.lexists(BASE / OBSERVERS):
        return
    with writer_lock('observers.lock'):
        if not os.path.lexists(BASE / OBSERVERS):
            build_observer_release(commit)
            set_pointer(OBSERVERS, commit, OBSERVER_RELEASES)
            print(OBSERVERS + ' started on ' + commit)

def activate_plugs(release, check_only=False):
    """Install the plugs that the release's site file registers for this host (plugs/install.py). check_only: only
    refuse a registration that cannot be installed."""
    try:
        if check_only:
            PLUGS.check(release)
        elif BASE.resolve() == (HOME / BASE_REL).resolve():
            PLUGS.Step(release, BASE, HOME / '.config/systemd/user', TRASH).run()
    except (PLUGS.PlugError, OSError, subprocess.SubprocessError) as error:
        raise DeployError('plug activation failed: ' + describe(error)) from error

def refresh_agent_shims(release):
    directory = SECTIONS['router'] / 'agent-shims'
    try:
        installer = release.resolve() / 'router/agent_shim.py'
        if directory.is_dir() and installer.exists():
            load_module('deploy_agent_shim', installer).refresh_installed(directory)
    except (Exception, SystemExit) as error:
        raise ShimRefreshError('agent shim refresh failed after switch to ' + release.name + ': ' + describe(error)) from error

def deploy(args, commit):
    previous = current_commit()
    if all((previous, args.baseline)) and resolve(args.baseline) != previous:
        raise DeployError('baseline does not match current deployed commit')
    if all((not previous, any((not args.dry_run, not args.baseline)))):
        raise DeployError('live paths are not enrolled; run --enroll first; dry run requires --baseline COMMIT')
    if not args.dry_run:
        verify_green_main(commit, BATCH_CONTEXT)
    baseline = previous or resolve(args.baseline)
    verify_live_base(baseline, commit)
    work = scratch()
    old, new = work / 'baseline', work / 'candidate'
    archive(baseline, old)
    archive(commit, new)
    activate_plugs(new, check_only=True)
    if not args.dry_run:
        verify_pair(new)
    old_files, new_files = manifest(old), manifest(new)
    retired = planned_retirements(new, old_files if previous else {}, new_files)
    if previous:
        verify_retirements(retired)
        added = sorted(set(new_files) - set(old_files))
        check_new_paths(added)
        hashes, regular = live_snapshot(old_files, new_files)
    else:
        hashes, regular = verify_live(old), []
    was, now = tree_entries(old), tree_entries(new)
    check_config_json(new, sorted(rel for rel in set(was) | set(now) if was.get(rel) != now.get(rel)))
    if args.dry_run:
        print('dry run verified ' + commit)
        print('live hash ' + digest(hashes))
        for rel in retired:
            print('would retire ' + rel)
        return 0
    if current_commit() != previous:
        raise DeployError('deployed commit changed during the deploy')
    release, candidate = build_release(commit, new, BASE / 'releases')
    seed_observers(commit)
    runtime_links = release_links()
    with switch_release(commit, previous, retired, plugs=release, add=added,
                        relink={rel: (hashes[rel], candidate[rel]) for rel in regular},
                        failed='post-switch verification failed; restored previous pointer') as backup:
        verify_anchors(release, runtime_links=runtime_links)
        observed = digest(verify_live(release, runtime_links=runtime_links))
    refresh_agent_shims(release)
    print('deployed ' + commit)
    print('live hash ' + observed)
    if regular:
        print('re-enrolled ' + str(len(regular)) + ' regular files; backup ' + str(backup))
    if previous != commit:
        print('rollback: ' + str(REPO / 'deploy.py') + ' --rollback  (to ' + previous + ')')
    warn_factory_build_err(commit)
    return 0

def rollback(target):
    current = current_commit()
    if not current:
        raise DeployError('live is not enrolled; rollback needs a current release')
    if target:
        commit = target if is_commit(target) else resolve(target)
    else:
        commit = previous_commit()
        if not commit:
            raise DeployError('no previous release recorded; give a commit')
    if commit == current:
        raise DeployError('release ' + commit + ' is already current')
    release = BASE / 'releases' / commit
    release, contents = check_release(commit)
    verify_pair(release)
    runtime_links = release_links()
    current_release, current_files = check_release(current)
    added = sorted(set(contents) - set(current_files))
    _, approved = retirement_entries(current_release)
    if set(added) - approved:
        raise DeployError('managed file set differs between current and target release')
    check_new_paths(added)
    verify_anchors(current_release, runtime_links=runtime_links)
    extra = sorted(set(current_files) - set(contents))
    with switch_release(commit, current, extra=extra, plugs=release, add=added,
                        failed='rollback verification failed; switched back to ' + current):
        verify_anchors(release, runtime_links=runtime_links)
        observed = digest(verify_live(release, runtime_links=runtime_links))
    refresh_agent_shims(release)
    print('rolled back to ' + commit)
    print('live hash ' + observed)
    print('previous ' + current)
    warn_factory_build_err(commit)
    return 0

def adopt(names):
    current = current_commit()
    if not current:
        raise DeployError('live is not enrolled; --adopt works on enrolled paths only')
    release = BASE / 'releases' / current
    expected = manifest(release, release_links())
    rels = []
    for name in names:
        rel = str(PurePosixPath(name))
        if rel not in expected:
            raise DeployError('not a managed file: ' + name)
        path = live_path(rel)
        if path.is_symlink() and os.readlink(path) != str(anchor(rel)):
            raise DeployError('live path links to another target: ' + str(path))
        if not path.is_file():
            raise DeployError('missing live file: ' + str(path))
        if git('status', '--porcelain', '--', rel):
            raise DeployError('repo file has uncommitted changes: ' + rel)
        rels.append(rel)
    through_link = False
    for rel in rels:
        path = live_path(rel)
        target = REPO / rel
        data = path.read_bytes()
        kind = 'enrolled link' if path.is_symlink() else 'regular file (left in place; the next deploy re-enrolls it)'
        if target.is_file() and target.read_bytes() == data:
            print(rel + ': ' + kind + ', already equal to the repo')
            continue
        through_link = through_link or path.is_symlink()
        mode = (target if target.exists() else release / rel).stat().st_mode & 0o777
        target.parent.mkdir(parents=True, exist_ok=True)
        temp = side_path(target, 'adopt')
        temp.write_bytes(data)
        os.chmod(temp, mode)
        os.replace(temp, target)
        print(rel + ': ' + kind + ', copied to the repo')
    if through_link:
        try:
            check_release(current)
        except DeployError:
            print('note: release ' + current + ' was changed through a link; --rollback to it will be refused')
    print(git('diff', '--stat'))
    print('review the change, commit it, then deploy: ' + str(REPO / 'deploy.py'))
    return 0

def enroll_section(name, dry_run, stage_missing=False):
    """Link the managed files of one more section into current/ and record the section."""
    if name not in SECTIONS:
        raise DeployError('unknown section: ' + name + ' (sections: ' + ', '.join(SECTIONS) + ')')
    sections = enrolled()
    if name in sections:
        raise DeployError('section ' + name + ' is already enrolled')
    current = current_commit()
    if not current:
        raise DeployError('live is not enrolled; --enroll-section needs a current release')
    release, _ = check_release(current)
    covered = metadata_sections(release, current, release_links())
    if name not in covered:
        raise DeployError('release ' + current + ' was built before the tool verified section ' + name
                          + '; deploy first: ' + str(REPO / 'deploy.py'))
    expected = manifest(release, release_links(), [name])
    live = dict(live_sections(), **{name: SECTIONS[name]})
    plan, changed, problems, missing = {}, [], [], []
    for rel in sorted(expected):
        path = live_path(rel, live)
        if path.is_symlink():
            problems.append(rel + ' (symlink)')
        elif not path.is_file():
            if stage_missing and not os.path.lexists(path):
                missing.append(rel)
                plan[rel] = expected[rel]
            else:
                problems.append(rel + ' (missing; copy it from ' + str(release / rel) + ' first)')
        else:
            plan[rel] = sha(path)
            if plan[rel] != expected[rel]:
                changed.append(rel)
    if problems:
        raise DeployError('cannot enroll section ' + name + ': ' + ', '.join(problems))
    word = 'would ' if dry_run else ''
    for rel in missing:
        print(word + 'stage missing source ' + str(live_path(rel, live)))
    for rel in sorted(plan):
        print(word + 'link ' + str(live_path(rel, live)) + ' -> ' + str(anchor(rel))
              + (' (changes: live differs from release)' if rel in changed else ''))
    for folder in EXCLUDE.get(name, ()):
        print('not managed, stays a regular file: ' + str(SECTIONS[name] / folder))
    print(word + 'change ' + str(len(changed)) + ' of ' + str(len(plan)) + ' files'
          + (': ' + ', '.join(changed) if changed else ''))
    if dry_run:
        print('would back up ' + str(len(plan)) + ' files to ' + str(BASE / ('enroll-backup-<UTC time>-' + name)))
        print('would record ' + str(enrolled_file()) + ': ' + json.dumps([n for n in SECTIONS if n in sections + [name]]))
        print('dry run verified enrollment of section ' + name + ' at ' + current)
        return 0
    backup = new_backup(name)
    (backup / 'ENROLL.json').write_text(json.dumps({'commit': current, 'section': name}, sort_keys=True) + '\n')
    print('backup ' + str(backup))
    linked = []
    try:
        for rel in missing:
            target = live_path(rel, live)
            target.parent.mkdir(parents=True, exist_ok=True)
            with target.open('xb') as stream:
                stream.write((release / rel).read_bytes())
            os.chmod(target, (release / rel).stat().st_mode & 0o777)
        for rel in sorted(plan):
            back_up(rel, backup, plan[rel], live)
            linked.append(rel)
            link_live(rel, expected[rel], live)
        write_enrolled(sections + [name])
        runtime_links = release_links()
        verify_anchors(release, runtime_links=runtime_links)
        observed = digest(verify_live(release, runtime_links=runtime_links))
    except BaseException as error:
        try:
            restored = undo_links(backup, linked, live)
            write_enrolled(sections)
        except BaseException as undo_error:
            raise DeployError('enroll section failed: ' + describe(error) + '; undo failed: ' + describe(undo_error)
                              + '; re-run: ' + str(REPO / 'deploy.py') + ' --undo-enroll-section ' + name + ' ' + str(backup))
        raise DeployError('enroll section failed: ' + describe(error) + '; restored ' + str(restored)
                          + ' files from ' + str(backup))
    print('enrolled section ' + name + ' at ' + current)
    print('files ' + str(len(plan)))
    print('live hash ' + observed)
    print('back out: ' + str(REPO / 'deploy.py') + ' --undo-enroll-section ' + name + ' ' + str(backup))
    return 0

def undo_enroll_section(name, backup):
    """Restore one section from its backup and remove it from the enrolled sections; safe to re-run."""
    backup = Path(backup)
    data = read_backup(backup)
    if data.get('section') != name:
        raise DeployError('not a backup of section ' + name + ': ' + str(backup))
    live = dict(live_sections(), **{name: SECTIONS[name]})
    rels = sorted(str(path.relative_to(backup)) for path in backup.rglob('*')
                  if path.is_file() and not path.is_symlink() and path.relative_to(backup).parts[0] == name)
    restored = undo_links(backup, rels, live)
    left = [rel for rel in rels if live_path(rel, live).is_symlink()]
    if left:
        raise DeployError('these live paths are links to another target; left alone: ' + ', '.join(left))
    write_enrolled([n for n in enrolled() if n != name])
    print('restored ' + str(restored) + ' files of section ' + name + ' from ' + str(backup))
    print('enrolled sections: ' + ', '.join(enrolled()))
    return 0

def live_state(rel, expected, linked):
    path = live_path(rel)
    if path.is_symlink():
        if not linked or os.readlink(path) != str(anchor(rel)):
            return 'differs'
        if not path.is_file():
            return 'missing'
        return 'ok' if sha(path) == expected else 'differs'
    if not path.exists():
        return 'missing'
    if not path.is_file():
        return 'differs'
    if not linked and sha(path) != expected:
        return 'differs'
    return 'not enrolled (regular file)'

def status():
    try:
        head = resolve('HEAD')
    except (OSError, subprocess.CalledProcessError):
        head = None                     # a receiving host has releases, not the repo
    current = current_commit()
    previous = previous_commit()
    if os.path.lexists(journal_file()):
        print('a switch did not finish; the next deploy.py command that changes this host takes it back first')
    print('enrolled: ' + ('yes' if current else 'no'))
    print('current: ' + (current or 'none'))
    print('previous: ' + (previous or 'none'))
    if head is None:
        print('no repo here (a receiving host); expected files from the current release')
    elif current:
        print('repo head ' + head + (' equals' if head == current else ' differs from') + ' the deployed commit')
    else:
        print('repo head ' + head + '; nothing deployed')
    sections = enrolled()
    print('enrolled sections: ' + ', '.join(sections))
    others = [name for name in SECTIONS if name not in sections]
    if others:
        print('not enrolled: ' + ', '.join(others))
    if head is None:
        if not current:
            return 3
        expected = check_release(current)[1]
    else:
        work = scratch()
        try:
            tree = work / 'expected'
            archive(current or head, tree)
            expected = manifest(tree)
        finally:
            shutil.rmtree(work, ignore_errors=True)
    drift = False
    if current:
        try:
            _, contents = check_release(current)
            if contents != expected:
                raise DeployError('release differs from its commit')
        except (DeployError, OSError) as error:
            print('release ' + current + ': ' + describe(error))
            drift = True
    states = {rel: live_state(rel, expected[rel], bool(current)) for rel in sorted(expected)}
    counts = collections.Counter(states.values())
    print('files: ' + str(len(states)) + ' (' + ', '.join(str(n) + ' ' + s for s, n in sorted(counts.items())) + ')')
    hidden = ('ok',) if current else ('ok', 'not enrolled (regular file)')
    for rel, state in states.items():
        if state not in hidden:
            print('  ' + state + ': ' + rel)
    if not current:
        return 3
    return 4 if drift or counts['ok'] != len(states) else 0


def hosts_table(path):
    """{"controller", "hosts"}: the primary and the deploy hosts of a system file."""
    return SYSTEM.deploy_hosts(json.loads(Path(path).read_text()))

def load_hosts(names, path=None):
    path = path or HOSTS_FILE
    try:
        table = hosts_table(path)
    except (OSError, ValueError, KeyError, TypeError) as error:
        raise DeployError('cannot read %s: %s: %s' % (path, type(error).__name__, error))
    return FLEET.load_hosts(names, table, path)

def controller_refusal(path=None, hostname=None, environ=None):
    """Refuse a second deploy controller unless COMPUTE_DEPLOY_FORCE_CONTROLLER=1."""
    environ = os.environ if environ is None else environ
    if path is None:
        for one in (HOSTS_FILE, BASE / 'current' / 'config/system.json'):
            refusal = controller_refusal(one, hostname, environ)
            if refusal:
                return refusal
        return None
    try:
        data = hosts_table(path)
    except (OSError, ValueError, KeyError, TypeError):
        return None
    name = data.get('controller') if isinstance(data, dict) else None
    if not name:
        return None
    here = (hostname or socket.gethostname()).split('.')[0].lower()
    entry = (data.get('hosts') or {}).get(name)
    names = [str(item).lower() for item in (entry or {}).get('hostnames') or []] if isinstance(entry, dict) else []
    if here in names:
        return None
    if environ.get('COMPUTE_DEPLOY_FORCE_CONTROLLER') == '1':
        print('note: this host (%s) is not the deploy controller (%s); COMPUTE_DEPLOY_FORCE_CONTROLLER=1' % (here, name))
        return None
    return ('this host (%s) is not the deploy controller: the system file names %s (%s). Deploy from there; this '
            'host gets the release by --hosts or --sync-hosts' % (here, name, ', '.join(names) or 'no host names'))

def enroll_hosts_section(hosts, section, commit, dry_run, runner=subprocess.run):
    if any((section not in SECTIONS, not is_commit(commit))):
        raise DeployError('invalid remote section enrollment')
    for host in hosts:
        command = 'cd && COMPUTE_DEPLOY_BASE="$HOME"/%s %s "$HOME"/%s/current/deploy.py --receive-section %s --commit %s%s' % (
            shlex.quote(BASE_REL), shlex.quote(host['python']), shlex.quote(BASE_REL), shlex.quote(section), commit, ' --dry-run' if dry_run else '')
        reply = FLEET.remote(runner, ssh_argv(host, command), 120)
        if reply.code != 0:
            raise DeployError('section enrollment on %s failed%s' % (host['name'], FLEET.failure(reply)))
        print('host %s: %s' % (host['name'], reply.out.strip()))
    return 0

def full_hash(commit):
    """Hash the managed sections and retirement manifest from a temp archive."""
    work = scratch()
    try:
        tree = work / 'tree'
        archive(commit, tree)
        return release_hash(tree)
    finally:
        shutil.rmtree(work, ignore_errors=True)

def host_records(hosts, runner=subprocess.run):
    return FLEET.host_records(hosts, runner)

def sync_hosts(hosts, commit, dry_run, runner=subprocess.run, live_hash=None, records=None):
    plugs = sum(1 for folder in (REPO / 'plugs').iterdir() if (folder / 'units').is_dir())
    return FLEET.sync_hosts(hosts, commit, dry_run, runner, live_hash or full_hash(commit), records, subprocess.Popen,
                            FLEET.STEP_TIMEOUT + PLUGS.DRAIN_S * plugs)

def trash_shipped_copy(tree):
    """A shipped copy is used once: it leaves incoming/ whether the receive worked or not, and takes along the
    copies that a killed attempt left there more than a day ago (no ship runs that long)."""
    if tree.parent != BASE / 'incoming':
        return
    try:
        TRASH.mkdir(mode=0o700, parents=True, exist_ok=True)
        for path in [tree] + [p for p in tree.parent.iterdir() if p != tree and time.time() - p.lstat().st_mtime > 86400]:
            shutil.move(str(path), str(TRASH / ('compute-deploy-incoming-' + path.name + '-' + uuid.uuid4().hex)))
    except OSError:
        print('shipped copy retained at ' + str(tree), file=sys.stderr)

def receive(commit, live_hash):
    """On the receiving host: check the shipped tree (this deploy.py's folder), build the release, link the live
    files of the enrolled sections and switch current. A first install links absent live files; a live file that
    is a regular file is used only when its bytes equal the release (then it is backed up)."""
    tree = REPO
    if not all((is_commit(commit), bool(re.fullmatch('[0-9a-f]{64}', live_hash)))):
        raise DeployError('invalid commit or live hash')
    if release_hash(tree) != live_hash:
        raise DeployError('shipped tree differs from the sender (live hash)')
    with writer_lock():
        previous = current_commit()
        runtime_links = release_links()
        retired, added = {}, []
        if previous and previous != commit:
            _, previous_files = check_release(previous)
            candidate = manifest(tree)
            retired = planned_retirements(tree, previous_files, candidate)
            verify_retirements(retired)
            added = sorted(set(candidate) - set(previous_files))
            check_new_paths(added)
        release, candidate = build_release(commit, tree, BASE / 'releases')
        already_current = previous == commit
        with contextlib.ExitStack() as stack:
            if not already_current:
                add, relink = link_plan(candidate)
                stack.enter_context(switch_release(commit, previous, retired, plugs=release, add=add, relink=relink,
                                                   failed='receive failed; switched back to ' + str(previous)))
            verify_anchors(release, runtime_links=runtime_links)
            observed = digest(verify_live(release, runtime_links=runtime_links))
        trash_shipped_copy(tree)
        refresh_agent_shims(release)
    result = 'already current ' + commit if already_current else f'received {commit} (previous {previous})'
    print(result + ' live hash ' + observed)
    return 0

def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--status', action='store_true', help='show enrollment and drift; read-only')
    mode.add_argument('--enroll', action='store_true', help='enroll the live paths for the first time')
    mode.add_argument('--unenroll', action='store_true', help='replace live links by regular files and remove current')
    mode.add_argument('--undo-enroll', metavar='BACKUP', help='restore live files from an enrollment backup folder')
    mode.add_argument('--rollback', nargs='?', const='', metavar='COMMIT', help='switch current to an existing release (default: previous)')
    mode.add_argument('--adopt', nargs='+', metavar='FILE', help='copy live bytes of managed files into the repo')
    mode.add_argument('--enroll-section', metavar='NAME', help='link the live files of one more section into current/')
    mode.add_argument('--undo-enroll-section', nargs=2, metavar=('NAME', 'BACKUP'),
                      help='restore the live files of a section from its backup and stop managing it')
    mode.add_argument('--unenroll-section', metavar='NAME', choices=[n for n in SECTIONS if n not in DEFAULT_ENROLLED],
                      help="replace one section's live links by regular files and stop managing it")
    parser.add_argument('--dry-run', action='store_true')
    parser.add_argument('--baseline', help='live baseline commit, required for dry run before enrollment')
    parser.add_argument('--commit', default='HEAD')
    parser.add_argument('--hosts', default=None, help='also put the release on these hosts (config/system.json)')
    mode.add_argument('--sync-hosts', metavar='HOSTS', help="put this host's current release on these hosts")
    mode.add_argument('--publish-current', action='store_true', help='retry the GitHub main push of the current release')
    mode.add_argument('--plugs', action='store_true', help='run the plug step of the current release again')
    mode.add_argument('--only-observers', action='store_true',
                      help='deploy --commit (a green main commit) to observers-current only; current is not touched')
    mode.add_argument('--receive', metavar='COMMIT', help=argparse.SUPPRESS)
    mode.add_argument('--receive-section', metavar='NAME', help=argparse.SUPPRESS)
    parser.add_argument('--live-hash', default=None, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.dry_run and (args.plugs or args.receive):
        parser.error('--plugs and --receive do not support --dry-run')
    if args.receive:
        try:
            return receive(args.receive, args.live_hash or '')
        except ShimRefreshError:
            raise
        except BaseException:
            trash_shipped_copy(REPO)
            raise
    if args.receive_section:
        if any((args.hosts, not is_commit(args.commit), current_commit() != args.commit)):
            raise DeployError('receiver section requires the exact current commit')
        with writer_lock(dry_run=args.dry_run):
            if current_commit() != args.commit:
                raise DeployError('release changed during recovery; receiver section requires the exact current commit')
            return enroll_section(args.receive_section, args.dry_run, stage_missing=True)
    if args.status:
        code = status()
        if args.hosts:
            for name, state in FLEET.host_currents(load_hosts(args.hosts.split(','))).items():
                print('host %s: %s' % (name, 'unreachable' if state is None else 'current %s, previous %s' % state))
        return code
    if args.only_observers:
        if any((args.hosts, args.dry_run)):
            parser.error('--only-observers does not take --hosts or --dry-run')
        return deploy_observers(resolve(args.commit))
    on_this_host = any((args.rollback is not None, args.unenroll, args.unenroll_section, args.undo_enroll,
                        args.undo_enroll_section, args.adopt))
    if not on_this_host:
        refusal = controller_refusal()
        if refusal:
            raise DeployError(refusal)
    if all((args.hosts, args.enroll_section)):
        with writer_lock(dry_run=args.dry_run):
            return enroll_hosts_section(load_hosts(args.hosts.split(',')), args.enroll_section, current_commit() or '', args.dry_run)
    if args.sync_hosts:
        hosts = load_hosts(args.sync_hosts.split(','))
        with contextlib.nullcontext() if args.dry_run else writer_lock():
            commit = current_commit()
            if not commit:
                raise DeployError('this host has no current release')
            synced = sync_hosts(hosts, commit, args.dry_run)
            return 1 if args.dry_run and synced != {} else 0
    if all((args.hosts, any((on_this_host, args.enroll, args.enroll_section)))):
        parser.error('--hosts works with a deploy or --status only (roll a host back on that host)')
    if all((args.dry_run, on_this_host)):
        parser.error('--dry-run works with a deploy, --enroll or --enroll-section only')
    if all((args.enroll_section, args.dry_run)):
        return enroll_section(args.enroll_section, True)
    if args.publish_current:
        if any((args.hosts, args.dry_run)):
            parser.error('--publish-current does not take --hosts or --dry-run')
        with writer_lock():
            return publish_current()
    with writer_lock(dry_run=args.dry_run):
        if args.plugs:
            return activate_plugs(BASE / 'releases' / current_commit())
        if args.unenroll or args.unenroll_section:
            return unenroll(args.unenroll_section)
        if args.undo_enroll:
            backup = backup_folder(args.undo_enroll)
            restored = undo_enroll(backup)
            print('restored ' + str(restored) + ' files from ' + str(backup))
            print('removed ' + str(BASE / 'current'))
            return 0
        if args.enroll_section:
            return enroll_section(args.enroll_section, False)
        if args.undo_enroll_section:
            name, backup = args.undo_enroll_section
            return undo_enroll_section(name, backup_folder(backup))
        if args.rollback is not None:
            return rollback(args.rollback or None)
        if args.adopt:
            return adopt(args.adopt)
        if git('status', '--porcelain', '--untracked-files=all'):
            raise DeployError('repo has uncommitted changes')
        commit = resolve(args.commit)
        if args.enroll:
            return enroll(commit, args.dry_run)
        hosts = load_hosts(args.hosts.split(',')) if args.hosts else []
        start = current_commit()
        records = live_hash = None
        if hosts and not args.dry_run:
            records, live_hash = host_records(hosts), full_hash(commit)
        try:
            code, shim = deploy(args, commit), None
        except ShimRefreshError as error:
            if not hosts:
                raise
            code, shim = error.exit_code, error
        if hosts:
            try:
                sync_hosts(hosts, commit, args.dry_run, live_hash=live_hash, records=records)
            except ShimRefreshError as error:
                raise ShimRefreshError('%s; %s' % (shim, error) if shim else str(error))
            except BaseException as error:
                # Only a switch this command made is undone, and only to the commit it started from.
                if any((args.dry_run, start in (None, commit), current_commit() != commit)):
                    raise
                try:
                    rollback(start)
                except ShimRefreshError as failed:
                    raise DeployError('%s; controller rolled back to %s (%s)' % (error, start[:12], failed))
                except (DeployError, OSError, subprocess.SubprocessError) as failed:
                    raise DeployError('%s; NOT RESTORED: controller (this host) on %s (%s)' % (error, commit[:12], failed))
                raise DeployError(str(error) + '; this host rolled back too')
            if shim:
                raise shim
        return code

def publish_current():
    """Publish the exact live commit while the controller holds the writer lock."""
    commit = current_commit()
    if not commit:
        raise DeployError('this host has no current release')
    try:
        if git('remote', 'get-url', '--push', '--all', 'origin') != CANONICAL_ORIGIN:
            raise DeployError('origin must point to compute-router-site')
        subprocess.run(['git', '-C', str(REPO), 'push', '--no-follow-tags', 'origin', commit + ':refs/heads/main'],
                       check=True, timeout=90, env=dict(os.environ, GIT_TERMINAL_PROMPT='0'))
    except (DeployError, OSError, subprocess.SubprocessError) as error:
        print('deploy: release ' + commit + ' is live. GitHub main push failed (' + describe(error)
              + '). Retry from the canonical checkout with ./deploy.py --publish-current.', file=sys.stderr)
        return 1
    print('published GitHub main at ' + commit)
    return 0

def backup_folder(value):
    backup = Path(value).resolve()
    if any((backup.parent != BASE.resolve(), not backup.name.startswith('enroll-backup-'))):
        raise DeployError('backup must be a folder ' + str(BASE / 'enroll-backup-*'))
    return backup

if __name__ == '__main__':
    try:
        sys.exit(main())
    except (DeployError, OSError, subprocess.SubprocessError) as error:
        print('deploy: ' + str(error), file=sys.stderr)
        sys.exit(getattr(error, 'exit_code', 1))
