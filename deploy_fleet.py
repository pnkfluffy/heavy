"""The fleet half of deploy.py: put one release on the other hosts as one transaction.

Every host gets a HostRecord with its exact commit before the command. A host that cannot be read stops the command
before anything switches. Each ssh step goes through remote(), which turns every failure (exit status, timeout, lost
link, a dead `git archive`) into a Reply. The first failed step ends the transaction: restore_hosts() puts each host
that switched, or may have switched, back on its recorded commit, and the error names every host it could not put
back.
"""
import collections
import json
import os
import re
import shlex
import subprocess
import sys
import uuid
from pathlib import Path

REPO = Path(__file__).resolve().parent
from remote.heavy_home import heavy_home

HOME = Path(heavy_home())
BASE_REL = '.local/share/compute-router-repo'     # BASE on a receiving host, relative to its passwd home
TRASH_REL = '.local/share/Trash/files'
SSH_DESTINATION = re.compile(r'[A-Za-z0-9_][A-Za-z0-9._-]*')
COMMIT = re.compile(r'[0-9a-f]{40}')
STATUS_TIMEOUT, STEP_TIMEOUT = 60, 600
WAIT_FOR_WRITER = 'import fcntl, sys; fcntl.flock(open(sys.argv[1], "a"), fcntl.LOCK_EX)'


# Use the installed release's writer lock and rollback, including versions with no guarded CLI.
GUARDED_UNDO = """import runpy, subprocess, sys
from pathlib import Path
script, _, target = sys.argv[1:]
deploy = runpy.run_path(script)
try:
    with deploy['writer_lock']():
        if deploy['current_commit']() != Path(script).parent.name:
            sys.exit('current release changed since the fleet switch, refusing rollback')
        sys.exit(deploy['rollback'](target))
except (deploy['DeployError'], OSError, subprocess.SubprocessError) as error:
    print('deploy: ' + str(error), file=sys.stderr)
    sys.exit(getattr(error, 'exit_code', 1))
"""


class DeployError(Exception):
    pass


class ShimRefreshError(DeployError):
    exit_code = 5


Reply = collections.namedtuple('Reply', 'code out err')     # code None: the step did not finish


class HostRecord:
    def __init__(self, host, before):
        self.host = host
        self.before = before        # the commit the host ran before this command; None: it has no current release
        self.state = 'untouched'    # 'maybe' from the moment the switch is sent, 'switched' once the host confirms
        self.shim = ''


def load_hosts(names, data, path):
    """The named hosts of data {"hosts": {<name>: {"ssh": <ssh host>, "python": <python3 on the host>}}} (deploy.py
    hosts_table of the file at path)."""
    known = data.get('hosts') if isinstance(data, dict) else None
    if not isinstance(known, dict):
        raise DeployError('invalid ' + str(path))
    out = []
    for name in names:
        entry = known.get(name)
        if not isinstance(entry, dict):
            raise DeployError('unknown deploy host: ' + name + ' (see ' + str(path) + ')')
        if not isinstance(entry.get('ssh'), str) or not SSH_DESTINATION.fullmatch(entry['ssh']):
            raise DeployError('deploy host %s: "ssh" must be a host name of ~/.ssh/config (see %s)' % (name, path))
        out.append(dict(entry, name=name, python=entry.get('python') or '/usr/bin/python3'))
    return out


def ssh_argv(host, command):
    return ['/usr/bin/ssh', '-F', str(HOME / '.ssh/config'), '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10',
            '--', host['ssh'], command]


def incoming_rel(commit):
    """A fresh folder for each ship, so no attempt meets what an earlier one left."""
    return '%s/incoming/%s.%s' % (BASE_REL, commit, uuid.uuid4().hex)


def ship_command(host, folder):
    """The receiving side of `git archive <commit> | ssh host ...`. A cut archive goes to the Trash."""
    quoted = shlex.quote(folder)
    return ssh_argv(host, 'cd && umask 077 && mkdir -p %s %s && mkdir %s && { tar -xf - -C %s || '
                          '{ code=$?; mv %s %s; exit $code; }; }' % (
                              shlex.quote(BASE_REL + '/incoming'), shlex.quote(TRASH_REL), quoted, quoted, quoted,
                              shlex.quote(TRASH_REL + '/compute-deploy-incoming-' + Path(folder).name)))


def receive_command(host, folder, commit, live_hash):
    return ssh_argv(host, 'cd && COMPUTE_DEPLOY_BASE="$HOME"/%s %s %s/deploy.py --receive %s --live-hash %s' % (
        shlex.quote(BASE_REL), shlex.quote(host['python']), shlex.quote(folder), commit, live_hash))


def rollback_command(host, via, target):
    """Roll a host back to `target` with the deploy.py of release `via` (an older release may not know
    COMPUTE_DEPLOY_BASE)."""
    return ssh_argv(host, 'cd && COMPUTE_DEPLOY_BASE="$HOME"/%s %s -c %s "$HOME"/%s/releases/%s/deploy.py --rollback %s' % (
        shlex.quote(BASE_REL), shlex.quote(host['python']), shlex.quote(GUARDED_UNDO), shlex.quote(BASE_REL), shlex.quote(via),
        shlex.quote(target)))


def status_command(host, settle=False):
    """Print the host's pointers. `settle` first waits for the host's writer lock: a switch whose ssh timed out or
    dropped may still be running, and its pointer flip must not land after the read."""
    wait = '%s -c %s "$b/deploy.lock" && ' % (shlex.quote(host['python']), shlex.quote(WAIT_FOR_WRITER)) if settle else ''
    return ssh_argv(host, 'cd && b="$HOME"/%s && %sc=$(readlink "$b/current" 2>/dev/null || true) && '
                          'p=$(readlink "$b/previous" 2>/dev/null || true) && echo "current ${c#releases/}" && '
                          'echo "previous ${p#releases/}"' % (shlex.quote(BASE_REL), wait))


def host_plan(hosts, commit, live_hash):
    steps = []
    for host in hosts:
        folder = incoming_rel(commit)
        steps.append((host['name'], 'ship', ['git', '-C', str(REPO), 'archive', commit], ship_command(host, folder)))
        steps.append((host['name'], 'switch', None, receive_command(host, folder, commit, live_hash)))
    return steps


def print_plan(steps, commit):
    for name, kind, producer, argv in steps:
        line = ' '.join(shlex.quote(a) for a in argv)
        if producer:
            line = ' '.join(shlex.quote(a) for a in producer) + ' | ' + line
        print('would %s %s on %s: %s' % (kind, commit[:12], name, line))


def text(value):
    return value if isinstance(value, str) else (value or b'').decode('utf-8', 'replace')


def remote(runner, argv, timeout, producer=None, popen=subprocess.Popen):
    """Run one ssh step, with `producer` piped into it. -> Reply; never raises for a failed step."""
    try:
        if producer is None:
            result = runner(argv, capture_output=True, text=True, timeout=timeout)
        else:
            source = popen(producer, stdout=subprocess.PIPE)
            try:
                result = runner(argv, stdin=source.stdout, capture_output=True, timeout=timeout)
            finally:
                source.stdout.close()
                produced = source.wait()
            if result.returncode == 0 and produced != 0:
                return Reply(None, '', '%s failed (exit %s)' % (producer[0], produced))
    except subprocess.TimeoutExpired:
        return Reply(None, '', 'no answer in %s s' % timeout)
    except (OSError, subprocess.SubprocessError) as error:
        return Reply(None, '', '%s: %s' % (type(error).__name__, error))
    return Reply(result.returncode, text(result.stdout), text(result.stderr))


def failure(reply):
    return ' (%s): %s' % ('no reply' if reply.code is None else 'exit %s' % reply.code, reply.err.strip()[-400:])


def host_status(host, runner, settle=False, wait=STEP_TIMEOUT):
    """-> (current, previous) of a host, None for a pointer it does not have. DeployError when the host gives no
    readable answer: an unreachable host is not a host without a release."""
    reply = remote(runner, status_command(host, settle), wait if settle else STATUS_TIMEOUT)
    lines = dict(line.split(' ', 1) for line in reply.out.splitlines() if ' ' in line)
    values = (lines.get('current'), lines.get('previous', ''))
    if reply.code != 0:
        raise DeployError('cannot read the release of host %s%s' % (host['name'], failure(reply)))
    if values[0] is None or any(value and not COMMIT.fullmatch(value) for value in values):
        raise DeployError('cannot read the release of host %s: unexpected answer %r' % (host['name'], reply.out[:200]))
    return tuple(value or None for value in values)


def host_currents(hosts, runner=subprocess.run):
    """For --status: {host: (current, previous), or None when it cannot be read}."""
    out = {}
    for host in hosts:
        try:
            out[host['name']] = host_status(host, runner)
        except DeployError:
            out[host['name']] = None
    return out


def host_records(hosts, runner=subprocess.run):
    return [HostRecord(host, host_status(host, runner)[0]) for host in hosts]


def sync_hosts(hosts, commit, dry_run, runner, live_hash, records=None, popen=subprocess.Popen, switch_timeout=STEP_TIMEOUT):
    """Put `commit` on each host: ship, then switch. Any failure puts the hosts back on their commits of `records`
    (read here unless the caller read them before its own switch) and raises. A shim refresh failure (exit 5) is
    recorded, the other hosts still get the release, then ShimRefreshError. A switch, and the undo of one, drains the
    plugs of the host one after another, so it gets `switch_timeout`. -> {host: commit before}."""
    steps = host_plan(hosts, commit, live_hash)
    if dry_run:
        print_plan(steps, commit)
        print('dry run: ' + str(len(hosts)) + ' host(s), live hash ' + live_hash)
        return {}
    records = host_records(hosts, runner) if records is None else records
    by_name = {record.host['name']: record for record in records}
    try:
        for name, kind, producer, argv in steps:
            record = by_name[name]
            if kind == 'switch':
                record.state = 'maybe'
            reply = remote(runner, argv, switch_timeout if kind == 'switch' else STEP_TIMEOUT, producer, popen)
            if kind == 'switch' and reply.code == ShimRefreshError.exit_code:
                lines = reply.err.strip().splitlines()
                record.shim = 'host %s: %s' % (name, lines[-1].removeprefix('deploy: ') if lines
                                               else 'agent shim refresh failed after switch')
            elif reply.code != 0:
                raise DeployError('%s on %s failed%s' % (kind, name, failure(reply)))
            if kind == 'switch':
                record.state = 'switched'
                print(reply.err, end='', file=sys.stderr)
                print('host %s: %s' % (name, reply.out.strip().splitlines()[-1:] or ['switched']))
    except BaseException as error:
        restored, lost = restore_hosts(records, commit, runner, switch_timeout)
        raise DeployError('%s; rolled back: %s%s' % (
            error if isinstance(error, DeployError) else 'stopped by ' + type(error).__name__,
            ', '.join(restored) or 'none', '; NOT RESTORED: ' + ', '.join(lost) if lost else ''))
    shims = [record.shim for record in records if record.shim]
    if shims:
        raise ShimRefreshError('; '.join(shims))
    return {name: record.before for name, record in by_name.items()}


def restore_hosts(records, commit, runner, switch_timeout=STEP_TIMEOUT):
    """-> (hosts put back, hosts that could not be), as report lines. One host's failure never skips another."""
    restored, lost = [], []
    for record in records:
        if record.state != 'untouched' and record.before != commit:
            ok, line = restore_host(record, commit, runner, switch_timeout)
            (restored if ok else lost).append(line)
    return restored, lost


def restore_host(record, commit, runner, switch_timeout=STEP_TIMEOUT):
    host, name, before = record.host, record.host['name'], record.before

    def current():
        try:
            return host_status(host, runner, settle=True, wait=switch_timeout)[0]
        except DeployError:
            return 'unreadable'
    now = current() if record.state == 'maybe' else commit
    if now == before:
        return True, name + ' unchanged'
    if before is None or now not in (commit, 'unreadable'):
        return False, '%s on %s (%s)' % (name, now and now[:12], 'first install, no release to return to'
                                         if before is None else 'not the release this command put there')
    reply = remote(runner, rollback_command(host, commit, before), switch_timeout)
    if reply.code == 0:
        return True, '%s -> %s' % (name, before[:12])
    now = current()
    if now == before:
        if reply.code == ShimRefreshError.exit_code:
            return True, '%s -> %s (rollback%s)' % (name, before[:12], failure(reply))
        return True, name + ' unchanged'
    return False, '%s on %s (rollback%s)' % (name, now[:12] if now else now, failure(reply))
