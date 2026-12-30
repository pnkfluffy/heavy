"""`cli.py batch`: the merge batch (merge_batch.py, the one batch engine) on a branch of a local Git checkout.

1. The suites of .ci/factory.json run at the branch tip, once for the window of first-parent landings since the last
   green commit: --last-green, else the --state-file. With neither, the window reaches back to the root.
2. Green or flaky: the --state-file records the tip, and nothing is sent.
3. Red: the engine runs the red suites again at the tip and at the window base, bisects the window by failing
   test, confirms the culprit beside its parent and plans its revert with the culprit parent's revert policy (a
   suite that a commit's own .ci/factory.json lacks is absent there). With --apply-revert the revert commit is made
   as the tip's only child and every batch suite runs on it; only a green result lands it on the branch. --push
   lands it on the remote first, and only when the remote branch is the tested tip or already this revert (a
   lease, never a plain force).
4. Each red outcome is handed back through router/notify.py (merge_batch.deliver) as a text and a JSON event:
     reverted   the revert landed and the branch is green again
     batch_red  the culprit and its revert are known; nothing changed (no --apply-revert)
     escalated  no safe revert; `reason` says why. Nothing was pushed.
   An incomplete batch (verdict infra) and a git error are escalated too. The hook is --hook-cmd (a command, split
   like a shell line but never run by one), --hook-url (a webhook), --notify-adapter, else the site setting
   notify.adapter, else stdout. The --state-file keeps a handback until it is delivered: the next run only
   re-sends it.

exit codes: 0 green or nothing new, 1 error or a handback that was not delivered, 2 config invalid, 3 red
"""
from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping, Sequence
from contextlib import nullcontext, suppress
from datetime import datetime, timezone
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
from typing import Optional, Protocol, TypedDict, cast, final

from engine import batch, bisect, config, projects, revert, verdict
from engine.tree import GitTree, TreeError
import merge_batch
import merge_core

_State = TypedDict('_State', {'branch': str, 'green': Optional[str], 'pending': Optional[merge_batch.HandbackData],
                                 'prepared': merge_batch.HandbackData},
                   total=False)


class RecoveryArgs(Protocol):
    repo: str
    branch: str
    last_green: str | None
    state_file: str | None
    runner: str
    parallel: int
    out: str | None
    apply_revert: bool
    push: bool
    remote: str
    hook_cmd: str | None
    hook_url: str | None
    hook_timeout: float
    notify_adapter: str | None
    notify_target: str | None


class Escalate(Exception):
    """No safe revert: the message is the reason in the handback."""


def git(repo: str | Path, *args: str, env: Mapping[str, str] | None = None) -> str:
    result = subprocess.run(['git', '-C', str(repo), *args], capture_output=True, text=True, timeout=300, env=env)
    if result.returncode:
        raise RuntimeError('git %s: %s' % (' '.join(args[:2]), result.stderr.strip()[:300]))
    return result.stdout.strip()


def local_attempt(cwd: Path, argv: Sequence[str], timeout: float, log: Path) -> merge_batch.AttemptResult:
    """merge_batch's attempt without Heavy: the command after `--` of the Heavy argv, in a plain copy of its --ref
    (or in cwd, the folder of a suite with trees), with its -e variables. (exit, job None, infra reason or None)."""
    separator = argv.index('--')
    command, flags = argv[separator + 1:], argv[:separator]
    env = dict(os.environ)
    overrides = (flags[i + 1].split('=', 1) for i, flag in enumerate(flags) if flag == '-e')
    env.update((key, value) for key, value in overrides)
    tree = [('.', flags[flags.index('--ref') + 1])] if '--ref' in flags else []
    try:
        with merge_core.extracted(['git', '-C', str(cwd)], tree, Path(tempfile.gettempdir()), 'tree-') if tree \
                else nullcontext(cwd) as work, log.open('w') as stream:
            return subprocess.run(command, cwd=work, env=env, stdout=stream, stderr=subprocess.STDOUT,
                                  stdin=subprocess.DEVNULL, timeout=timeout).returncode, None, None
    except subprocess.TimeoutExpired:
        return None, None, 'timed out after %d s' % timeout
    except (OSError, subprocess.SubprocessError) as error:
        return None, None, '%s: %s' % (type(error).__name__, str(error)[:200])


@final
class LocalForge:
    """The local branch forge for `cli.py batch`. Statuses go nowhere. A tested revert lands on the
    local branch, or on the remote first when push is requested."""
    mode: str = 'local'

    def __init__(self, args: RecoveryArgs, out: Path, green: str | None) -> None:
        self.out, self.green = out, green
        self.args = args
        self.workers = max(1, args.parallel)

    def post_status(self, _sha: str, _state: merge_core.CommitState, _description: str, /) -> bool:
        return False

    def approve(self, record: batch.BatchRecord, done: batch.RevertProgress,
                run: Callable[[], batch.RevertProgress]) -> batch.RevertProgress:
        _, plan = merge_batch.revert_details(record)
        if plan['confirm']:
            return {'outcome': 'held: a person confirms this revert: ' + '; '.join(plan['pathClass']['reasons'])}
        if not self.args.apply_revert:
            return {'outcome': 'not applied'}
        try:
            return run()
        except (Escalate, RuntimeError, OSError, subprocess.SubprocessError) as error:
            return {**done, 'outcome': 'held: %s: %s' % (type(error).__name__, str(error)[:300])}

    def publish(self, repo: Path, record: batch.BatchRecord, commit: str) -> batch.RevertProgress:
        args = self.args
        out: batch.RevertProgress = {'commit': commit, 'pushed': False}
        target = f'{args.remote}/{args.branch}' if args.push else args.branch

        def prepare_notice() -> None:
            if args.state_file:
                progress = {**out, 'outcome': f'landed on {target}'}
                recovery = {**record['recovery'], 'revert': progress}
                event = event_of(args, repo, {**record, 'recovery': recovery}, self.out)
                event.pop('proof', None)  # The final report does not exist until tick returns.
                merge_core.write_json(Path(args.state_file), {'branch': args.branch, 'green': self.green,
                                                              'prepared': event}, indent=2)

        try:
            note = land(repo, args.branch, record['tip'], commit, args.remote, args.push, out, prepare_notice)
        except Escalate as error:
            return {**out, 'outcome': 'held: %s' % error}
        return {**out, 'outcome': f'landed on {target}{note}'}


def land(repo: Path, branch: str, old: str, new: str, remote: str, push: bool, out: batch.RevertProgress,
         before_move: Callable[[], None] | None = None) -> str:
    """Move the branch from the tested tip `old` to its child `new`. Every check runs before the push. The push
    lands only when the remote branch is exactly `old`, or already `new` (a run that died after its push: the
    revert commit is the same on every run). Once it lands, the revert has landed: a local checkout that then
    cannot move is a note, not an escalation."""
    if git(repo, 'rev-list', '--parents', '-n', '1', new).split()[1:] != [old]:
        raise Escalate('the revert %s is not a direct child of the tested tip %s' % (new[:12], old[:12]))
    if git(repo, 'rev-parse', 'refs/heads/' + branch) != old:
        raise Escalate('%s moved during the batch; the revert %s did not land' % (branch, new[:12]))
    listing = git(repo, 'worktree', 'list', '--porcelain')
    checked_out = [block.split('\n')[0][len('worktree '):] for block in listing.split('\n\n')
                   if 'branch refs/heads/%s' % branch in block.split('\n')]
    if checked_out and git(checked_out[0], 'status', '--porcelain', '--untracked-files=no'):
        raise Escalate('the checkout %s of %s has uncommitted changes; the revert %s did not land' % (
            checked_out[0], branch, new[:12]))
    if push:
        remote_now = git(repo, 'ls-remote', remote, 'refs/heads/' + branch).split()[:1]
        if remote_now != [new]:
            result = subprocess.run(['git', '-C', str(repo), 'push', '--porcelain',
                                     '--force-with-lease=refs/heads/%s:%s' % (branch, old), remote,
                                     '%s:refs/heads/%s' % (new, branch)], capture_output=True, text=True, timeout=300)
            if result.returncode:
                raise Escalate('%s/%s is not at the tested tip %s, or refused the push: %s' % (
                    remote, branch, old[:12], (result.stderr.strip() or result.stdout.strip())[:300]))
        out['pushed'] = True
    if before_move:
        before_move()
    try:
        if checked_out:
            git(checked_out[0], 'merge', '--ff-only', '--quiet', new)
        else:
            git(repo, 'update-ref', 'refs/heads/' + branch, new, old)
    except RuntimeError as error:
        if not push:
            raise Escalate('the local %s did not move to the revert %s: %s' % (branch, new[:12], error))
        return '; the local %s did not move (%s): run git pull --ff-only' % (branch, str(error)[:200])
    return ''


def route_of(args: RecoveryArgs) -> dict[str, object]:
    """The handback route (merge_batch.deliver) of the hook options."""
    route: dict[str, object]
    if args.hook_cmd:
        route = {'adapter': 'argv', 'argv': shlex.split(args.hook_cmd), 'cwd': str(args.repo)}
    elif args.hook_url:
        route = {'adapter': 'webhook', 'url': args.hook_url}
    else:
        adapter = args.notify_adapter
        if not adapter:
            import notify
            with suppress(OSError, ValueError):
                adapter = notify.adapter_name()
        route = {'adapter': adapter or 'stdout'}
    return {**route, 'timeout_s': args.hook_timeout, 'target': args.notify_target or args.branch}


def hand_back(args: RecoveryArgs, event: merge_batch.HandbackData, branch: str | None, green: str | None) -> int:
    """Deliver the handback and keep it in the state file until it is delivered: exit 3, else 1."""
    previous = event.get('handback')
    receipt = merge_batch.deliver(route_of(args), event, event['event'], previous.get('attempts', 0) if previous else 0)
    print('handback %s: %s%s' % (receipt['target'], 'delivered' if receipt['status'] == 'delivered' else
                                 'NOT delivered', ' (%s)' % receipt['error'] if receipt['error'] else ''),
          file=sys.stderr)
    event['handback'] = {'status': receipt['status'], 'at': receipt['at'], 'attempts': receipt['attempts'],
                         'target': receipt['target'], 'error': receipt['error']}
    delivered = receipt['status'] == 'delivered'
    write_state(args.state_file, branch, green, None if delivered else event)
    return 3 if delivered else 1


def write_state(path: str | None, branch: str | None, green: str | None,
                pending: merge_batch.HandbackData | None = None) -> None:
    """{branch, green, pending}: the last green commit, and a handback that was not delivered yet."""
    if path:
        merge_core.write_json(Path(path), {'branch': branch, 'green': green, 'pending': pending}, indent=2)


def event_of(args: RecoveryArgs, repo: Path, record: Mapping[str, object], out: Path) -> merge_batch.HandbackData:
    """The handback of a batch that is not green: the engine's event of its record, else an escalation."""
    found: batch.HandbackEvent | None = merge_batch.handback_event(record)
    if found is None:
        infra = cast(Sequence[str], record.get('infrastructure') or ())
        found = {'event': 'escalated', 'reason': cast(Optional[str], record.get('retry')) or 'the batch is %s: %s' % (
            record['verdict'], '; '.join(infra) or 'no new failure')}
    recovery = cast(batch.Recovery, record.get('recovery') or {})
    done = recovery.get('revert') or {}
    event = merge_batch.handback_data(record, found, repo=str(repo), branch=args.branch,
                                      verdict=record['verdict'], pushed=bool(done.get('pushed')),
                                      proof=str(out / 'report.json'))
    if event['event'] != 'reverted':
        event['revert_commit'] = None
    if culprit := event.get('culprit'):
        event['culprit_subject'] = git(repo, 'log', '-1', '--format=%s', culprit)
    return event


def command(namespace: argparse.Namespace) -> int:
    args = cast(RecoveryArgs, cast(object, namespace))
    repo = Path(args.repo).resolve()
    tip = git(repo, 'rev-parse', '--verify', 'refs/heads/%s^{commit}' % args.branch)
    raw = merge_core.read_json(Path(args.state_file)) if args.state_file else None
    state = cast(_State, raw or {})
    if pending := state.get('pending'):
        print('re-sending the %s handback that was not delivered' % pending['event'], flush=True)
        return hand_back(args, pending, state.get('branch'), state.get('green'))
    if (prepared := state.get('prepared')) and state.get('branch') == args.branch:
        commit = prepared.get('revert_commit')
        if commit:
            status = subprocess.run(['git', '-C', str(repo), 'merge-base', '--is-ancestor', commit, tip]).returncode
            if status == 0:
                return hand_back(args, prepared, args.branch, commit)
            if status != 1:
                print('Cannot check the saved revert. Keeping its notice for retry.', file=sys.stderr)
                return 1
    cfg, problems = config.validate(GitTree(str(repo), tip))
    if cfg is None:
        print(*config.lines(problems), sep='\n', file=sys.stderr)
        return 2
    last_green = args.last_green or state.get('green')
    last_green = git(repo, 'rev-parse', '--verify', last_green + '^{commit}') if last_green else None
    if last_green == tip:
        print('nothing new: %s %s is the last green commit' % (args.branch, tip[:12]))
        return 0
    if last_green and subprocess.run(['git', '-C', str(repo), 'merge-base', '--is-ancestor', tip, last_green]).returncode == 0:
        print('nothing new: %s %s is behind the last green commit %s; run git pull --ff-only' % (
            args.branch, tip[:12], last_green[:12]))
        return 0
    out = Path(args.out or tempfile.mkdtemp(prefix='heavy-batch-')).resolve()
    out.mkdir(parents=True, exist_ok=True)
    project = projects.Project(cfg['project'], '', 0, args.branch, str(repo),
                               tempfile.mkdtemp(prefix='run-', dir=out), 'own', {}, cfg)
    attempt = merge_batch.heavy_attempt if args.runner == 'heavy' else local_attempt
    print('batch %s %s: runner %s, proof %s' % (args.branch, tip[:12], args.runner, out), flush=True)
    record: Mapping[str, object]
    try:
        record = merge_batch.tick(project, 'refs/heads/' + args.branch, last_green, LocalForge(args, out, last_green), attempt)
    except (Escalate, TreeError, ValueError, RuntimeError, OSError, subprocess.SubprocessError, bisect.BisectError,
            revert.RevertError, verdict.VerdictError) as error:
        record = {'project': cfg['project'], 'id': 'batch-' + tip[:12], 'tip': tip, 'verdict': 'error', 'red': [],
                  'retry': '%s: %s' % (type(error).__name__, str(error)[:300])}
    if record['verdict'] in ('green', 'flaky', 'covered'):
        write_state(args.state_file, args.branch, tip)
        merge_core.write_json(out / 'report.json', {'event': 'green', 'proof_detail': record}, indent=2)
        print('%s: %s %s' % (record['verdict'], args.branch, tip[:12]))
        return 0
    event = event_of(args, repo, record, out)
    merge_core.write_json(out / 'report.json', {**event, 'proof_detail': record,
                                                'completedAt': datetime.now(timezone.utc).isoformat()}, indent=2)
    green = event.get('revert_commit') or last_green
    write_state(args.state_file, args.branch, green, event)
    print(merge_batch.summary(event), flush=True)
    return hand_back(args, event, args.branch, green)


def arguments(p: argparse.ArgumentParser) -> None:
    p.add_argument('--repo', default='.', help='the Git checkout (default: here)')
    p.add_argument('--branch', default='main', help='the branch whose tip is tested; its local ref is used')
    p.add_argument('--last-green', help='the newest commit known green (default: the state file, else the root)')
    p.add_argument('--state-file', help='a JSON file that keeps the last green commit between runs')
    p.add_argument('--runner', choices=['local', 'heavy'], default='local')
    p.add_argument('--parallel', type=int, default=1, help='suites and bisect probes that run at the same time')
    p.add_argument('--out', help='the folder for logs and report.json (default: a new temporary folder)')
    p.add_argument('--apply-revert', action='store_true', help='commit, test and land the revert of the culprit')
    p.add_argument('--push', action='store_true', help='also push the revert to --remote (never with force)')
    p.add_argument('--remote', default='origin')
    p.add_argument('--hook-cmd', help='the handback command: {text}, {json}, {target}, {channel} are replaced')
    p.add_argument('--hook-url', help='the handback webhook: it gets a POST of {channel, target, text, data}')
    p.add_argument('--hook-timeout', type=float, default=600)
    p.add_argument('--notify-adapter', help='stdout, webhook, argv or a module name (default: notify.adapter)')
    p.add_argument('--notify-target', help='the target of the handback (default: the branch)')
    p.set_defaults(func=command)
