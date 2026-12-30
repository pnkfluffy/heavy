#!/usr/bin/python3
"""ci: the shared CI engine: config, validation, dry plans and the land kit's batch verdict.

usage:
  cli.py validate (--tree DIR | --repo REPO [--ref REF]) [--project P] [--file FILE] [--json]
  cli.py validate-config (--tree DIR | --repo REPO [--ref REF]) [--project P] [--file FILE] [--json]
  cli.py plan gate|batch (--tree DIR | --repo REPO [--ref REF]) [--changed PATH ...]
  cli.py verdict --project P --parts DIR --plan FILE --jobs FILE --record FILE [--retried N,..] [--repo DIR]
                 [--github-output FILE]   the engine's batch verdict instead of the kit's
  cli.py enroll OWNER/REPO [--site FILE] [--project P] [--branch B] [--repo-id N] [--tree DIR] [--checkout PATH]
                [--own-gate] [--replace]   write the project's row into the site file
  cli.py batch [--repo DIR] [--branch B] [--last-green SHA] [--state-file FILE] [--runner local|heavy]
              [--apply-revert [--push]] [--hook-cmd CMD | --hook-url URL | --notify-adapter NAME]
              the post-merge batch of a branch: bisect, revert and a handback on red (recover.py)
  cli.py rules                      the fixed engine rules
  cli.py explain NAME               what a problem code (E-BUDGET) or a config key (gate.checks.seconds) means

exit codes: 0 ok, 1 error, 2 config invalid (`batch`: 3 red)
No command has an effect on a project (no push, no revert, no deploy, no message), except `verdict`: it rewrites
the kit's verdict record and step outputs, which the kit then publishes. `enroll` writes one row of the site file.
`batch` sends its handback, and with --apply-revert lands a tested revert on the branch (--push: on the remote).
"""
from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping, Sequence
import json
import os
import signal
import subprocess
import sys
from pathlib import Path
from typing import cast

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.dont_write_bytecode = True


def kit_stands(error: BaseException) -> int:
    detail = 'The optional verdict adapter is not installed.' if (
        isinstance(error, ModuleNotFoundError) and error.name in ('adapters', 'adapters.kit_verdict')
    ) else str(error)
    print('ENGINE VERDICT FAILED (live mode): %s: %s; the kit verdict stands' % (type(error).__name__, detail))
    return 0


try:
    from engine import config, object_map, plans, projects, rules
    from engine.tree import FolderTree, GitHubTree, GitTree, Tree, TreeError, gh_api
    import recover
except Exception as error:
    if __name__ == '__main__' and sys.argv[1:2] == ['verdict']:
        sys.exit(kit_stands(error))
    raise


def tree_of(tree: str | None, repo: str | None, ref: str | None) -> Tree:
    if tree:
        return FolderTree(tree)
    if repo:
        return GitTree(repo, ref or 'HEAD')
    raise TreeError('name --tree DIR or --repo REPO')


def read_config(tree: Tree, file: str | None, project: str | None = None) -> tuple[plans.Config | None, list[config.Problem]]:
    return config.validate(tree, project, text=Path(file).read_text() if file else None)


def cmd_validate(*, tree: str | None, repo: str | None, ref: str | None, file: str | None,
                 project: str | None, as_json: bool, invalid_exit: int) -> int:
    source = tree_of(tree, repo, ref)
    cfg, problems = read_config(source, file, project)
    if as_json:
        print(json.dumps({'tree': source.label, 'valid': not problems, 'problems': problems}, indent=2))
    elif cfg is None:
        print('invalid: ' + source.label)
        print(*config.lines(problems), sep='\n')
    else:
        gate = plans.gate(cfg)
        print('valid: %s (%s); gate plan %d/%d s worst case, %d steps; batch %d suite(s)' % (
            source.label, cfg['project'], gate['seconds'], gate['budgetSeconds'], len(gate['steps']),
            len(cfg['batch']['suites'])))
    return 0 if not problems else invalid_exit


def cmd_plan(*, stage: str, tree: str | None, repo: str | None, ref: str | None,
             file: str | None, changed: list[str] | None) -> int:
    cfg, problems = read_config(tree_of(tree, repo, ref), file)
    if cfg is None:
        print(*config.lines(problems), sep='\n', file=sys.stderr)
        return 2
    plan = plans.gate(cfg, changed or None) if stage == 'gate' else plans.batch(cfg)
    print(json.dumps(plan, indent=2, sort_keys=True))
    return 0


def verdict_input(source: str | None, default: object) -> object:
    if source is None:
        return default
    path = Path(source)
    if not path.is_file():
        raise ValueError(f'expected a verdict input file at {source}')
    return cast(object, json.loads(path.read_text()))


def cmd_verdict(*, project: str, parts: str, plan: str | None, jobs: str | None, record: str, repo: str,
                github_output: str | None) -> int:
    try:
        from adapters.kit_verdict import prepare_verdict, publish, withdraw
        raw_plan = verdict_input(plan, {})
        raw_jobs = verdict_input(jobs, [])
        if not isinstance(raw_plan, dict):
            raise ValueError('expected a plan object')
        plan_data = cast(dict[str, object], raw_plan)
        if not isinstance(raw_jobs, list):
            raise ValueError('expected a list of jobs')
        job_data = cast(list[object], raw_jobs)
        if not all(isinstance(job, dict) for job in job_data):
            raise ValueError('expected a job object for each entry')
        side, files = prepare_verdict(project, parts, plan_data, job_data, record, repo=repo, github_output=github_output)
    except (Exception, KeyboardInterrupt) as error:
        return kit_stands(error)
    receipt = Path(record)
    try:
        publish(receipt.parent, files)
        return report_verdict(project, side)
    except (Exception, KeyboardInterrupt) as error:
        withdraw(receipt, github_output)
        print('ENGINE VERDICT FAILED (live mode): %s: %s' % (type(error).__name__, error), file=sys.stderr)
        return 1


def report_verdict(project: str, side: Mapping[str, object]) -> int:
    engine, kit = object_map(side['engine']), object_map(side['kit'])
    differences = cast(list[dict[str, str]], side['differences'])
    print('engine verdict %s (live): %s (red %s, flaky %s); kit: %s; %s' % (
        project, engine['verdict'], engine['red'], engine['flaky'], kit['verdict'],
        'DIFFERENT: ' + '; '.join(d['kind'] for d in differences) if differences else 'same'), flush=True)
    return 0


def cmd_enroll(*, repo: str, site: str | None, project: str | None, branch: str | None, repo_id: int | None,
               tree: str | None, checkout: str | None, own_gate: bool, replace: bool) -> int:
    settings = projects.site_config()
    site_path = Path(os.path.realpath(site or settings.source()))
    system = settings.system()
    beside = system.sibling(str(site_path))
    path, section = (Path(beside), 'projects') if beside else (site_path, 'enrolled')
    system.refuse_release(path)
    data = settings.load(str(site_path))
    branch = branch or gh_api('repos/' + repo, '--jq', '.default_branch').strip()
    source = FolderTree(tree) if tree else GitHubTree(repo, branch)
    try:
        name = projects.read(project, branch, source)['project']
    except projects.ProjectError as error:
        print('not enrolled: %s has no valid project file' % source.label)
        print(*config.lines(error.problems), sep='\n')
        return 2
    row: dict[str, object] = {'github': repo, 'repo_id': repo_id or int(gh_api('repos/' + repo, '--jq', '.id')),
                               'branch': branch}
    if checkout:
        row['checkout'] = checkout
    if own_gate:
        row['gate'] = 'own'
    old = cast(dict[str, dict[str, object]], data['enrolled']).get(name)
    row.update((key, value) for key, value in (old or {}).items() if key in ('resources', 'type') or key.startswith('_'))
    settings.enrolled({**data, 'enrolled': {name: row}})
    enrolled = cast(dict[str, dict[str, str]], settings.table('enrolled', data=data))
    duplicates = [n for n, r in enrolled.items() if n != name and r.get('github', '').lower() == repo.lower()]
    if duplicates:
        raise ValueError('%s is already enrolled as %s' % (repo, duplicates[0]))
    if old == row:
        print('already enrolled: ' + name)
    elif old is not None and not replace:
        raise ValueError('%s is enrolled with another row (%s); --replace writes this one'
                         % (name, json.dumps(old, sort_keys=True)))
    else:
        written = {'repo': row['github'], **{k: v for k, v in row.items() if k != 'github'}} if beside else row
        system.write(str(path), [((section, name), written)], system=bool(beside))
        print('enrolled %s in %s' % (name, path))
    print(json.dumps({name: row}, indent=2))
    return 0


def cmd_rules() -> int:
    print(json.dumps(rules.RULES, indent=2, sort_keys=True))
    return 0


def cmd_explain(*, name: str) -> int:
    meaning = config.explain(name)
    if meaning is None:
        print('unknown problem code or config key: ' + name, file=sys.stderr)
        return 1
    print(meaning)
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog='ci', description=(__doc__ or '').split('\n')[0])
    sub = parser.add_subparsers(dest='command', required=True)

    def tree_args(p: argparse.ArgumentParser) -> None:
        p.add_argument('--tree')
        p.add_argument('--repo')
        p.add_argument('--ref')
        p.add_argument('--file', help='check this file instead of .ci/factory.json of the tree')

    for name, invalid_exit in (('validate', 2), ('validate-config', 1)):
        p = sub.add_parser(name)
        tree_args(p)
        p.add_argument('--project')
        p.add_argument('--json', dest='as_json', action='store_true')
        p.set_defaults(func=cmd_validate, invalid_exit=invalid_exit)
    p = sub.add_parser('plan')
    p.add_argument('stage', choices=['gate', 'batch'])
    tree_args(p)
    p.add_argument('--changed', nargs='*')
    p.set_defaults(func=cmd_plan)
    p = sub.add_parser('verdict')
    p.add_argument('--project', required=True)
    p.add_argument('--parts', required=True)
    p.add_argument('--plan')
    p.add_argument('--jobs')
    p.add_argument('--record', required=True)
    p.add_argument('--repo', default='.')
    p.add_argument('--github-output')
    p.set_defaults(func=cmd_verdict)
    p = sub.add_parser('enroll')
    p.add_argument('repo', metavar='OWNER/REPO')
    p.add_argument('--site', help='the site file (default: the one this installation reads)')
    p.add_argument('--project', help='refuse a project file with another project id')
    p.add_argument('--branch', help="the project's branch (default: the repository's default branch)")
    p.add_argument('--repo-id', type=int, help='the GitHub repository id (default: read from GitHub)')
    p.add_argument('--tree', help='a checkout of the branch to read the project file from (default: GitHub)')
    p.add_argument('--checkout', help='the controller checkout, when it is not <pipeline.checkouts>/<project>')
    p.add_argument('--own-gate', action='store_true', help="the project's own tool gates it, not the PR gate")
    p.add_argument('--replace', action='store_true', help='overwrite a different row of the same project')
    p.set_defaults(func=cmd_enroll)
    sub.add_parser('rules').set_defaults(func=cmd_rules)
    p = sub.add_parser('explain')
    p.add_argument('name', metavar='NAME')
    p.set_defaults(func=cmd_explain)
    recover.arguments(sub.add_parser('batch', help='the post-merge batch with bisect, revert and a handback'))
    namespace = parser.parse_args(argv)
    options = dict(cast(Mapping[str, object], vars(namespace)))
    run = cast(Callable[..., int], options.pop('func'))
    try:
        return recover.command(namespace) if options.pop('command') == 'batch' else run(**options)
    except (TreeError, OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        print('error: ' + str(error), file=sys.stderr)
        return 1


if __name__ == '__main__':
    if sys.argv[1:2] == ['verdict']:
        signal.signal(signal.SIGTERM, signal.default_int_handler)
    sys.exit(main())
