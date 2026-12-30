"""Validate a project file and return the normalized configuration or ordered problems."""
from __future__ import annotations

import json
import re
from collections.abc import Container, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Literal, TypedDict, Union, cast

from . import globs, object_map, plans
from .plans import Adapter, Check, Config
from .rules import get as rule
from .schemacheck import Checker
from .tree import TreeError

if TYPE_CHECKING:
    from .tree import Tree

SchemaNode = TypedDict('SchemaNode', {
    '$ref': str, 'properties': dict[str, 'SchemaNode'], 'items': 'SchemaNode', 'description': str,
    'allOf': list['SchemaNode'], 'oneOf': list['SchemaNode'],
}, total=False)
Problem = TypedDict('Problem', {'code': str, 'at': str, 'message': str})

CONFIG_PATH = '.ci/factory.json'
CODES = {
    'E-JSON': 'the file is not valid JSON',
    'E-MISSING': 'the file is not in the tree',
    'E-SCHEMA': 'a key or value does not follow the schema (unknown key, wrong type, missing key)',
    'E-PROJECT': 'project differs from the enrollment, or neither the file nor the enrollment names it',
    'E-VERSION': 'version is not 2; a version 1 file gets "project config is version 1: rebase on main"',
    'E-SIZE': 'the file is over 256 KiB',
    'E-BUDGET': 'the gate plan or a budget is over the limit',
    'E-LANDING': 'admission plus gate is over the landing budget',
    'E-PATH': 'a named file or script is not in the tree',
    'E-SCRIPT': 'npm run X names no script of package.json',
    'E-TOOLCHAIN': 'a step needs a missing toolchain key',
    'E-USE': 'use names no test adapter',
    'E-ID': 'an id is used twice',
    'E-DEFER': 'a deferred check is still a gate check',
    'E-GLOB': 'a glob does not compile',
    'E-PLACEHOLDER': 'a {name} placeholder is not allowed there',
    'E-FORBIDDEN': ('a command calls heavy or passes a placement flag (rule config.forbiddenArgs), or a step env '
                    'names a factory or loader variable (rules config.forbiddenEnvPrefixes and config.loaderEnv*)'),
    'E-OUTPUTS': 'two generators own the same file',
    'E-RELEASE': 'the release keys do not fit the driver',
    'E-TYPE': 'the batch suites or the release select do not fit the project type (batch or direct)',
    'E-PLAN': 'the dry plan is empty',
    'E-TREE': 'the tree cannot be read',
}
SCHEMA_FILE = Path(__file__).resolve().parent / 'schema' / 'factory.v2.schema.json'
SCHEMA = cast(SchemaNode, json.loads(SCHEMA_FILE.read_text()))
SCHEMA_CHECKER = Checker(SCHEMA)
VERSION = 2
MAX_BYTES = 256 * 1024
PLACEHOLDER = re.compile(r'(?<!\$)\{([A-Za-z_]+)\}')   # ${x} is a JS template, not a placeholder
CHECK_PLACEHOLDERS = {'base', 'head', 'files', 'out', 'temp'}
ADAPTER_PLACEHOLDERS = CHECK_PLACEHOLDERS | {'n', 'total', 'report', 'workers'}
INTERPRETERS = {'node', 'python3', 'bash', 'sh', 'zsh', 'tsx'}
INLINE = {'-e', '--eval', '-c', '-p', '--print'}      # inline code: no script file to check
# Paths that a checkout gets from the install step, not from Git.
INSTALLED = ('node_modules/',)
COMMAND_TOOLS: dict[str, tuple[str, ...]] = {
    **dict.fromkeys(('node', 'nodejs', 'npm', 'pnpm', 'yarn', 'corepack'), ('node',)),
    **dict.fromkeys(('npx', 'tsx', 'tsc', 'vitest', 'jest', 'eslint', 'oxlint', 'wrangler'), ('node', 'install')),
}
PACKAGE_RUNNERS = {'npm', 'pnpm', 'yarn'}
PACKAGE_RUN_COMMANDS = {'run', 'run-script', 'exec', 'test', 'start', 'stop', 'restart'}
NO_NODE = ' needs a Node version in .node-version, .nvmrc or package.json engines.node'
FACTORY_ENV = ': placement, trust and secrets belong to the factory and the site'
PathRule = Union[Literal['file', 'folder', 'glob', 'test', 'source', 'revert'],
                 dict[str, 'PathRule'], tuple['PathRule']]
RELATED_PATHS: PathRule = {
    'map': ({'from': 'source'},), 'extra': ({'inputs': ('glob',), 'tests': ('test',)},),
}
ROOT_PATHS: PathRule = {'roots': ('folder',), 'reads': 'file'}
PROJECT_PATHS: PathRule = {
    'revert': {'neverAuto': ('revert',), 'confirmOnly': ('revert',)},
    'repo': {'docsOnly': ('glob',)}, 'toolchain': {'installKey': ('file',)},
}
WORKER_PATHS: PathRule = {'worker': {'config': 'file'}, 'assets': {'root': 'folder', 'excludes': ('glob',)}}


def explain(name: str) -> str | None:
    """Describe a problem code or a config key path."""
    if name in CODES:
        return CODES[name]
    node: SchemaNode = SCHEMA
    for part in filter(None, re.split(r'[./]', name)):
        child = next((props[part] for branch in schema_branches(node)
                      if (props := branch.get('properties')) and isinstance(props.get(part), dict)), None)
        if child is None:
            return None
        node = child
    return node.get('description')


def schema_branches(node: SchemaNode) -> list[SchemaNode]:
    node = schema_ref(node)
    return [branch for part in (node, schema_ref(node.get('items') or {}))
            for branch in (part, *map(schema_ref, (part.get('allOf') or []) + (part.get('oneOf') or [])))]


def schema_ref(node: SchemaNode) -> SchemaNode:
    while '$ref' in node:
        node = cast(SchemaNode, SCHEMA_CHECKER.resolve(node['$ref']))
    return node


def problem(code: str, at: str, message: str) -> Problem:
    return {'code': code, 'at': at, 'message': message}


def lines(problems: Iterable[Problem]) -> list[str]:
    return ['%s %s: %s' % (p['code'], p['at'], p['message']) for p in problems]


def factory_env(name: str) -> bool:
    return re.fullmatch(r'[A-Z_][A-Z0-9_]*', name) is not None and name.startswith(
        tuple(rule('config.forbiddenEnvPrefixes')))


def loader_env(name: str) -> bool:
    return name in rule('config.loaderEnvNames') or name.startswith(tuple(rule('config.loaderEnvPrefixes')))


def env_refusal(name: str) -> str | None:
    if factory_env(name):
        return FACTORY_ENV
    if loader_env(name):
        return ': it chooses the code an interpreter or loader runs; set it in run with /usr/bin/env'
    return None


def check_version(data: object) -> list[Problem]:
    version = object_map(data).get('version')
    if version == VERSION:
        return []
    message = ('project config is version 1: rebase on main' if version == 1 else
               f'{json.dumps(version)} is not a known version; this factory reads version {VERSION} only')
    return [problem('E-VERSION', '/version', message)]


RETIRED = {'batch': {'checks', 'nightly'}, 'revert': {'gateProfile'}}
RETIRED_SUITE = {'shards', 'select'}


def omit_keys(node: object, keys: set[str]) -> object:
    if not isinstance(node, dict):
        return node
    fields = cast(dict[str, object], node)
    return {key: value for key, value in fields.items() if key not in keys}


def without_retired(data: object) -> object:
    """Omit retired keys before schema validation."""
    if not isinstance(data, dict):
        return data
    fields = cast(dict[str, object], data)
    clean = {key: omit_keys(value, RETIRED[key]) if key in RETIRED else value for key, value in fields.items()}
    batch = clean.get('batch')
    if isinstance(batch, dict):
        batch = cast(dict[str, object], batch)
        if isinstance(suites := batch.get('suites'), list):
            batch['suites'] = [omit_keys(item, RETIRED_SUITE) for item in cast(list[object], suites)]
        elif isinstance(suites, dict) and '*' in suites:
            malformed = cast(dict[str, object], suites)
            batch['suites'] = {**malformed, '*': omit_keys(malformed['*'], RETIRED_SUITE)}
    return clean


def check_schema(data: object) -> list[Problem]:
    return check_version(data) or [problem('E-SCHEMA', at, message) for at, message in SCHEMA_CHECKER.errors(data)]


CHECK_DEFAULTS = {'when': 'always', 'seconds': 60}


def with_defaults(data: Mapping[str, object], project: str | None = None,
                  branch: str | None = None) -> dict[str, object]:
    """Fill absent keys in a schema-checked project file."""
    def checks(value: object) -> list[dict[str, object]]:
        return [{**CHECK_DEFAULTS, **item} for item in cast(list[dict[str, object]], value)]

    raw_gate = cast(dict[str, object], data['gate'])
    gate: dict[str, object] = {'budgetSeconds': rule('gate.maxBudgetSeconds'), **raw_gate, 'checks': checks(raw_gate['checks'])}
    if 'smoke' in raw_gate:
        gate['smoke'] = {**CHECK_DEFAULTS, **cast(dict[str, object], raw_gate['smoke'])}
    enrolled = {'project': project} if project else {}
    repo = {**({'branch': branch} if branch else {}),
            **cast(dict[str, object], data.get('repo', {}))}
    land = cast(dict[str, object], data.get('land', {}))
    return {'toolchain': {}, 'batch': {'suites': []}, 'revert': {'neverAuto': []}, 'release': {'driver': 'none'},
            **enrolled, **data, 'repo': repo, 'gate': gate,
            **({'land': dict(land, admission=checks(land['admission']))} if 'admission' in land else {})}


def checks_of(cfg: Config) -> Iterable[tuple[str, Check, Literal['gate', 'batch']]]:
    for role, prefix, checks in plans.gate_sections(cfg):
        for i, check in enumerate(checks):
            yield prefix if role == 'smoke' else f'{prefix}/{i}', check, 'gate'
    for i, check in enumerate(cfg['batch']['suites']):
        yield f'/batch/suites/{i}', check, 'batch'


def read_package(tree: Tree) -> Mapping[str, object]:
    text = tree.read('package.json')
    try:
        return cast(Mapping[str, object], json.loads(text if text is not None else ''))
    except ValueError:
        return {'scripts': None}


def tree_node(tree: Tree, package: Mapping[str, object] | None = None) -> str | None:
    for rel in ('.node-version', '.nvmrc'):
        if spec := (tree.read(rel) or '').strip():
            return spec
    try:
        engines = (read_package(tree) if package is None else package).get('engines')
    except (ValueError, AttributeError):
        return None
    node = object_map(engines).get('node')
    return (node.strip() or None) if isinstance(node, str) else None


def unknown_placeholders(arg: str, allowed: set[str]) -> Iterable[str]:
    return (name for name in (match[1] for match in PLACEHOLDER.finditer(arg)) if name not in allowed)


def command_target(head: str, args: Sequence[str]) -> str | None:
    python = re.fullmatch(r'python(?:3(?:\.[0-9]+)?)?', head.rsplit('/', 1)[-1])
    if python or head in INTERPRETERS:
        inline = INLINE | {'-m'} if python else INLINE
        return None if inline.intersection(args) else next((arg for arg in args if not arg.startswith('-')), None)
    return head if '/' in head and not head.startswith('/') else None


def command_tools(argv: Sequence[str]) -> set[str]:
    if not argv:
        return set()
    executable = argv[0].rsplit('/', 1)[-1]
    need = set(COMMAND_TOOLS.get(executable, ()))
    package_run = executable in PACKAGE_RUNNERS and len(argv) > 1 and argv[1] in PACKAGE_RUN_COMMANDS
    return need | {'install'} if package_run or any(arg.removeprefix('./').startswith(INSTALLED) for arg in argv) else need


def adapter_commands(adapter: Adapter, tail: Sequence[str] = ()) -> tuple[list[str], list[str]]:
    return [*adapter['command'], *tail], adapter.get('listCommand', [])


RELEASE_SELECT = {'batch': 'green-batch-head', 'direct': 'merge-head'}


def check_type(cfg: Config, out: list[Problem]) -> None:
    inferred = 'batch' if cfg['batch']['suites'] else 'direct'
    kind = cfg.get('type') or inferred
    if 'type' not in cfg:
        out.append(problem('E-TYPE', '/type', 'needs "batch" or "direct"'))
    if kind != inferred:
        out.append(problem('E-TYPE', '/batch', 'a batch project needs batch.suites' if kind == 'batch' else
                           'a direct project has no merge batch: move the suites to gate.defer or make the type "batch"'))
    if (select := cfg['release'].get('select')) and select != RELEASE_SELECT[kind]:
        out.append(problem('E-TYPE', '/release/select', 'a %s project releases "%s"' % (kind, RELEASE_SELECT[kind])))


@dataclass(frozen=True)
class Checks:
    tree: Tree
    scripts: Container[str] | None
    tools: Mapping[str, object]
    adapters: Mapping[str, Adapter]
    out: list[Problem]
    seen: dict[tuple[str, str], str] = field(default_factory=dict)

    def add_problem(self, code: str, at: str, message: str) -> None:
        self.out.append(problem(code, at, message))

    def placeholders(self, argv: Sequence[str], at: str, allowed: set[str]) -> None:
        forbidden = set(rule('config.forbiddenArgs'))
        names = ', '.join('{' + name + '}' for name in sorted(allowed))
        for index, arg in enumerate(argv):
            where = f'{at}/{index}'
            for name in unknown_placeholders(arg, allowed):
                self.add_problem('E-PLACEHOLDER', where, f'{{{name}}} is not a placeholder here (allowed: {names})')
            flag, separator, _ = arg.partition('=')
            if flag in forbidden:
                self.add_problem('E-FORBIDDEN', where, arg + ': placement belongs to the factory; declare needs instead')
            elif separator and factory_env(flag):
                self.add_problem('E-FORBIDDEN', where, flag + FACTORY_ENV)

    def argv(self, argv: Sequence[str], at: str, allowed: set[str] = CHECK_PLACEHOLDERS) -> None:
        if not argv:
            return
        self.placeholders(argv, at, allowed)
        head, args = argv[0], argv[1:]
        if head in ('heavy', 'ciq') or head.endswith('/heavy'):
            self.add_problem('E-FORBIDDEN', at + '/0', f'a project command never calls {head} itself; the engine places every step')
        elif head == 'npm' and len(args) >= 2 and args[0] == 'run':
            if self.scripts is None:
                self.add_problem('E-SCRIPT', at, 'npm run needs a package.json with scripts')
            elif args[1] not in self.scripts:
                self.add_problem('E-SCRIPT', at + '/2', f'package.json has no script "{args[1]}"')
        elif (target := command_target(head, args)) and not (target.startswith('/')
                or PLACEHOLDER.search(target) or target.removeprefix('./').startswith(INSTALLED)):
            self.file(target, at)

    def toolchain(self, at: str, step: str, commands: Iterable[Sequence[str]], adapter: str | None = None) -> None:
        required = set({'node-files': ('node',), 'vitest-json': ('node', 'install')}.get(adapter or '', ()))
        required.update(*map(command_tools, commands))
        for key in sorted(required - self.tools.keys()):
            self.add_problem('E-TOOLCHAIN', at, step + (NO_NODE if key == 'node' else ' needs /toolchain/' + key))

    def command(self, argv: Sequence[str], at: str, step: str, allowed: set[str] = CHECK_PLACEHOLDERS,
                *, toolchain_at: str | None = None) -> None:
        self.argv(argv, at, allowed)
        self.toolchain(at if toolchain_at is None else toolchain_at, step, (argv,))

    def file(self, rel: str, at: str, folder: bool = False) -> None:
        if rel and not self.tree.exists(rel.rstrip('/') if folder else rel):
            self.add_problem('E-PATH', at, rel + ' is not in the tree')

    def glob(self, pattern: str, at: str) -> None:
        try:
            globs.compile_glob(globs.split_rule(pattern)[0])
        except globs.GlobError as error:
            self.add_problem('E-GLOB', at, str(error))

    def paths(self, value: object, shape: PathRule, at: str) -> None:
        """Check ordered paths in a schema-validated value."""
        if isinstance(shape, dict):
            if not isinstance(value, dict):
                return
            fields = cast(Mapping[str, object], value)
            for key, child in shape.items():
                if key in fields:
                    self.paths(fields[key], child, f'{at}/{key}')
        elif isinstance(shape, tuple):
            for i, item in enumerate(cast(Sequence[object], value)):
                self.paths(item, shape[0], f'{at}/{i}')
        elif shape in ('file', 'folder'):
            self.file(cast(str, value), at, folder=shape == 'folder')
        elif shape == 'test':
            self.extra_test(cast(str, value), at)
        elif shape == 'revert':
            self.glob(cast(dict[str, str], value)['glob'], at)
        else:
            self.glob(cast(str, value), at + '/0' if shape == 'source' else at)

    def extra_test(self, test: str, at: str) -> None:
        if not any(c in test for c in '*?{['):
            self.file(test, at)
            return
        self.glob(test, at + '/0')
        if not any(o['at'] == at for o in self.out) and not any(map(globs.matcher([test]), self.tree.files())):
            self.add_problem('E-PATH', at, test + ' matches no file in the tree')

    def identifier(self, namespace: str, name: str, at: str) -> None:
        if (previous := self.seen.setdefault((namespace, name), at)) != at:
            self.add_problem('E-ID', at + '/id', f'"{name}" is also used at {previous}')

    def check_use(self, name: str, at: str, step: str, flags: Sequence[str] | None = None) -> None:
        adapter = self.adapters.get(name)
        if adapter is None:
            self.add_problem('E-USE', at + '/use', f'no test adapter "{name}" in /tests')
        if flags is not None:
            self.argv(['__use__', *flags], at + '/run')
        if adapter:
            self.toolchain(at, step, adapter_commands(adapter, flags or ()), adapter['adapter'])

    def check(self, at: str, check: Check) -> None:
        out = self.out
        out.extend(problem('E-FORBIDDEN', f'{at}/env/{name}', name + reason)
                   for name in check.get('env', {}) if (reason := env_refusal(name)))
        run = check.get('run', [])
        if 'use' in check:
            self.check_use(check['use'], at, check['id'], run)
        elif run:
            self.command(run, at + '/run', check['id'], toolchain_at=at)
        else:
            out.append(problem('E-SCHEMA', at, 'needs "run" (an argv array) or "use" (a test adapter)'))
        self.paths(check, {'when': {'changed': ('glob',)}, 'files': ('glob',)}, at)
        if prepare := cast(Mapping[str, object], check).get('prepare'):
            self.command(cast(Sequence[str], prepare), at + '/prepare', check['id'] + ' prepare', toolchain_at=at)
        baseline = check.get('baseline')
        if baseline:
            if baseline['kind'] == 'count-file':
                self.file(baseline['file'], at + '/baseline/file')
            elif check.get('inheritable') is False:
                out.append(problem('E-SCHEMA', at, 'rerun-on-base contradicts "inheritable": false'))

    def check_adapters(self) -> None:
        for name, adapter in self.adapters.items():
            at = '/tests/' + name
            for key, argv in zip(('command', 'listCommand'), adapter_commands(adapter)):
                self.argv(argv, f'{at}/{key}', ADAPTER_PLACEHOLDERS)
            flags = (('shardFlags', adapter.get('shardFlags', [])), ('reportFlags', adapter.get('reportFlags', [])))
            for key, args in flags:
                for index, arg in enumerate(args):
                    self.out.extend(problem('E-PLACEHOLDER', f'{at}/{key}/{index}', '{' + flag + '} is unknown')
                                    for flag in unknown_placeholders(arg, ADAPTER_PLACEHOLDERS))

    def check_gate(self, cfg: Config) -> None:
        gate = cfg['gate']
        for at, check, namespace in checks_of(cfg):
            self.identifier(namespace, check['id'], at)
            self.check(at, check)
        if 'tests' in gate:
            tests = gate['tests']
            self.check_use(tests['use'], '/gate/tests', 'gate tests')
            select = tests['select']
            self.paths(select, RELATED_PATHS if select['kind'] == 'related-name' else ROOT_PATHS, '/gate/tests/select')
        self.out.extend(problem('E-DEFER', f'/gate/defer/{index}', '"' + entry['id']
                                + '" is deferred to the batch but still a gate check')
                        for index, entry in enumerate(gate.get('defer', []))
                        if ('gate', entry['id']) in self.seen.keys() - {('gate', 'tests')})

    def check_parts(self, cfg: Config) -> None:
        for i, suite in enumerate(cfg['batch']['suites']):
            if parts := suite.get('parts'):
                at = f'/batch/suites/{i}/parts'
                if not suite.get('run') or 'use' in suite or suite.get('trees'):
                    self.add_problem('E-SCHEMA', at, 'parts need a full run command on a single tree')
                self.command(parts['run'], at + '/run', suite['id'], {'n', 'total'})
                names = {match[1] for arg in parts['run'] for match in PLACEHOLDER.finditer(arg)}
                if not {'n', 'total'} <= names:
                    self.add_problem('E-PLACEHOLDER', at + '/run', 'parts need both {n} and {total}')

    def check_generation(self, cfg: Config) -> None:
        owners: dict[str, str] = {}
        for index, gen in enumerate(cfg.get('generated', [])):
            at, name = f'/generated/{index}', gen['id']
            self.identifier('generated', name, at)
            self.command(gen['generator'], at + '/generator', name + ' generator')
            if 'check' in gen:
                self.command(gen['check'], at + '/check', name + ' check')
            self.paths(gen, {'inputs': ('glob',)}, at)
            for rel in gen['outputs']:
                if not rel.endswith('/') and rel in owners:
                    self.out.append(problem('E-OUTPUTS', at + '/outputs', rel + ' is also an output of ' + owners[rel]
                                            + '; one file has one generator (a shared folder is allowed)'))
                owners.setdefault(rel, name)

    def check_paths(self, cfg: Config) -> None:
        self.paths(cfg, PROJECT_PATHS, '')
        if 'install' in self.tools:
            self.command(cast(list[str], self.tools['install']), '/toolchain/install', 'install step', set())
        elif self.tools.get('installKey'):
            self.add_problem('E-TOOLCHAIN', '/toolchain/installKey', 'installKey needs /toolchain/install')
        for i, suite in enumerate(cfg.get('lifecycle', {'suites': []})['suites']):
            self.identifier('lifecycle', suite['id'], f'/lifecycle/suites/{i}')
        for i, entry in enumerate(cfg['batch'].get('skipExceptions', [])):
            at = f'/batch/skipExceptions/{i}'
            self.file(entry['file'], at + '/file')
            self.identifier('skipException', entry['file'], at)

    def check_release(self, release: Mapping[str, object]) -> None:
        driver = release['driver']
        required = {'cloudflare-worker': ('select', 'worker', 'assets', 'liveCheck', 'migrations', 'rollback'),
                    'external': ('select',)}
        for key in required.get(cast(str, driver), ()):
            if key not in release:
                self.add_problem('E-RELEASE', '/release', f'driver {driver} needs "{key}"')
        if driver == 'cloudflare-worker':
            self.paths(release, WORKER_PATHS, '/release')
            if 'gateOnly' in release:
                self.add_problem('E-RELEASE', '/release/gateOnly', 'gateOnly is for driver external')
        elif driver == 'external':
            for key in ('worker', 'assets', 'build', 'schedule', 'cron'):
                if key in release:
                    self.add_problem('E-RELEASE', f'/release/{key}',
                               f'the project kit releases (driver external); {key} is for driver cloudflare-worker')
        elif release.keys() - {'driver'}:
            self.add_problem('E-RELEASE', '/release', 'driver none takes no other key')
        self.paths(release, {'migrations': {'paths': ('glob',)}}, '/release')


def semantic(cfg: Config, tree: Tree, project: str | None = None) -> list[Problem]:
    out: list[Problem] = []
    if project and cfg['project'] != project:
        out.append(problem('E-PROJECT', '/project', f'is "{cfg["project"]}", the enrollment is "{project}"'))
    limit = rule('gate.maxBudgetSeconds')
    if cfg['gate']['budgetSeconds'] > limit:
        out.append(problem('E-BUDGET', '/gate/budgetSeconds', f'the gate budget is at most {limit} s'))
    package = read_package(tree)
    scripts = cast('Container[str] | None', package.get('scripts', {}))
    tools = dict(cfg['toolchain'], node=spec) if (spec := tree_node(tree, package)) else cfg['toolchain']
    context = Checks(tree, scripts, tools, cfg.get('tests', {}), out)
    context.check_adapters()
    context.check_gate(cfg)
    context.check_parts(cfg)
    context.check_paths(cfg)
    context.check_generation(cfg)
    check_type(cfg, out)
    context.check_release(cfg['release'])
    return out


def dry_plan(cfg: Config) -> list[Problem]:
    out: list[Problem] = []
    worst = plans.gate(cfg)
    seconds, budget, admission = worst['seconds'], worst['budgetSeconds'], worst['admissionSeconds']
    landing_limit = worst['limits']['landing']
    if not worst['steps']:
        out.append(problem('E-PLAN', '/gate', 'the gate plan is empty'))
    if seconds > budget:
        out.append(problem('E-BUDGET', '/gate', ('the gate plan for a change that touches every file needs %d s; '
                           + 'the budget is %d s. Move a check to the batch (gate.defer) or lower its seconds')
                           % (seconds, budget)))
    if admission + budget > landing_limit:
        out.append(problem('E-LANDING', '/land/admission', ('admission %d s plus the gate budget %d s is over '
                           + 'the landing budget %d s') % (admission, budget, landing_limit)))
    return out


def unique_keys(pairs: Iterable[tuple[str, object]]) -> dict[str, object]:
    out: dict[str, object] = {}
    for key, value in pairs:
        if key in out:
            raise ValueError('repeated key "%s"' % key)
        out[key] = value
    return out


def validate(tree: Tree, project: str | None = None, path: str = CONFIG_PATH, text: str | bytes | None = None,
             branch: str | None = None) -> tuple[Config | None, list[Problem]]:
    """Validate a project file with defaults from enrollment."""
    if text is None and (text := tree.read(path)) is None:
        return None, [problem('E-MISSING', '/', path + ' is not in ' + tree.label)]
    size = len(text.encode() if isinstance(text, str) else text)
    if size > MAX_BYTES:
        return None, [problem('E-SIZE', '/', '%s is %d bytes; a project file is at most %d bytes' % (path, size, MAX_BYTES))]
    try:
        data = without_retired(cast(object, json.loads(text, object_pairs_hook=unique_keys)))
    except ValueError as error:
        return None, [problem('E-JSON', '/', 'not valid JSON: ' + str(error))]
    if problems := check_schema(data):
        return None, problems
    if 'project' not in (normalized := with_defaults(cast(dict[str, object], data), project, branch)):
        return None, [problem('E-PROJECT', '/project', 'names no project and no enrollment gives one: set project')]
    try:
        cfg = cast(Config, cast(object, normalized))
        problems = semantic(cfg, tree, project) or dry_plan(cfg)
    except TreeError as error:
        return None, [problem('E-TREE', '/', str(error))]
    return (None if problems else cfg), problems
