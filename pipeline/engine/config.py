"""Stage S0: load and validate a project's .ci/factory.json (schema, semantic rules, dry plan).

`validate(tree)` returns (config or None, problems). A problem is a dict {code, at, message}. CODES
names what each code means. The config is valid when problems is empty.
"""
import json
import re
from pathlib import Path

from . import globs, plans
from .rules import get as rule
from .schemacheck import Checker
from .tree import TreeError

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
SCHEMA = json.loads(SCHEMA_FILE.read_text())
VERSION = 2
MAX_BYTES = 256 * 1024
PLACEHOLDER = re.compile(r'(?<!\$)\{([A-Za-z_]+)\}')   # ${x} is a JS template, not a placeholder
CHECK_PLACEHOLDERS = {'base', 'head', 'files', 'out', 'temp'}
ADAPTER_PLACEHOLDERS = CHECK_PLACEHOLDERS | {'n', 'total', 'report', 'workers'}
INTERPRETERS = {'node', 'python3', 'bash', 'sh', 'zsh', 'tsx'}
INLINE = {'-e', '--eval', '-c', '-p', '--print'}      # inline code: no script file to check
# Paths that a checkout gets from the install step, not from Git.
INSTALLED = ('node_modules/',)
NODE_TOOLS = {'node', 'nodejs', 'npm', 'npx', 'pnpm', 'yarn', 'corepack'}
NODE_DEPENDENCY_TOOLS = {'tsx', 'tsc', 'vitest', 'jest', 'eslint', 'oxlint', 'wrangler'}
PACKAGE_RUNNERS = {'npm', 'pnpm', 'yarn'}
PACKAGE_RUN_COMMANDS = {'run', 'run-script', 'exec', 'test', 'start', 'stop', 'restart'}
NO_NODE = ' needs a Node version in .node-version, .nvmrc or package.json engines.node'


def explain(name):
    """The meaning of a problem code or of a config key path such as gate.checks.seconds; None if unknown."""
    if name in CODES:
        return CODES[name]
    node = SCHEMA
    for part in filter(None, re.split(r'[./]', name)):
        node = next((branch['properties'][part] for branch in schema_branches(node)
                     if isinstance((branch.get('properties') or {}).get(part), dict)), None)
        if node is None:
            return None
    return node.get('description')


def schema_branches(node):
    node = schema_ref(node)
    items = schema_ref(node.get('items') or {})
    return [one for part in (node, items) for one in [part, *map(schema_ref, part.get('allOf') or []),
                                                       *map(schema_ref, part.get('oneOf') or [])]]


def schema_ref(node):
    while '$ref' in node:
        node = SCHEMA['$defs'][node['$ref'].rsplit('/', 1)[1]]
    return node


def problem(code, at, message):
    return {'code': code, 'at': at, 'message': message}


def factory_env(name):
    """True for an env name that belongs to placement, trust or secrets (a step's env never reaches them)."""
    return re.fullmatch(r'[A-Z_][A-Z0-9_]*', name) is not None and name.startswith(
        tuple(rule('config.forbiddenEnvPrefixes')))


def loader_env(name):
    """True for an env name that chooses which code an interpreter, loader or shell runs."""
    return name in rule('config.loaderEnvNames') or name.startswith(tuple(rule('config.loaderEnvPrefixes')))


def env_refusal(name):
    """Why a step env cannot set `name`, or None."""
    if factory_env(name):
        return ': placement, trust and secrets belong to the factory and the site'
    if loader_env(name):
        return ': it chooses the code an interpreter or loader runs; set it in run with /usr/bin/env'
    return None


def check_version(data):
    """The one refusal of an old or unknown file: it names the version, before any other check."""
    version = data.get('version') if isinstance(data, dict) else None
    if version == VERSION:
        return []
    if version == 1:
        return [problem('E-VERSION', '/version', 'project config is version 1: rebase on main')]
    return [problem('E-VERSION', '/version', '%s is not a known version; this factory reads version %d only'
                    % (json.dumps(version), VERSION))]


RETIRED = (('batch', 'checks'), ('batch', 'nightly'), ('batch', 'suites', '*', 'shards'),
           ('batch', 'suites', '*', 'select'), ('revert', 'gateProfile'))


def without_retired(data):
    """data without the RETIRED keys. No engine reads them and the schema does not name them; dropping them before
    the check keeps a project file that still names them valid until the project removes them."""
    def drop(node, path):
        if isinstance(node, list) and path[0] == '*':
            return [drop(item, path[1:]) for item in node]
        if not isinstance(node, dict) or path[0] not in node:
            return node
        if len(path) == 1:
            return {key: value for key, value in node.items() if key != path[0]}
        return {**node, path[0]: drop(node[path[0]], path[1:])}
    for path in RETIRED:
        data = drop(data, path)
    return data


def check_schema(data):
    return check_version(data) or [problem('E-SCHEMA', at, message) for at, message in Checker(SCHEMA).errors(data)]


CHECK_DEFAULTS = {'when': 'always', 'seconds': 60}


def with_defaults(data, project=None, branch=None):
    """The config the engine reads: each key a project leaves out gets its code default, and a key it sets keeps
    its value. project and repo.branch come from the enrollment (`project`, `branch`) when the file leaves them out."""
    def checks(items):
        return [{**CHECK_DEFAULTS, **item} for item in items]
    gate = {'budgetSeconds': rule('gate.maxBudgetSeconds'), **data['gate'], 'checks': checks(data['gate']['checks'])}
    if 'smoke' in gate:
        gate['smoke'] = checks([gate['smoke']])[0]
    enrolled = {'project': project} if project else {}
    repo = {**({'branch': branch} if branch else {}), **data.get('repo', {})}
    out = {'toolchain': {}, 'batch': {'suites': []}, 'revert': {'neverAuto': []}, 'release': {'driver': 'none'},
           **enrolled, **data, 'repo': repo, 'gate': gate}
    if 'admission' in data.get('land', {}):
        out['land'] = {**data['land'], 'admission': checks(data['land']['admission'])}
    return out


def checks_of(cfg):
    """Every check object with its JSON pointer: [(pointer, check, namespace)]."""
    out = []
    for i, c in enumerate(cfg.get('land', {}).get('admission', [])):
        out.append(('/land/admission/%d' % i, c, 'gate'))
    for i, c in enumerate(cfg['gate']['checks']):
        out.append(('/gate/checks/%d' % i, c, 'gate'))
    if 'smoke' in cfg['gate']:
        out.append(('/gate/smoke', cfg['gate']['smoke'], 'gate'))
    for i, c in enumerate(cfg['batch']['suites']):
        out.append(('/batch/suites/%d' % i, c, 'batch'))
    return out


def package_scripts(tree):
    text = tree.read('package.json')
    if text is None:
        return None
    try:
        return json.loads(text).get('scripts', {})
    except ValueError:
        return None


def tree_node(tree):
    """The Node version that the tree declares, read in heavy's order: .node-version, .nvmrc, engines.node."""
    for rel in ('.node-version', '.nvmrc'):
        spec = (tree.read(rel) or '').strip()
        if spec:
            return spec
    try:
        engines = json.loads(tree.read('package.json') or '{}').get('engines')
    except (ValueError, AttributeError):
        return None
    node = engines.get('node') if isinstance(engines, dict) else None
    return node.strip() if isinstance(node, str) and node.strip() else None


def check_argv(tree, scripts, argv, at, allowed, out):
    """Placeholders, forbidden placement flags, and the script that the command names."""
    forbidden = set(rule('config.forbiddenArgs'))
    for index, arg in enumerate(argv):
        for name in PLACEHOLDER.findall(arg):
            if name not in allowed:
                out.append(problem('E-PLACEHOLDER', '%s/%d' % (at, index),
                                   '{' + name + '} is not a placeholder here (allowed: '
                                   + ', '.join('{' + n + '}' for n in sorted(allowed)) + ')'))
        if arg.split('=', 1)[0] in forbidden:
            out.append(problem('E-FORBIDDEN', '%s/%d' % (at, index),
                               arg + ': placement belongs to the factory; declare needs instead'))
        elif '=' in arg and factory_env(arg.split('=', 1)[0]):
            out.append(problem('E-FORBIDDEN', '%s/%d' % (at, index), arg.split('=', 1)[0]
                               + ': placement, trust and secrets belong to the factory and the site'))
    if not argv:
        return
    head = argv[0]
    if head in ('heavy', 'ciq') or head.endswith('/heavy'):
        out.append(problem('E-FORBIDDEN', at + '/0', 'a project command never calls ' + head
                           + ' itself; the engine places every step'))
        return
    if head == 'npm' and len(argv) >= 3 and argv[1] == 'run':
        if scripts is None:
            out.append(problem('E-SCRIPT', at, 'npm run needs a package.json with scripts'))
        elif argv[2] not in scripts:
            out.append(problem('E-SCRIPT', at + '/2', 'package.json has no script "' + argv[2] + '"'))
        return
    target = None
    interpreter = head.rsplit('/', 1)[-1]
    is_python = re.fullmatch(r'python(?:3(?:\.[0-9]+)?)?', interpreter)
    if head in INTERPRETERS or is_python:
        inline = INLINE | {'-m'} if is_python else INLINE
        if not inline.intersection(argv[1:]):
            target = next((a for a in argv[1:] if not a.startswith('-')), None)
    elif '/' in head and not head.startswith('/'):
        target = head
    if target and not PLACEHOLDER.search(target) and not target.removeprefix('./').startswith(INSTALLED) \
            and not target.startswith('/') and not tree.exists(target):
        out.append(problem('E-PATH', at, target + ' is not in the tree'))


def check_toolchain(toolchain, at, step, out, *, commands=(), adapter=None):
    required = set()
    if adapter == 'node-files':
        required.add('node')
    if adapter == 'vitest-json':
        required.update(('node', 'install'))
    for argv in commands:
        if not argv:
            continue
        executable = argv[0].rsplit('/', 1)[-1]
        if executable in NODE_TOOLS | NODE_DEPENDENCY_TOOLS:
            required.add('node')
        if any(arg.removeprefix('./').startswith(INSTALLED) for arg in argv):
            required.add('install')
        if executable in NODE_DEPENDENCY_TOOLS or executable == 'npx' or (
                executable in PACKAGE_RUNNERS and len(argv) > 1 and argv[1] in PACKAGE_RUN_COMMANDS):
            required.add('install')
    for key in sorted(required - toolchain.keys()):
        out.append(problem('E-TOOLCHAIN', at, step + (NO_NODE if key == 'node' else ' needs /toolchain/' + key)))


def check_file(tree, rel, at, out, folder=False):
    if rel and not tree.exists(rel.rstrip('/') if folder else rel):
        out.append(problem('E-PATH', at, rel + ' is not in the tree'))


def check_globs(values, at, out):
    for index, glob in enumerate(values or []):
        try:
            globs.compile_glob(globs.split_rule(glob)[0])
        except globs.GlobError as error:
            out.append(problem('E-GLOB', '%s/%d' % (at, index), str(error)))


def check_selector(tree, select, at, out):
    if select['kind'] == 'related-name':
        for i, entry in enumerate(select['map']):
            check_globs([entry['from']], '%s/map/%d/from' % (at, i), out)
        for i, entry in enumerate(select.get('extra', [])):
            check_globs(entry['inputs'], '%s/extra/%d/inputs' % (at, i), out)
            for j, test in enumerate(entry['tests']):
                where = '%s/extra/%d/tests/%d' % (at, i, j)
                if any(c in test for c in '*?{['):
                    check_globs([test], where, out)
                    if not any(o['at'] == where for o in out):
                        match = globs.matcher([test])
                        if not any(match(name) for name in tree.files()):
                            out.append(problem('E-PATH', where, test + ' matches no file in the tree'))
                else:
                    check_file(tree, test, where, out)
    else:
        for i, root in enumerate(select['roots']):
            check_file(tree, root, '%s/roots/%d' % (at, i), out, folder=True)
        if 'reads' in select:
            check_file(tree, select['reads'], at + '/reads', out)


def check_lifecycle_ids(lifecycle, out):
    seen = {}
    for index, suite in enumerate(lifecycle.get('suites', [])):
        name = suite['id']
        at = '/lifecycle/suites/%d' % index
        if name in seen:
            out.append(problem('E-ID', at + '/id', '"' + name + '" is also used at ' + seen[name]))
        seen.setdefault(name, at)


RELEASE_SELECT = {'batch': 'green-batch-head', 'direct': 'merge-head'}


def check_type(cfg, out):
    """The batch and the release select fit the project type. A file without a type is batch when it has batch
    suites and direct when it has none."""
    suites = bool(cfg['batch']['suites'])
    kind = cfg.get('type') or ('batch' if suites else 'direct')
    if 'type' not in cfg and rule('config.typeRequired'):
        out.append(problem('E-TYPE', '/type', 'needs "batch" or "direct"'))
    if kind == 'batch' and not suites:
        out.append(problem('E-TYPE', '/batch', 'a batch project needs batch.suites'))
    if kind == 'direct' and suites:
        out.append(problem('E-TYPE', '/batch', 'a direct project has no merge batch: move the suites to gate.defer '
                           'or make the type "batch"'))
    select = cfg['release'].get('select')
    if select and select != RELEASE_SELECT[kind]:
        out.append(problem('E-TYPE', '/release/select', 'a %s project releases "%s"' % (kind, RELEASE_SELECT[kind])))


def semantic(cfg, tree, project=None):
    out = []
    if project and cfg['project'] != project:
        out.append(problem('E-PROJECT', '/project', 'is "' + cfg['project'] + '", the enrollment is "' + project + '"'))
    g = cfg['gate']
    if g['budgetSeconds'] > rule('gate.maxBudgetSeconds'):
        out.append(problem('E-BUDGET', '/gate/budgetSeconds', 'the gate budget is at most %d s (rule R077)'
                           % rule('gate.maxBudgetSeconds')))
    scripts = package_scripts(tree)
    tests = cfg.get('tests', {})
    toolchain = cfg['toolchain']
    if spec := tree_node(tree):
        toolchain = dict(toolchain, node=spec)
    for name, adapter in tests.items():
        at = '/tests/' + name
        check_argv(tree, scripts, adapter['command'], at + '/command', ADAPTER_PLACEHOLDERS, out)
        if 'listCommand' in adapter:
            check_argv(tree, scripts, adapter['listCommand'], at + '/listCommand', ADAPTER_PLACEHOLDERS, out)
        for key in ('shardFlags', 'reportFlags'):
            for index, arg in enumerate(adapter.get(key, [])):
                for p in PLACEHOLDER.findall(arg):
                    if p not in ADAPTER_PLACEHOLDERS:
                        out.append(problem('E-PLACEHOLDER', '%s/%s/%d' % (at, key, index), '{' + p + '} is unknown'))
    seen = {}
    for at, check, namespace in checks_of(cfg):
        key = (namespace, check['id'])
        if key in seen:
            out.append(problem('E-ID', at + '/id', '"' + check['id'] + '" is also used at ' + seen[key]))
        seen.setdefault(key, at)
        out += [problem('E-FORBIDDEN', '%s/env/%s' % (at, name), name + env_refusal(name))
                for name in check.get('env', {}) if env_refusal(name)]
        adapter = tests.get(check.get('use'))
        commands = [check.get('run', [])]
        if 'use' in check:
            commands = []
            if adapter is None:
                out.append(problem('E-USE', at + '/use', 'no test adapter "' + check['use'] + '" in /tests'))
            else:
                commands = [adapter['command'] + check.get('run', []), adapter.get('listCommand', [])]
            check_argv(tree, scripts, ['__use__'] + check.get('run', []), at + '/run', CHECK_PLACEHOLDERS, out)
        elif not check.get('run'):
            out.append(problem('E-SCHEMA', at, 'needs "run" (an argv array) or "use" (a test adapter)'))
        else:
            check_argv(tree, scripts, check['run'], at + '/run', CHECK_PLACEHOLDERS, out)
        check_toolchain(toolchain, at, check['id'], out, commands=commands, adapter=adapter and adapter['adapter'])
        when = check.get('when')
        if isinstance(when, dict) and 'changed' in when:
            check_globs(when['changed'], at + '/when/changed', out)
        baseline = check.get('baseline')
        if baseline and baseline['kind'] == 'count-file':
            check_file(tree, baseline['file'], at + '/baseline/file', out)
        if baseline and baseline['kind'] == 'rerun-on-base' and check.get('inheritable') is False:
            out.append(problem('E-SCHEMA', at, 'rerun-on-base contradicts "inheritable": false'))
    if 'tests' in g:
        gate_tests = g['tests']
        adapter = tests.get(gate_tests['use'])
        if adapter is None:
            out.append(problem('E-USE', '/gate/tests/use', 'no test adapter "' + gate_tests['use'] + '" in /tests'))
        commands = [adapter['command'], adapter.get('listCommand', [])] if adapter else []
        check_toolchain(toolchain, '/gate/tests', 'gate tests', out, commands=commands,
                        adapter=adapter and adapter['adapter'])
        check_selector(tree, gate_tests['select'], '/gate/tests/select', out)
    gate_ids = {check['id'] for _, check, namespace in checks_of(cfg) if namespace == 'gate'}
    if 'tests' in g:
        gate_ids.add('tests')
    for index, entry in enumerate(g.get('defer', [])):
        if entry['id'] in gate_ids - {'tests'}:
            out.append(problem('E-DEFER', '/gate/defer/%d' % index, '"' + entry['id']
                               + '" is deferred to the batch but still a gate check'))
    for key in ('neverAuto', 'confirmOnly'):
        check_globs([r['glob'] for r in cfg['revert'].get(key, [])], '/revert/' + key, out)
    check_globs(cfg['repo'].get('docsOnly'), '/repo/docsOnly', out)
    for index, rel in enumerate(toolchain.get('installKey', [])):
        check_file(tree, rel, '/toolchain/installKey/%d' % index, out)
    if toolchain.get('installKey') and 'install' not in toolchain:
        out.append(problem('E-TOOLCHAIN', '/toolchain/installKey', 'installKey needs /toolchain/install'))
    if 'install' in toolchain:
        install = toolchain['install']
        check_argv(tree, scripts, install, '/toolchain/install', set(), out)
        check_toolchain(toolchain, '/toolchain/install', 'install step', out, commands=[install])
    check_lifecycle_ids(cfg.get('lifecycle', {}), out)
    # generated files
    owners = {}
    for index, gen in enumerate(cfg.get('generated', [])):
        at = '/generated/%d' % index
        key = ('generated', gen['id'])
        if key in seen:
            out.append(problem('E-ID', at + '/id', '"' + gen['id'] + '" is used twice'))
        seen.setdefault(key, at)
        check_argv(tree, scripts, gen['generator'], at + '/generator', CHECK_PLACEHOLDERS, out)
        check_toolchain(toolchain, at + '/generator', gen['id'] + ' generator', out,
                        commands=[gen['generator']])
        if 'check' in gen:
            check_argv(tree, scripts, gen['check'], at + '/check', CHECK_PLACEHOLDERS, out)
            check_toolchain(toolchain, at + '/check', gen['id'] + ' check', out, commands=[gen['check']])
        check_globs(gen.get('inputs'), at + '/inputs', out)
        for rel in gen['outputs']:
            if not rel.endswith('/') and rel in owners:
                out.append(problem('E-OUTPUTS', at + '/outputs', rel + ' is also an output of ' + owners[rel]
                                   + '; one file has one generator (a shared folder is allowed)'))
            owners.setdefault(rel, gen['id'])
    # release
    check_type(cfg, out)
    r = cfg['release']
    if r['driver'] == 'cloudflare-worker':
        for key in ('select', 'worker', 'assets', 'liveCheck', 'migrations', 'rollback'):
            if key not in r:
                out.append(problem('E-RELEASE', '/release', 'driver cloudflare-worker needs "' + key + '"'))
        if 'worker' in r:
            check_file(tree, r['worker']['config'], '/release/worker/config', out)
        if 'assets' in r:
            check_file(tree, r['assets']['root'], '/release/assets/root', out, folder=True)
            check_globs(r['assets'].get('excludes'), '/release/assets/excludes', out)
        if 'gateOnly' in r:
            out.append(problem('E-RELEASE', '/release/gateOnly', 'gateOnly is for driver external'))
    elif r['driver'] == 'external':
        if 'select' not in r:
            out.append(problem('E-RELEASE', '/release', 'driver external needs "select"'))
        for key in ('worker', 'assets', 'build', 'schedule', 'cron'):
            if key in r:
                out.append(problem('E-RELEASE', '/release/' + key, 'the project kit releases (driver external); '
                                   + key + ' is for driver cloudflare-worker'))
    elif set(r) - {'driver'}:
        out.append(problem('E-RELEASE', '/release', 'driver none takes no other key'))
    if 'migrations' in r:
        check_globs(r['migrations']['paths'], '/release/migrations/paths', out)
    return out


def dry_plan(cfg):
    out = []
    worst = plans.gate(cfg)
    if not worst['steps']:
        out.append(problem('E-PLAN', '/gate', 'the gate plan is empty'))
    if worst['seconds'] > worst['budgetSeconds']:
        out.append(problem('E-BUDGET', '/gate', 'the gate plan for a change that touches every file needs %d s; '
                           'the budget is %d s. Move a check to the batch (gate.defer) or lower its seconds'
                           % (worst['seconds'], worst['budgetSeconds'])))
    if worst['admissionSeconds'] + worst['budgetSeconds'] > rule('gate.maxLandingSeconds'):
        out.append(problem('E-LANDING', '/land/admission', 'admission %d s plus the gate budget %d s is over '
                           'the landing budget %d s' % (worst['admissionSeconds'], worst['budgetSeconds'],
                                                        rule('gate.maxLandingSeconds'))))
    return out


def unique_keys(pairs):
    """A JSON object whose keys are all different: json.loads would keep the last of a repeated key."""
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError('repeated key "%s"' % key)
        out[key] = value
    return out


def parse(text):
    try:
        return json.loads(text, object_pairs_hook=unique_keys), []
    except ValueError as error:
        return None, [problem('E-JSON', '/', 'not valid JSON: ' + str(error))]


def validate(tree, project=None, path=CONFIG_PATH, text=None, branch=None):
    """(config, problems). Pass text to check a file that is not (yet) at `path` in the tree. project and branch
    are the enrollment; a file that leaves out project or repo.branch takes them."""
    if text is None:
        text = tree.read(path)
    if text is None:
        return None, [problem('E-MISSING', '/', path + ' is not in ' + tree.label)]
    size = len(text.encode() if isinstance(text, str) else text)
    if size > MAX_BYTES:
        return None, [problem('E-SIZE', '/', '%s is %d bytes; a project file is at most %d bytes'
                              % (path, size, MAX_BYTES))]
    data, problems = parse(text)
    if problems:
        return None, problems
    data = without_retired(data)
    problems = check_schema(data)
    if problems:
        return None, problems
    data = with_defaults(data, project, branch)
    if 'project' not in data:
        return None, [problem('E-PROJECT', '/project', 'names no project and no enrollment gives one: set project')]
    try:
        problems = semantic(data, tree, project)
        if not problems:
            problems = dry_plan(data)
    except TreeError as error:
        problems = [problem('E-TREE', '/', str(error))]
    return (data if not problems else None), problems
