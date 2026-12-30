"""agent_inplace: work on the agents' home host runs in place at heavy's entry.

A check that an agent starts while it works runs where the agent is, in its own tree, as typed, with no queue, no
copy and no limit. An optional monitor can record it. Gates, batches, bisect, revert, release, hotfix and
probes stay on heavy and the queue.

heavy._main calls enter() once, after its own lane rules and before the queue. facts() builds the Call and
agent_placement.decide() places it. heavy prints one reason for each routed call on the home host, stops on a
refused one, and starts local jobs with the external runner and never returns.

Switch: on for every project. OFF_FILE (`agent-in-place-off` beside the projects file) holds one name per line:
`all` turns the whole path off at the next call; a project name keeps only that project routed. `#` starts a
comment. A file that exists but cannot be read counts as `all`.
"""
import contextlib
import fcntl
import fnmatch
import json
import math
import os
import shlex
import shutil
import socket
import subprocess
import sys
import time
import fleet
import retry
from functools import lru_cache

import fleet_config
import node_need
import agent_placement
import agent_suite
import slice_pause
import slice_room
from agent_placement import (ALL, OFF_NAME, CapabilityCheck, Call, Pressure, Room, Usual, asked_workers, decide,
                             heavy_marker, landing, need_cores, option_values, routed_reason)

NODE_ROOT = "/opt/node"                         # the Node releases of the agents' home host that its agents can run
CHECKS = 8                  # agent checks that usually run at once on the agents' home host (first hour: peak 20)
VITEST_WORKERS = 3          # in-place vitest default on the agents' home host
INPLACE_MEMORY_GIB = 22     # Node heap of an in-place run: this x 768 MiB, unless the agent set its own
PORTS = (30000, 32760, 20)  # in-place port ranges: below Linux's ephemeral ports, apart from the runners' 21000-29999
DEPENDENCY_KEYS = ("dependencies", "devDependencies", "optionalDependencies")
LOCK_FILES = ("package-lock.json", "npm-shrinkwrap.json", "pnpm-lock.yaml", "yarn.lock", "bun.lock", "bun.lockb")
FOLDER_FLAGS = frozenset(("-C", "--prefix", "--dir", "--cwd", "--directory", "cd"))   # flags that name a run folder
NPM_RETRY = (("npm_config_fetch_retries", "5"), ("npm_config_fetch_retry_mintimeout", "20000"),
             ("npm_config_fetch_retry_maxtimeout", "120000"), ("npm_config_maxsockets", "8"))
BATCH_TIP = "-batch-tip-"                       # a land tool's batch-tip task (<project>-batch-tip-<n>): the merge path
CAPABILITY_CHECK_TIMEOUT = 0.25
HISTORY_BYTES, HISTORY_N, HISTORY_MIN = 8 << 20, 20, 2
CPU_STAT = "/sys/fs/cgroup/user.slice/user-%d.slice/user@%d.service/agent.slice/agent-run.slice/cpu.stat" % (
    (os.getuid(),) * 2)
THROTTLE_WINDOW_S = 0.2
SLICE_WAIT_POLL_S = 2.0
SLICE_WAIT_NOTE_S = 60.0
THREAD_ENV = ("PYTHON_CPU_COUNT", "GOMAXPROCS", "UV_THREADPOOL_SIZE")


def slice_paused_reason(slice_name=None):
    """Human-readable pause reason when slice_name's cgroup.events reports `frozen 1`, else None."""
    if not sys.platform.startswith("linux"):
        return None
    import agent_run
    unit = slice_name or agent_run.SLICE
    state = slice_pause.pause_state(slice_pause.slice_cgroup(slice_name=unit),
                                    note=slice_pause.note_path(agent_run.DATA))
    return slice_pause.format_pause(state, unit) if state is not None else None


def _worker_slice_name():
    from site_names import T
    with contextlib.suppress(OSError, ValueError):
        return T("{agent}-workers.slice")
    return None


def _is_agent_caller(env, h, shims, cgroup=None):
    """True when the caller is an agent worker (worker/task env, shim scope_env, worker scope, or agent.slice)."""
    import agent_run
    import caller_scope
    keys = {key for key in (shims.get("scope_env") or {}) if not str(key).startswith("_")}
    agent_env = getattr(h, "AGENT_ENV", None) or {}
    for field in ("worker_id", "task_id"):
        if name := agent_env.get(field):
            keys.add(name)
    if any(str(env.get(key) or "").strip() for key in keys):
        return True
    cg = caller_scope.own_cgroup() if cgroup is None else cgroup
    if not cg:
        return False
    parts = [part for part in cg.split("/") if part]
    worker_slice = _worker_slice_name()
    agent_slices = {"agent.slice", agent_run.SLICE} | ({worker_slice} if worker_slice else set())
    return any(part in agent_slices for part in parts) or bool(caller_scope._worker_identity(parts))


def target_slice(env, h, shims, cgroup=None):
    """The systemd user slice an in-place run enters: agent-run.slice for agent workers, else outside it."""
    import agent_run
    import caller_scope
    if _is_agent_caller(env, h, shims, cgroup):
        return agent_run.SLICE
    cg = caller_scope.own_cgroup() if cgroup is None else cgroup
    if cg and "/ci-control.slice/" in (cg + "/"):
        return "ci-control.slice"
    return "app.slice"


def scope_limits(cfg, slice_name):
    """Per-scope limits for every in-place run; runs outside agent-run.slice also take agent_work.slice's CPUWeight."""
    import agent_run
    limits = list(fleet_config.agent_scope(cfg)[0])
    if slice_name != agent_run.SLICE:
        weight = fleet_config.section(cfg, "agent_work", "slice").get("cpu_weight")
        if isinstance(weight, int) and not isinstance(weight, bool) and 1 <= weight <= 10000:
            limits.append(("CPUWeight", weight))
    return tuple(limits)


# ---------------------------------------------------------------- what heavy knows
def off_path():
    import agent_run
    return os.path.join(os.path.dirname(agent_run.projects_path()), OFF_NAME)


def read_off(path=None):
    try:
        with open(path or off_path()) as stream:
            lines = stream.read().splitlines()
    except FileNotFoundError:
        return frozenset()
    except (OSError, UnicodeDecodeError):
        return frozenset((ALL,))
    return frozenset(name for name in (line.split("#", 1)[0].strip() for line in lines) if name)


@lru_cache(maxsize=None)
def local_capability_check(command):
    try:
        status = subprocess.run(["/bin/sh", "-c", command], timeout=CAPABILITY_CHECK_TIMEOUT,
                                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode
    except (OSError, ValueError, subprocess.SubprocessError):
        return CapabilityCheck.FAILED
    return {0: CapabilityCheck.PRESENT, 1: CapabilityCheck.ABSENT}.get(status, CapabilityCheck.FAILED)


def local_capability_checks(probes, needs):
    """Check host-wide requirements. Repo gates, probes gated by a host role and the node need (tree_node_check)
    belong elsewhere."""
    return {need: local_capability_check(spec["cmd"]) for name, spec in probes.items()
            if not name.startswith("gate_") and "node_pin" not in spec
            and not any(spec.get(key) for key in ("repos", "classes", "match_repos", "match_any", "host_role"))
            for need in needs.intersection(spec.get("requires_any") or ())}


def facts(h, cfg, options, job, shims, project=None):
    """The Call of this heavy process. h: the heavy module; job: the values heavy has when its lane is final;
    shims contains the external launcher settings. A call that is not nested in an in-place run gets a Room
    whose need is its usual cores, at most its scope's CPU quota; a nested call is bounded by its parent's scope."""
    import agent_run
    env = os.environ
    gate_env = job.get("gate_env", env)
    marks = set(shims.get("native_env") or ()) | set(h.PRIORITY_MARKERS)
    placement_env = {k: str(v) for k, v in env.items() if k.startswith("COMPUTE_")}
    home = h.AGENT_HOME_HOST
    caller, machine = fleet.caller(cfg, home), fleet.machine(cfg, home)
    task = str(job.get("task") or "")
    cmd, tree, args = job.get("cmd") or "", job.get("tree") or os.getcwd(), list(job.get("args") or ())
    policy = fleet_config.agent_work(cfg)
    call = Call(
        lane=job["lane"],
        home=sys.platform.startswith("linux") and h.caller_name(cfg) == home,
        marker=heavy_marker(gate_env, sorted(marks)) or ("HEAVY_GATE_REPO" if h.gate_repo(gate_env) else None),
        priority=str(gate_env.get("COMPUTE_PRIORITY") or "").strip().lower(), kind=job.get("kind"), task=task,
        landing_task=(task.startswith("cr-pr-gate-") or BATCH_TIP in task
                      or agent_placement.dry_kind(task, cfg) != "plain"),
        land_tool=bool(job.get("land")), kit=bool(job.get("kit")), probe=bool(job.get("probe")), options=tuple(options),
        ignored_placement=frozenset(job.get("ignored", ())) & {"--host", "--strict-host", "COMPUTE_STRICT_HOST", "--avoid-host", "COMPUTE_AVOID_HOSTS"},
        env=placement_env,
        os=job.get("os"), os_asked="--os" in options or bool(env.get("COMPUTE_OS")),
        host_os="linux" if sys.platform.startswith("linux") else sys.platform,
        needs=frozenset(h.infer_capability_requirements(cmd, None, False, job.get("needs") or ())),
        missing_tools=tuple(t for t in h.required_tools(cmd, cfg) if not shutil.which(t)),
        host_roles=frozenset(caller.get("roles", machine.get("roles")) or ()),
        home_name=home, off=read_off(), project=(project or {}).get("name"),
        private_path=h.caller_paths.first_local_path(args, job.get("shell"), os.getcwd(), tree,
                                                     private_roots=(h.REAL_HOME, h.DATA)),
        ci_lanes=policy["ci_lanes"], remote_for=policy["remote_for"], git=bool(job.get("root")),
        offload=fleet_config.agent_offload(cfg))
    if call.needs and not call.private_path and not landing(call):
        checks = local_capability_checks(h.capability_probes(cfg), call.needs)
        if node := tree_node_check(h, cfg, job, call.needs):
            call, checks["node"] = call._replace(needs=call.needs | {"node"}), node
        call = call._replace(capability_checks=checks)
    if landing(call):
        return call
    run_slice = target_slice(env, h, shims)
    in_agent_slice = run_slice == agent_run.SLICE
    call = call._replace(slice_name=run_slice)
    if call.home and not agent_run.in_run():
        paused = slice_paused_reason() if in_agent_slice else slice_paused_reason(run_slice)
    else:
        paused = None
    if paused:
        call = call._replace(slice_paused=paused)
    if not call.offload:
        if paused and call.git and not call.private_path:
            texts = [*args, *(value or "" for value in option_values(options).get("-e", ()))]
            call = call._replace(host_bound=h.caller_paths.host_bound(texts, job.get("shell"), os.getcwd(), tree, env))
        return call
    call = call._replace(workers=asked_workers(cmd.split()), usual=usual_cost(cmd, (project or {}).get("github")))
    if in_agent_slice and not agent_run.in_run():
        scope = fleet_config.section(cfg, "agent_work", "scope")
        cap = min(call.offload.slice_cores, scope.get("cpu_quota_percent", float("inf")) / 100)
        call = call._replace(room=Room(0.0, need_cores(call.usual, call.workers, cap)))
    if call.git and not call.private_path:
        load = os.getloadavg()[0]
        texts = [*args, *(value or "" for value in option_values(options).get("-e", ()))]
        call = call._replace(cpu_busy=load / os.sysconf("SC_NPROCESSORS_ONLN"),
                             host_bound=h.caller_paths.host_bound(texts, job.get("shell"), os.getcwd(), tree, env))
        worker = {name.partition("_")[0] for name in shims.get("scope_env") or ()}      # the marks of the agent's own worker
        stray = tuple(h.copy_hygiene_policy(cfg, fresh=False)["runtime_stray_dirs"])
        suite, why = agent_suite.plan(cmd, tree, {k: v for k, v in env.items() if k.partition("_")[0] not in worker}, stray)
        call = call._replace(suite=suite, host_bound=call.host_bound or why, stays=why or call.stays)
        if suite and call.room:                      # its claim covers its memory too, so suites cannot overfill the slice
            share = call.offload.slice_cores * call.offload.suite_memory_gib / slice_memory(cfg)
            call = call._replace(room=call.room._replace(need=max(call.room.need, share)))
        if call.usual is None and call.offload.pressure:
            call = call._replace(pressure=live_pressure(call.offload.pressure, load))
    return call


def slice_memory(cfg):
    return fleet_config.section(cfg, "agent_work", "slice").get("memory_high_gib", math.inf)


def claim_home(cfg, call, folder, stat=os.path.join(os.path.dirname(CPU_STAT), "memory.stat")):
    """Claim a waiting suite's share of agent-run.slice; what the slice lacks for it, or None once claimed."""
    if call.room is None:                            # nested: the parent's scope bounds it
        return None
    if paused := slice_paused_reason():
        return paused
    used = sum(stat_value(stat, key) or 0 for key in ("anon", "kernel")) / (1 << 30)
    if used + call.offload.suite_memory_gib > slice_memory(cfg):
        return "agent-run.slice uses %.1f of %g GiB" % (used, slice_memory(cfg))
    with contextlib.suppress(OSError), slice_room.claims(folder) as ledger:
        claimed = ledger.claimed()
        if claimed + call.room.need <= call.offload.slice_cores:
            return ledger.claim(call.room.need)
        return "agent-run.slice has %.1f of %g cores claimed" % (claimed, call.offload.slice_cores)
    return "the claims of agent-run.slice cannot be read"


def stat_value(path, key):
    """The integer after key on its line of a /proc or cgroup stat file; None when the file or the line is unusable."""
    try:
        with open(path) as stream:
            return int(next(words for words in map(str.split, stream) if words[:1] == [key])[1])
    except (OSError, ValueError, IndexError, StopIteration):
        return None


def live_pressure(limit, load, meminfo="/proc/meminfo", cpu_stat=CPU_STAT, wait=time.sleep):
    """The home host's Pressure now; a reading that cannot be taken is calm. throttled: agent-run.slice's cpu.stat
    nr_throttled over nr_periods during THROTTLE_WINDOW_S, read only when load and memory are within the limit."""
    kib = stat_value(meminfo, "MemAvailable:")
    mem = kib / (1 << 20) if kib is not None else float("inf")
    if load > limit.load1 or mem < limit.mem_available_gib:
        return Pressure(load, mem, 0.0)
    before = [stat_value(cpu_stat, key) for key in ("nr_periods", "nr_throttled")]
    wait(THROTTLE_WINDOW_S)
    after = [stat_value(cpu_stat, key) for key in ("nr_periods", "nr_throttled")]
    if None in before + after or after[0] <= before[0]:
        return Pressure(load, mem, 0.0)
    return Pressure(load, mem, min(1.0, max(0.0, (after[1] - before[1]) / (after[0] - before[0]))))


def usual_cost(cmd, github, path=None):
    """The p75 wall seconds and cores of the newest HISTORY_N ended in-place runs of exactly cmd in the repo github,
    from the newest HISTORY_BYTES of the run record; None under HISTORY_MIN runs. Only the start lines that name cmd
    and the end lines of their runs are parsed."""
    import agent_run
    import log_rotation
    from placement import percentile
    if not github:
        return None
    needle = ('"cmd": ' + json.dumps(cmd[:agent_run.CMD_MAX])).encode()
    runs, samples = set(), []
    history = b""
    with contextlib.suppress(OSError):
        history = log_rotation.newest(path or os.path.join(agent_run.DATA, agent_run.RECORD), HISTORY_BYTES)
    for line in history.splitlines():
        run = line.partition(b'"run": "')[2].partition(b'"')[0]
        with contextlib.suppress(ValueError, TypeError, AttributeError):       # a damaged row counts for nothing
            if needle in line and json.loads(line).get("github") == github:
                runs.add(run)
            elif run in runs and b'"event": "end"' in line:
                row = json.loads(line)
                if row.get("wall_s") and not row.get("stopped"):
                    samples.append((row["wall_s"], (row.get("cpu_s") or 0) / row["wall_s"]))
    samples = samples[-HISTORY_N:]
    if len(samples) < HISTORY_MIN:
        return None
    return Usual(percentile([wall for wall, _ in samples], 0.75), percentile([cores for _, cores in samples], 0.75))


def tree_node_check(h, cfg, job, needs):
    """The in-place check of the node need, or None when the job has none. PRESENT when NODE_ROOT has node and npm
    of the tree's exact release (node_bin, the release the run gets); starting them would not fit
    CAPABILITY_CHECK_TIMEOUT, and routed jobs run the full node@<pin> probe. A refused tree is ABSENT: heavy then
    routes the call and names the refusal."""
    try:
        tree = job.get("tree") or os.getcwd()
        pin = node_need.need(needs, node_need.declared(tree, os.getcwd(), None, strict=True))
    except node_need.NodePinError:
        return CapabilityCheck.ABSENT
    return pin and (CapabilityCheck.PRESENT if node_bin(pin) else CapabilityCheck.ABSENT)


def run_folders(cwd, args, shell):
    """cwd and each folder the command names with -C, --prefix, --dir, --cwd, --directory or cd (npm, pnpm, yarn,
    make, a shell's cd): the folders whose packages the command can use."""
    try:
        words = list(shlex.shlex(args[0], posix=True, punctuation_chars=True)) if shell and args else list(args)
    except ValueError:
        words = []
    folders = [cwd]
    for word, value in zip(words, words[1:] + [None]):
        flag, _, inline = word.partition("=")
        if flag in FOLDER_FLAGS and (inline or value):
            folders.append(os.path.normpath(os.path.join(cwd, inline or value)))
    return [folder for folder in dict.fromkeys(folders) if os.path.isdir(folder)]


def read_package(folder):
    """package.json of folder as a dict; None without one (a broken one reads as {})."""
    try:
        with open(os.path.join(folder, "package.json")) as stream:
            package = json.load(stream)
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        return {}
    return package if isinstance(package, dict) else {}


def workspace_patterns(folder, package):
    """The workspace globs of folder: package.json workspaces (a list or {packages}) and pnpm-workspace.yaml."""
    found = package.get("workspaces") or []
    found = list(found.get("packages") or []) if isinstance(found, dict) else list(found)
    try:
        with open(os.path.join(folder, "pnpm-workspace.yaml")) as stream:
            lines = stream.read().splitlines()
    except OSError:
        lines = []
    inside = False
    for line in lines:
        if line and not line[0].isspace():
            inside = line.split("#", 1)[0].strip() == "packages:"
        elif inside and line.strip().startswith("- "):
            found.append(line.strip()[2:].strip().strip("'\""))
    return [pattern for pattern in found if isinstance(pattern, str) and not pattern.startswith("!")]


def covers(root, package, folder):
    """root's workspaces name folder."""
    parts = os.path.relpath(folder, root).split(os.sep)
    for pattern in workspace_patterns(root, package):
        globs = [g for g in pattern.strip().removeprefix("./").strip("/").split("/") if g]
        if "**" in globs:
            if fnmatch.fnmatch("/".join(parts), "/".join(globs).replace("**/", "*").replace("**", "*")):
                return True
        elif len(globs) == len(parts) and all(fnmatch.fnmatch(p, g) for p, g in zip(parts, globs)):
            return True
    return False


def installs(folder, package):
    """An install in folder writes a node_modules there: it declares dependencies or workspaces."""
    return any(package.get(key) for key in DEPENDENCY_KEYS + ("workspaces",)) or os.path.isfile(
        os.path.join(folder, "pnpm-workspace.yaml"))


def has_lock(folder):
    return any(os.path.isfile(os.path.join(folder, name)) for name in LOCK_FILES)


def owner_missing(folder, tree):
    """The node_modules that the package folder belongs to needs and lacks. The nearest package.json that declares
    dependencies is the package. With a lock file of its own, only its own node_modules serves it. Without one, an
    ancestor's node_modules serves it only when that ancestor's workspaces cover it; with none, it is unsure: its
    own node_modules is the one named."""
    member = None
    while True:
        package = read_package(folder)
        if package is not None:
            if member is None and installs(folder, package):
                if os.path.isdir(os.path.join(folder, "node_modules")):
                    return None
                if has_lock(folder):
                    return os.path.join(folder, "node_modules")
                member = folder
            elif member is not None and covers(folder, package, member):
                return None if os.path.isdir(os.path.join(folder, "node_modules")) else os.path.join(folder, "node_modules")
        if folder == tree or os.path.dirname(folder) == folder or not folder.startswith(tree + os.sep):
            return member and os.path.join(member, "node_modules")
        folder = os.path.dirname(folder)


def units_missing(folder):
    """The node_modules of the first install unit at or below folder that lacks it. An install unit is a folder with
    a tracked lock file, as cheap-worktree installs it; a command can reach it (make -C, npm run, cd in a script)."""
    try:
        listed = subprocess.run(["git", "-C", folder, "ls-files", "-z", "--"] + [":(glob)**/" + name for name in LOCK_FILES],
                                capture_output=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return None
    if listed.returncode:
        return None
    for unit in sorted({os.path.dirname(os.path.join(folder, path.decode()))
                        for path in listed.stdout.split(b"\0") if path}):
        package = read_package(unit)
        if package is not None and installs(unit, package) and not os.path.isdir(os.path.join(unit, "node_modules")):
            return os.path.join(unit, "node_modules")
    return None


def missing_node_modules(folders, tree):
    """The first needed node_modules that is missing, relative to the tree. Use just its name outside the tree."""
    tree = os.path.realpath(tree)
    for folder in folders:
        folder = os.path.realpath(folder)
        missing = owner_missing(folder, tree) or units_missing(folder)
        if missing:
            return os.path.relpath(missing, tree) if os.path.commonpath((missing, tree)) == tree else "node_modules"
    return None


_ports = []


def port_range(data, band=PORTS):
    """-> (base, count) of a port range no other in-place run holds, as a routed job gets one from its runner. A lock
    file per range under data/ports; this process (the watcher) holds it until the run ends. None: none free."""
    first, last, count = band
    folder = os.path.join(data, "ports")
    os.makedirs(folder, exist_ok=True)
    for base in range(first, last, count):
        handle = open(os.path.join(folder, "%d.lock" % base), "a")
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            handle.close()
            continue
        try:
            for port in (base, base + count - 1):
                with socket.socket() as probe:
                    probe.bind(("127.0.0.1", port))
        except OSError:
            handle.close()
            continue
        _ports.append(handle)
        return base, count
    return None


def node_bin(spec):
    """The bin folder of the newest NODE_ROOT release that fits spec, or None. An LTS label needs the release index
    from the network; it gets None and the agent's own Node."""
    if not spec or spec.startswith("lts"):
        return None
    from remote.cr_remote import installed_node_versions, matching_node_version
    version = matching_node_version(spec, installed_node_versions(NODE_ROOT, ("node", "npm")))
    return os.path.join(NODE_ROOT, "v" + version, "bin") if version else None


def contract(h, cfg, job, argv, node_bin):
    """-> (environment, argv) that a routed command gets from its runner and an in-place run gets too, as defaults
    the agent's own environment overrides (cr_remote: HEAVY_JOB, HEAVY_HOST, HUSKY, the npm settings, HEAVY_CPUS,
    HEAVY_NODE_BIN; heavy: the runner caps such as VITEST_MAX_THREADS; the runner: vitest --maxWorkers). Not
    copied: the job-private TMPDIR, GH_CONFIG_DIR, npm cache and browser cache of a job copy. HEAVY_CPUS is the
    host's cores over CHECKS and VITEST_MAX_WORKERS is VITEST_WORKERS: hints for the runners' parallelism, no limit.
    HEAVY_PORT_BASE/COUNT: a range of its own (port_range). NODE_OPTIONS: INPLACE_MEMORY_GIB x 768 MiB. The project's
    Node goes first on PATH even when the agent set its own PATH (enter)."""
    from remote.cr_remote import inject_workers
    from remote.node_heap import default_node_heap
    import agent_run
    cores = os.sysconf("SC_NPROCESSORS_ONLN") or CHECKS
    cpus = max(1, cores // CHECKS)
    env = dict(NPM_RETRY, HEAVY_JOB=job.get("job") or "in-place", HEAVY_HOST=h.AGENT_HOME_HOST, HUSKY="0",
               npm_config_update_notifier="false", PLAYWRIGHT_SKIP_BROWSER_GC="1", GIT_TERMINAL_PROMPT="0",
               HEAVY_CPUS=str(cpus))
    env["HEAVY_INPLACE"] = env["HEAVY_JOB"]
    if node_bin:
        env["HEAVY_NODE_BIN"], env["HEAVY_NODE"] = node_bin, os.path.basename(os.path.dirname(node_bin))[1:]
    env = {k: v for k, v in env.items() if k not in os.environ}
    tree = job.get("tree") or os.getcwd()
    argv, capped, _ = h.peak_admission.apply_runner_caps(
        argv, job.get("shell"), job.get("cmd"), dict(os.environ, **env), cpus, cores,
        repo=h.job_repo_key(tree), host=h.AGENT_HOME_HOST)
    heap = dict(os.environ)
    default_node_heap(heap, INPLACE_MEMORY_GIB)   # only when the agent set none
    ports = port_range(agent_run.DATA)
    threads = fleet_config.agent_scope(cfg)[1]
    more = dict(capped, VITEST_MAX_WORKERS=str(VITEST_WORKERS), NODE_OPTIONS=heap.get("NODE_OPTIONS"),
                HEAVY_PORT_BASE=ports and str(ports[0]), HEAVY_PORT_COUNT=ports and str(ports[1]),
                **dict.fromkeys(THREAD_ENV, threads and str(int(threads))))
    env.update({k: v for k, v in more.items() if v and k not in os.environ})
    return env, inject_workers(argv, os.getcwd(), cpus, job.get("shell"))


def managed_worktree(tree):
    from agent_run import git_dirs

    try:
        own, common = git_dirs(tree)
    except (OSError, IndexError, UnicodeError):
        return False
    return own != common and os.path.isfile(os.path.join(own, "cheap-worktree"))


def prepare_node_modules(h, node_path, tree, folders):
    """Fill the tree's node_modules from the shared install that routed copies use (cheap-worktree --deps-into,
    the same lock-file key), with the project's Node first. -> True when the run folders have what they need now."""
    path = (node_path + os.pathsep if node_path else "") + os.environ.get("PATH", "")
    try:
        done = subprocess.run([h.CHEAP_WORKTREE, "--deps-into", tree], stdin=subprocess.DEVNULL,
                              stdout=subprocess.DEVNULL, env=dict(os.environ, PATH=path), timeout=1500)
    except (OSError, subprocess.SubprocessError) as error:
        sys.stderr.write("[heavy] node_modules not prepared here: %r\n" % (error,))
        return False
    return done.returncode == 0 and not missing_node_modules(folders, tree)


def routed_fields(attempt):
    return {"routed_reason": attempt.routed_reason} if attempt.routed_reason else {}


def finish_ref(h):
    try:
        h.ref_job_copy_pulls()
    finally:
        h.ref_release_checkout()


def judge(h, cfg, args, options, job, shims, claim=False):
    """-> (Call, project, Placement) of this heavy call. shims contains the external launcher settings. A call
    with a Room is placed under the lock of agent-run.slice's claims, with the cores that live runs claim now; with
    claim, an in-place one claims its need before the lock ends."""
    import agent_run
    project = agent_run.project_of(job["root"]) if job.get("root") else None
    call = facts(h, cfg, options, dict(job, args=args), shims, project)
    if call.room is None:
        return call, project, decide(call)
    with slice_room.claims(os.path.join(agent_run.DATA, "agent-slice-claims")) as ledger:
        call = call._replace(room=call.room._replace(claimed=ledger.claimed()))
        placed = decide(call)
        if claim and placed.kind == "in-place" and not call.slice_paused:
            ledger.claim(call.room.need)
    return call, project, placed


def stay_reason(call, placed):
    """Why a local-only call could not route to a Mac while agent-run.slice is paused."""
    if call.private_path:
        return placed.reason
    if call.host_bound:
        return call.host_bound
    if "--local" in option_values(call.options):
        return "--local"
    if call.os and call.os == call.host_os:
        return "--os %s" % call.os
    return "outside a Git tree" if not call.git else placed.reason


def wait_for_slice_resume(initial_reason, why_local, poll_s=None, wait=None, clock=None, slice_name=None):
    """Wait while slice_name's cgroup.events reports `frozen 1`, printing why once and on change or every minute."""
    import agent_run
    unit = slice_name or agent_run.SLICE
    poll_s = SLICE_WAIT_POLL_S if poll_s is None else poll_s
    wait = time.sleep if wait is None else wait
    clock = time.monotonic if clock is None else clock
    last_reason, last_at = None, -SLICE_WAIT_NOTE_S
    reason = initial_reason
    while reason:
        now = clock()
        if reason != last_reason or now - last_at >= SLICE_WAIT_NOTE_S:
            sys.stderr.write("[heavy] waiting: %s; cannot route to a Mac (%s)\n" % (reason, why_local))
            sys.stderr.flush()
            last_reason, last_at = reason, now
        wait(poll_s)
        reason = slice_paused_reason() if unit == agent_run.SLICE else slice_paused_reason(unit)
    sys.stderr.write("[heavy] %s resumed; continuing\n" % unit)
    sys.stderr.flush()


def preview(h, cfg, args, options, job):
    """`heavy where`: the reason when the real call would run in place, else None."""
    try:
        import agent_shim
        call, _, placed = judge(h, cfg, args, options, job, agent_shim.load_config())
    except Exception:                                # the real call routes on a fault too
        return None
    if placed.kind != "in-place":
        return None
    if call.slice_paused:
        return "waits: %s; cannot route to a Mac (%s)" % (call.slice_paused, stay_reason(call, placed))
    return placed.reason


def enter(h, cfg, args, options, job):
    """Run an agent's call here and never return, or return so that heavy routes it as before. A retry of a routed
    job (another attempt or an SSH replay) stays routed: the first decision holds."""
    attempt = getattr(h, "_INFRA_ATTEMPT", None) or retry.Attempts()
    if attempt.index or attempt.ssh_retry:
        return
    attempt.routed_reason = attempt.suite = None
    try:
        import agent_run
        import agent_shim
    except ImportError:
        if sys.platform.startswith("linux") and h.caller_name(cfg) == h.AGENT_HOME_HOST:
            reason = "the in-place runner is unavailable"
            attempt.routed_reason = reason
            sys.stderr.write("[heavy] routed, not in place: %s\n" % reason)
        return
    while True:
        try:
            call, project, placed = judge(h, cfg, args, options, job, agent_shim.load_config(), claim=True)
        except Exception as error:                   # a fault here must never stop a job: route it as before
            reason = "in-place check skipped: %s" % type(error).__name__
            attempt.routed_reason = reason
            sys.stderr.write("[heavy] %s\n" % reason)
            return
        attempt.routed_reason = routed_reason(placed)
        if attempt.routed_reason is not None:
            if call.home:
                sys.stderr.write("[heavy] routed, not in place: %s\n" % attempt.routed_reason)
                if placed.kind == "routed":
                    h._GATE_JOB["overflow_home_refusal"] = (call.home_name, placed.full, placed.reason)
                    attempt.suite = call.suite
                    if placed.returns:
                        by = float(os.environ.get("HEAVY_REEXEC_QUEUED_AT") or time.time()) + call.offload.mac_wait_s
                        folder = os.path.join(agent_run.DATA, "agent-slice-claims")
                        h._GATE_JOB["way_home"] = agent_suite.WayHome(by, lambda: claim_home(cfg, call, folder), {})
            return
        if not call.slice_paused or agent_run.in_run():
            break
        wait_for_slice_resume(call.slice_paused, stay_reason(call, placed), slice_name=call.slice_name)
    reason = placed.reason
    flags = option_values(options)
    held = h._REF_JOB.get("checkout")
    node_path = None
    try:
        tree = job.get("tree")
        node = node_need.declared(tree, os.getcwd(), None) if tree else None
        node_path = node_bin(node)
        can_prepare = not node or node_path or node.startswith("lts")
        if tree and can_prepare and not call.private_path and "--no-install" not in flags:
            folders = run_folders(os.getcwd(), list(args), job.get("shell"))
            missing = missing_node_modules(folders, tree)
            if missing:
                managed = (held is not None and held["path"] == tree) or managed_worktree(tree)
                prepared = managed and prepare_node_modules(h, node_path, tree, folders)
                setup = "node_modules prepared from the shared install" if prepared else "%s missing here" % missing
                reason = "%s; %s" % (setup, reason)
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        sys.stderr.write("[heavy] in-place dependency setup skipped: %r\n" % (error,))
    if held:
        facts_ = h._REF_JOB.get("facts") or {}
        os.environ.update(HEAVY_COMMIT=facts_.get("commit") or "", HEAVY_TREE=facts_.get("tree") or "")
        reason = "a local copy of %s" % (facts_.get("commit") or "")[:12]
    os.environ.update(value.split("=", 1) for value in flags.get("-e", ()) if value and "=" in value)
    os.environ["HEAVY_SHIM"] = "off"                 # the shims inside the run start the real tools
    if node_path:                                   # the project's Node first, as a routed job gets it
        os.environ["PATH"] = node_path + os.pathsep + os.environ.get("PATH", "")
    try:
        env, args = contract(h, cfg, job, list(args), node_path)
        os.environ.update(env)
    except Exception as error:                       # the defaults are hints; the run starts without them
        sys.stderr.write("[heavy] in-place defaults skipped: %r\n" % (error,))
    argv = ["/bin/bash", "-c", args[0]] if job.get("shell") else list(args)     # as the runners run it
    nested = agent_run.in_run()                      # inside another in-place run: already counted there
    if not nested:
        sys.stderr.write("[heavy] in place: %s; runs here in %s (off switch: %s)\n" % (reason, os.getcwd(), off_path()))
    sys.stdout.flush()
    sys.stderr.flush()
    if nested and not held:
        sys.exit(agent_run.main(["agent-run", "--"] + argv))
    limits = scope_limits(cfg, call.slice_name)
    agent_run.run(argv, via="heavy", project=project, text=job.get("cmd"), after=(lambda: finish_ref(h)) if held else None,
                  caller=h._CALLER_IDENTITY, record=not nested, limits=limits, slice_name=call.slice_name)
