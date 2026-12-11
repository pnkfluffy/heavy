#!/usr/bin/python3
"""heavy / pw / browser - run heavy dev jobs on the hosts of a small build fleet (configured in
~/.config/compute/system.json).

usage: heavy [opts] <cmd...>        run on the best host (compute class unless the command looks like a browser job)
       pw [opts] <cmd...>           same, forced browser class (prefers the hosts of classes.browser.prefer)
       browser [opts] <cmd...>      alias of pw
       heavy gate-capacity --repo KEY [--lane gate]  JSON measured capacity of the gate hosts; no job starts
       heavy --version              print the Heavy version (no config needed)
       heavy status                 load / mem / running jobs on every host
       heavy log [N]                last N job records
       heavy where <cmd...>         print which host would be chosen, run nothing
       heavy config show [KEY]      the effective routing config, one leaf per line (`config sources`: with its layer)
       heavy seed-marker DIR --worktree WT [--commit SHA]  mark a non-Git snapshot folder DIR as built from WT
                     (only markers written this way are used to seed DIR from WT's Git objects)
       heavy host add [NAME [USER@ADDR]] [--offers ROLE,...] [--replace]  check a job host over ssh and add it to
                     ~/.config/compute/system.json (default: this machine as local at localhost)
       heavy project add [OWNER/REPO] [--replace] [-- CMD...]  enroll the repository of this checkout; with CMD,
                     write a starter .ci/factory.json (router/onboard.py)
       heavy gate [--tree DIR] [--limit SECONDS]  run the checks of .ci/factory.json here, now: no SSH, no GitHub
                     (router/local_gate.py; `heavy gate --help` for the exit codes)
opts:  --probe-run     run a diagnostic without cached capability exclusions or a derived Git base
       --retry-infra N  retry other infrastructure failures up to N times (or COMPUTE_RETRY_INFRA).
                        SSH loss before a command result gets one attempt on a different host.
       --single-attempt  return the first infrastructure result without restarting the command
       --healthy-host    queue for a measured fleet host with 1-minute load below its CPU count
       --gate-wait-seconds N  after N seconds rank eligible fleet hosts by load per core; requires --single-attempt
                        After the wait, ordinary CIQ safety limits still apply.
       HEAVY_ATTEMPT_FILE  optional caller-side JSON path; atomically records schema, job and host before execution,
                     resets host to null for each retry. An SSH replay adds the prior attempt receipt.
       --needs LIST    (alias --requires) comma-separated capabilities, e.g. docker,browser,java,git-lfs (the capability names of the config)
       --kind KIND   browser|docker|services|docker/services|test|typecheck|lint|script|other
       --lane NAME   queue lane: batch|gate|hotfix|release|revert|work (default: by the job; batch = long work that
                     can wait behind gates and normal work). Workers can declare a gate with --lane gate.
                     Inherited COMPUTE_LANE=gate is subject to the worker gate-marking rules.
       --long REASON  this job may run longer than its lanes.<lane>.max_run_s where the lane allows it (or COMPUTE_LONG=REASON); the reason is logged
       --task NAME   history task key
       --suite       count this command against the per-host suite cap
       --local       run here (no routing) --services postgres,redis (shared on Docker host; browser jobs use per-job relay)
       --pull PATH   copy PATH (relative to the repo root) back after the run, repeatable
       -e K=V        extra env var          --install-all  npm ci every lockfile dir
       --no-install  skip dependency check  -q            quieter
       -v            also print the placement notes (CPU reservations, the local lane)
       --ref REF     run the tree of REF (commit, branch, any ref, or a tree id) in a temporary detached work tree
       --git-state   with --ref or --remote-ref: require a private Git HEAD/index for the selected commit
       --git-base ORIGIN_REF  copy a fetched origin tracking ref and its merge base; repeatable with --ref or --remote-ref
       --proof       last stdout line: HEAVY-PROOF v1 tree=.. commit=.. verdict=pass|fail|none ...; a stored pass of the
                     same tree, command and env class is reused (--proof-max-age S, default 86400; --proof-fresh)
       --remote-ref COMMIT  run the tree of COMMIT (40 hex) with no tree on this machine: the job host or outside runner checks
                     it out of its Git mirror and checks its tree id; no fallback upload (exit 75 reason=...)
       --input LOCAL=REL  with --remote-ref: write file LOCAL at REL in the tree before the command (SHA-256 checked;
                     16 MiB each, 64 MiB in sum, 32 files; REL must not exist in the commit); repeatable
"""
import base64
from collections import Counter
import zlib
import select
import threading
import functools
import re, os, sys, json, time, subprocess, hashlib, shlex, fcntl, signal, fnmatch, socket, tempfile, datetime, random, shutil, math, glob, stat

sys.dont_write_bytecode = True


def version_line():
    """The one-line version for `heavy --version`: the release in the VERSION file beside router/, then, in a Git
    checkout, its exact commit (`git describe`: the tag it follows when the clone has tags). It needs no config, so
    a run of this file answers `--version` below, before the imports that read the site and fleet config. cli()
    answers it for a program that imports this module."""
    root = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))
    try:
        with open(os.path.join(root, "VERSION")) as stream:
            release = stream.read().strip()
    except OSError:
        release = "(no VERSION file)"
    if not os.path.exists(os.path.join(root, ".git")):
        return "heavy " + release
    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    try:
        described = subprocess.run(["git", "-C", root, "describe", "--tags", "--match", "v[0-9]*", "--always",
                                    "--dirty", "--abbrev=12"], capture_output=True, text=True, timeout=10,
                                   env=env, stdin=subprocess.DEVNULL).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        described = ""
    return "heavy %s (%s)" % (release, described) if described else "heavy " + release


import site_config

REAL_HOME = site_config.REAL_HOME
INSTALLED_CONFIG = os.path.join(REAL_HOME, ".config", "compute", "routing.json")
CONFIG = os.environ.get("COMPUTE_ROUTING_CONFIG") or INSTALLED_CONFIG
CHECKOUT_CONFIG = os.path.join(os.path.dirname(os.path.dirname(os.path.realpath(__file__))), "config", "routing.json")


def site_routing_path():
    """The site's routing.json: the installed file (or the installed system.json beside it). COMPUTE_ROUTING_CONFIG
    names it only where none is installed (a checkout, the published snapshot, a test). On a host with an installed
    file no caller and no checkout replaces it. Without either, config/routing.json of this checkout when it or a
    system.json beside it exists (system_config.installed_first, the order of fleet_config.routing_path)."""
    return site_config.system().installed_first(INSTALLED_CONFIG, CONFIG, CHECKOUT_CONFIG) or CONFIG


QUICK_HELP = """heavy - run builds and tests on the least busy machine you own, over SSH.

usage: heavy <command...>

Start here:
  heavy demo                      try Heavy offline in 1 minute: no SSH, no config, no account
  heavy host add                  add this machine (needs an SSH server here, Git and rsync)
  heavy host add NAME USER@ADDR   add another machine you reach over SSH
  heavy npm test                  run any command on the best host: heavy <cmd...>
  heavy where npm test            show which host would run it, and run nothing
  heavy status                    load, memory and running jobs on every host
  heavy log 20                    the last 20 jobs
  heavy project add -- npm test   gate the GitHub repository of this checkout with that command
  heavy gate                      run the gate checks of this checkout here, now: no SSH, no GitHub

More: heavy help all (every command and option), heavy --version
Dashboard: python3 dashboard/factory/server.py in the Heavy checkout (--port, default 43002)"""
HOST_ADD_HELP = ("add this machine (needs an SSH server here, Git and rsync)",
                 "add this machine (local-only when no SSH server answers here)")
DASHBOARD_HELP = ("python3 dashboard/factory/server.py in the Heavy checkout (--port, default 43002)",
                  "python3 dashboard/factory/server.py --sample in the Heavy checkout (a recorded sample fleet on "
                  "http://127.0.0.1:43002/)")
RUN_HELP = ("run any command on the best host: heavy <cmd...>",
            "run any command, on this machine until you add an SSH host: heavy <cmd...>")


def configured():
    path = site_routing_path()
    return os.path.isfile(path) or site_config.system().sibling(path) is not None


def quick_help():
    if configured():
        return QUICK_HELP
    return QUICK_HELP.replace(*HOST_ADD_HELP).replace(*RUN_HELP).replace(*DASHBOARD_HELP)


def standalone(args):
    if args == ["--version"]:
        print(version_line())
        return 0
    if not args or args[0] in ("-h", "--help", "help"):
        print(__doc__ if args[1:2] == ["all"] else quick_help())
        return 0
    if args[:2] == ["host", "add"]:
        import no_hosts
        import onboard
        return onboard.main(args, no_hosts.state(os.path.dirname(INSTALLED_CONFIG), configured()))
    if args[:1] == ["gate"]:
        import local_gate
        return local_gate.main(args[1:])
    return None


if __name__ == "__main__":
    code = standalone(sys.argv[1:])
    if code is not None:
        sys.exit(code)

site_path = None
try:
    site_path = site_config.source()
    site = site_config.load(site_path)
    AGENT_HOME_HOST = site_config.get("hosts.agent_home", data=site)
    LOCAL_HOST = site_config.get("hosts.local_alias", data=site)
    DEFER_RELEASE_HOSTS = tuple(site_config.get("hosts.defer_release", data=site))
    MINI_HOSTS = tuple(site_config.get("hosts.minis", data=site))
    AGENT_PROJECTS_DIR = site_config.get("paths.agent_projects_dir", data=site)
    AGENT_SCRATCH = site_config.home_path("paths.agent_scratch", data=site)
    GATE_REPO_KEYS = tuple(site_config.get("projects.gate_repo_keys", data=site))
    LOCAL_JOB_PROJECTS = tuple(site_config.get("projects.local_job_projects", data=site))
    THIN_TASK_PREFIX = site_config.get("projects.thin_task_prefix", data=site)
    SITE_REQUIREMENTS = tuple(site_config.get("projects.requirements", data=site))
    REVERT_GATE_ENV = site_config.get("projects.revert_gate_env", data=site)
    CALLER_LABELS = site_config.table("projects.caller_labels", data=site)
    E2E_DB = site_config.get("projects.e2e_db", data=site)
    BROWSER_WORDS = list(site_config.get("projects.browser_words", data=site))
    AGENT_ENV = site_config.table("agent_env", data=site)
    LEGACY_OWNER = site_config.get("hosts.legacy_caller", data=site)
except (site_config.system().Invalid, KeyError, TypeError, AttributeError, OSError) as error:
    if __name__ != "__main__":
        raise
    if site_path and not isinstance(error, site_config.system().Invalid):
        error = "%s: %s" % (site_path, error)
    sys.exit(site_config.system().cli_error(error))


import home_work
from placement import Cost, History, capability_command, command_family, identity, infer_kind, percentile, positive, read_history, stale_capability_notes, down_hosts, excluded_message, DOWN_GIVE_UP_S, PREFER_NOT_REASON, prefer_other_hosts, rerun_preference
from placement import capability_block as placement_capability_block, host_node_version, job_capabilities, local_placement_block, merge_gate_verdicts, node_nowhere, node_requirement_block
import long_job
from remote import command_timing, copy_stage, gate_admission, heavy_home, job_scope, mirror_cache, node_heap, nested_heavy
import headroom_runtime
import project_git
import gate_paths
import agent_inplace
from caller_scope import caller_identity, gate_repo
import land_dry_policy
import outside
import outside_job
import peak_admission
import unit_batch_admission
import work_timing
import job_tree
import node_need
import caller_paths
import rerun, test_results
import release_lease
CIQ_PROTO = (2, 3)      # queue protocols heavy works with (ciq PROTO); deploy.py and CIQ deploy.sh check the pair
try:                                   # the one queue (ciq); every call fails open
    sys.path.insert(1, os.path.join(REAL_HOME, ".local", "share", "ciq", "current"))
    import ciq_client
except Exception:
    ciq_client = None
import ssh_transport
import local_host
import log_rotation
from infra_policy import HealthStore, classify as classify_infra
import copy_back
from output_stage import OutputStage
from proof_stream import ProofReceiver, _atomic_json as write_durable_proof_manifest
from staging_budget import Budget, DEFAULT_CAP, DEFAULT_RESERVATION, prune_proof_manifests
from contextlib import ExitStack, contextmanager, nullcontext, suppress

import fleet_config

DATA = os.path.join(REAL_HOME, ".local", "share", "compute-router")
LOG = os.path.join(DATA, "jobs.log")
# Measured Node heap budgets per command family ({"families_gib": {family: GiB}}), state of this host, not config.
FAMILY_MEMORY = os.path.join(REAL_HOME, ".local", "state", "compute-router", "family-memory.json")


# An outside runner is reached through a plug (router/outside.py). Heavy holds no plug's
# code or name. The plug of this job's queue go names the run: host and backend `<plug>`, job record keys
# `<plug>_machine`, `<plug>_phases`, ..., health keys `<plug>:<machine>`, queue-log words `<plug> accepted`. Marks
# that heavy sets and reads itself across a re-exec are HEAVY_OUTSIDE_<NAME>.
_OUTSIDE = {}       # this job's take: plug (outside.Plug), offer, needs, job. Never logged: the offer has the ticket.


def outside_names():
    """The names of the installed plugs ([] = local hosts only)."""
    return [plug.name for plug in outside.plugs()]


def outside_plug():
    """The plug name of this job's outside run; "outside" while the job has no take."""
    plug = _OUTSIDE.get("plug")
    return plug.name if plug else "outside"


def outside_host(host):
    """True when host is the plug of this job's outside run."""
    return bool(host) and bool(_OUTSIDE.get("plug")) and host == _OUTSIDE["plug"].name


def lk(name, plug=None):
    """A job-record or state key of an outside run: `<plug>_<name>`."""
    return (plug or outside_plug()) + "_" + name


def outside_env(name):
    """An environment mark of heavy's outside path: HEAVY_OUTSIDE_<NAME>."""
    return outside_job.ENV_PREFIX + name
TIMING_LOG = os.path.join(DATA, "jobs-timing.log")    # one line per job: host, kind, wait_s, run_s (tune cutoffs from it)
HEAVY_SOURCE = os.path.realpath(__file__)
RELEASE_LEASE = release_lease.hold(release_lease.__file__, HEAVY_SOURCE)
REMOTE_SCRIPT = os.path.join(os.path.dirname(HEAVY_SOURCE), "remote", "cr_remote.py")
LOCAL_RUN = os.path.join(DATA, "running")
REGISTRATION_TRASH = os.path.join(REAL_HOME, ".Trash")
CACHE = os.environ.get("HEAVY_STATE_DIR") or os.path.join(REAL_HOME, ".cache", "heavy")
SSH_CONFIG = os.path.join(REAL_HOME, ".ssh", "config")


class StateDirError(OSError):
    """heavy's state folder is not safe to use (not a directory, a link, or owned by another user)."""


_CACHE_CHECKED = set()


def ensure_cache():
    """Create the state folder CACHE (mode 0700) and check it: a real directory (not a link) owned by this user with
    no group or other access. A wrong mode on our own folder is fixed; anything else raises StateDirError."""
    folder = CACHE
    if folder in _CACHE_CHECKED:
        try:
            if stat.S_ISDIR(os.lstat(folder).st_mode):
                return folder
        except OSError:
            pass
        _CACHE_CHECKED.discard(folder)
    if not os.path.isabs(folder):
        raise StateDirError("heavy: state folder %r is not an absolute path (HEAVY_STATE_DIR)" % folder)
    os.makedirs(os.path.dirname(folder), mode=0o700, exist_ok=True)
    try:
        os.mkdir(folder, 0o700)
    except FileExistsError:
        pass
    try:
        fd = os.open(folder, os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_DIRECTORY", 0))
    except OSError as error:
        raise StateDirError("heavy: state folder %s is not a real directory (%s); move it away and run again"
                            % (folder, error.strerror))
    try:
        st = os.fstat(fd)
        if not stat.S_ISDIR(st.st_mode):
            raise StateDirError("heavy: state folder %s is not a directory; move it away and run again" % folder)
        if st.st_uid != os.getuid():
            raise StateDirError("heavy: state folder %s is owned by uid %d, not by this user (uid %d); refusing to use it"
                                % (folder, st.st_uid, os.getuid()))
        if stat.S_IMODE(st.st_mode) & 0o077:
            os.fchmod(fd, 0o700)
    finally:
        os.close(fd)
    _CACHE_CHECKED.add(folder)
    return folder


def state_open(path):
    """Open a file of the state folder for append (logs, flock files); a link at path is refused, not followed."""
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0), 0o600)
    return os.fdopen(fd, "a")
RSYNC = "/opt/homebrew/bin/rsync" if os.path.exists("/opt/homebrew/bin/rsync") else "/usr/bin/rsync"
QUIET = False
VERBOSE = False
_QUEUE_REGISTRATION = None
_INFRA_ATTEMPT = {"index": 0, "failed_hosts": set(), "root_job": None}
_CALLER_IDENTITY = {}
_STAGING_LEASES = []
if os.environ.get("HEAVY_INFRA_CONTEXT"):
    try:
        _saved = json.loads(os.environ["HEAVY_INFRA_CONTEXT"])
        if isinstance(_saved, dict) and _saved.get("pin_notice_pid") == os.getpid():
            _INFRA_ATTEMPT["pin_notice_sent"] = True
        if ((os.environ.get("HEAVY_REEXEC_COUNT") or os.environ.get(outside_env("REQUEUE")) == "1")
                and isinstance(_saved, dict) and _saved.get("index") in (1, 2, 3, 4)):
            _INFRA_ATTEMPT.update(index=_saved["index"], root_job=_saved.get("root_job"),
                                  failed_hosts=set(_saved.get("failed_hosts") or []),
                                  failed_outside_machines=set(_saved.get("failed_outside_machines") or []),
                                  last_failure=_saved.get("last_failure"), ssh_retry=_saved.get("ssh_retry"), routed_reason=_saved.get("routed_reason"),
                                  slow_host_retried=bool(_saved.get("slow_host_retried") or _saved.get("home_kill_retried") or _saved.get("home_retry")))
            for item in _saved.get("leases", []):
                budget = Budget(os.path.join(DATA, "attempt-outputs"), LOCAL_RUN)
                budget.adopt(item["job"], int(item["fd"]))
                _STAGING_LEASES.append({"budget": budget, "job": item["job"], "thread": None})
            if _saved.get("last_stage"):
                _s = _saved["last_stage"]
                _INFRA_ATTEMPT["last_stage"] = OutputStage(_s["parent"], _s["job"], _s["root"], _s["env"])
    except (ValueError, TypeError, KeyError, OSError):
        pass


def create_attempt_stage(job, root, env_pulls, cfg):
    """Reserve bounded router-only staging or use normal copy-back."""
    settings = cfg.get("infra_staging") or {}
    try:
        prune_proof_manifests(os.path.join(DATA, "proof-manifests"))
        budget = Budget(os.path.join(DATA, "attempt-outputs"), LOCAL_RUN,
                        cap=int(settings.get("cap_bytes", DEFAULT_CAP)),
                        reservation=DEFAULT_RESERVATION)
        acquired = budget.acquire(job)
        if budget.evicted:
            queue_note("attempt staging evicted inactive entries: %s" % ",".join(budget.evicted), {})
        if not acquired:
            return None
        lease = {"budget": budget, "job": job, "thread": None}
        _STAGING_LEASES.append(lease)
        return OutputStage(budget.parent, job, root, env_pulls)
    except (OSError, ValueError, TypeError) as error:
        warn("attempt staging unavailable; using normal copy-back: %s" % type(error).__name__)
        return None


def cleanup_attempt_stages():
    for lease in _STAGING_LEASES:
        thread = lease.get("thread")
        if thread is not None and thread.is_alive():
            def release_when_stopped(item=lease, worker=thread):
                worker.join()
                try:
                    item["budget"].release(item["job"])
                except (OSError, ValueError):
                    pass
            threading.Thread(target=release_when_stopped, daemon=True).start()
            continue
        try:
            lease["budget"].release(lease["job"])
        except (OSError, ValueError) as error:
            warn("attempt staging cleanup deferred: %s" % type(error).__name__)
    _STAGING_LEASES.clear()


class InfraRetry(Exception):
    pass


class InfraTerminal(Exception):
    pass


def retry_attempt(rec, cfg, host, reason, started, same_host=False):
    """Record one infrastructure attempt and retry only within the caller's budget."""
    rec.update(host=host, exit=98, attempt_class="infra", attempt_reason=reason,
               attempt=_INFRA_ATTEMPT["index"] + 1, root_job=_INFRA_ATTEMPT["root_job"])
    if outside_host(host) and rec.get(lk("machine")):
        infra_health(cfg).fail(host + ":" + str(rec[lk("machine")]), rec["class"], reason)
    allowed = (not _INFRA_ATTEMPT.get("single_attempt") and _INFRA_ATTEMPT["index"] < _INFRA_ATTEMPT["limit"] and
               (same_host or not rec.get("hard_pin") or rec.get("retry_placement") in ("mac", "other_host"))
               and host is not None)
    if not allowed:
        return False
    _INFRA_ATTEMPT["last_failure"] = dict(rec)
    rec["retrying"] = True
    rec["command_started"] = started
    log_job(rec)
    if outside_host(host):
        _INFRA_ATTEMPT.setdefault("failed_outside_machines", set()).add(rec.get(lk("machine")))
    elif not same_host:
        _INFRA_ATTEMPT["failed_hosts"].add(host)
    _INFRA_ATTEMPT["index"] += 1
    sys.stderr.write("[heavy] infra retry %d/%d after %s: %s (%s)\n" %
                     (_INFRA_ATTEMPT["index"], _INFRA_ATTEMPT["limit"], host, rec["class"], reason))
    sys.stderr.flush()
    raise InfraRetry()


LEASE_FENCE_MARGIN_S = 30
FENCE_POLL_S = 15
PRIOR_CONTAINED, PRIOR_GROUP_ENDED, PRIOR_FENCED, PRIOR_NOT_STARTED = "contained", "group_ended", "fenced", "not_started"
RUNNER_END_REASONS = {job_scope.LEASE_EXPIRED: "remote client lease expired",
                      job_scope.CANCELLED: "remote job cancelled",
                      job_scope.RUNNER_KILLED: "remote runner was killed",
                      job_scope.RUNNER_ERROR: "Heavy failed on the job host, not your tests: its runner stopped on "
                                              "an error (the line above names it)"}


def start_refused(rc):
    """True when a start exit proves the runner launched nothing: its own error exit. An exit of 128 or more may be
    a signal to the local ssh client after the request reached the runner."""
    return 0 < rc < 128


def prior_exit_state(status):
    """How far a finished reply proves the remote job is gone. "contained": the job's kernel scope was killed and
    the kernel reported it empty. "group_ended": its process groups were seen gone, which does not exclude a
    process that left them. None: the exit is recorded and nothing more is known, so the job counts as running."""
    if status.get("containment") == job_scope.CONTAINED:
        return PRIOR_CONTAINED
    return PRIOR_GROUP_ENDED if status.get("group_ended") else None


def remote_infra_end(status):
    """The reason when a finished reply is not the command's own exit: the runner names why it ended the job, or
    a cancel ended what a dead supervisor left."""
    if status.get("exit_reason"):
        return RUNNER_END_REASONS.get(status["exit_reason"], "remote runner ended the job: %s" % status["exit_reason"])
    return "remote job cancelled" if status.get("cancellation_confirmed") else None


def settle_prior_attempt(backend, job_id):
    """Put the failed attempt's remote job out of the way before the caller starts another attempt or returns.
    -> (state, seconds waited). With no recorded exit the job may still run under its client lease, so this asks
    for a cancel and waits until one confirms or until backend.fence_until, the caller's monotonic time by which
    a lease last renewed during the run has expired on the host (a cancel request renews nothing)."""
    prior = getattr(backend, "prior_exit", None)
    started = time.monotonic()
    told = False
    while not prior:
        prior = backend.cancel_and_confirm(job_id, wait_s=min(30.0, max(1.0, backend.fence_until - time.monotonic())))
        left = backend.fence_until - time.monotonic()
        if prior or left <= 0:
            break
        if not told:
            warn("remote exit of %s on %s is unconfirmed; holding for up to %d s until its lease has expired" %
                 (job_id, backend.name, left))
            told = True
        time.sleep(min(left, FENCE_POLL_S))
    return prior or PRIOR_FENCED, round(time.monotonic() - started, 1)


def retry_remote_attempt(rec, cfg, backend, job_id, cause, started):
    """Move an SSH job with no command exit to another host once."""
    host = backend.name
    if not getattr(backend, "transport_failed", False):
        return retry_attempt(rec, cfg, host, cause, started)

    observed_exit = rec.get("command_exit", 255)
    rec.update(host_fault=True, command_ended=False, command_exit=None, transport_exit=observed_exit,
               attempt_class="infra", attempt_reason=cause)
    prior, waited = settle_prior_attempt(backend, job_id)
    settled = dict(prior_exit_confirmed=prior in (PRIOR_CONTAINED, PRIOR_NOT_STARTED), prior_exit=prior)
    if prior == PRIOR_FENCED:
        settled["fence_wait_s"] = waited
    elif prior == PRIOR_GROUP_ENDED:
        warn("%s on %s ended without a kernel scope proof; a process that left its group may remain" % (job_id, host))
    rec.update(settled)
    if _INFRA_ATTEMPT.get("ssh_retry"):
        rec["retry_blocked"] = "SSH failover already used"
        return False
    if _INFRA_ATTEMPT.get("single_attempt"):
        rec["retry_blocked"] = "single attempt requested"
        return False
    receipt = dict(job=job_id, host=host, reason=cause, transport_exit=observed_exit, **settled)
    receipt.update(transport_fields(backend))
    _INFRA_ATTEMPT.update(ssh_retry=receipt, limit=_INFRA_ATTEMPT["index"] + 1)
    rec.update(ssh_retry=receipt, retry_placement="other_host")
    return retry_attempt(rec, cfg, host, cause, started)


def queue_sleep(seconds):
    time.sleep(seconds)


def queue_start(job_id):
    global _QUEUE_REGISTRATION
    _QUEUE_REGISTRATION = os.path.join(LOCAL_RUN, job_id + ".json")


def queue_stop():
    global _QUEUE_REGISTRATION
    _QUEUE_REGISTRATION = None


def say(msg):
    if not QUIET:
        try:
            sys.stderr.write("[heavy] %s\n" % msg)
            sys.stderr.flush()
        except BrokenPipeError:
            pass


def verbose_note(msg):
    """A placement note for `-v`: reservations, the local lane and other internals of the choice."""
    if VERBOSE:
        say(msg)


def host_pin_notice(reason, *, pin_given=True):
    if pin_given and not _INFRA_ATTEMPT.get("pin_notice_sent"):
        with suppress(BrokenPipeError):
            print("[heavy] host pin ignored: " + reason, file=sys.stderr, flush=True)
        _INFRA_ATTEMPT["pin_notice_sent"] = True


def warn(msg):
    try:
        sys.stderr.write("[heavy] WARNING: %s\n" % msg)
        sys.stderr.flush()
    except BrokenPipeError:
        pass


def _deep_merge(dst, src):
    for key, value in src.items():
        if key.startswith("_"):
            continue
        if isinstance(value, dict) and isinstance(dst.get(key), dict):
            _deep_merge(dst[key], value)
        else:
            dst[key] = value
    return dst


def copy_policy_supported():
    # A waiting new client may outlive a rollback to the old runner template.
    with open(REMOTE_SCRIPT) as source:
        return "def apply_copy_hygiene_policy(" in source.read()


def copy_hygiene_policy(cfg, fresh=True):
    """Only this release-owned key bypasses a queued/narrowed config snapshot."""
    policy = (cfg.get("sync") or {}).get("copy_hygiene", {})
    if fresh:
        try:
            with open(INSTALLED_CONFIG) as source:
                installed = json.load(source)
            policy = (installed.get("sync") or {}).get("copy_hygiene", policy)
        except FileNotFoundError:
            pass  # Standalone source/tests have no installed routing config.
    result = dict(mode="off", ignored="shadow", git_state="off", runtime_stray_dirs=[".wrangler"])
    if not isinstance(policy, dict):
        raise RuntimeError("invalid installed copy hygiene policy")
    result.update(policy)
    problems = [p for p in config_problems({"sync": {"copy_hygiene": result}, "machines": {}})
                if p.startswith("sync.copy_hygiene:")]
    if problems:
        raise RuntimeError("; ".join(problems))
    return result


def refresh_copy_hygiene(cfg):
    cfg.setdefault("sync", {})["copy_hygiene"] = copy_hygiene_policy(cfg)


def refresh_seed_marker_policy(cfg):
    """Unsigned seed markers are refused unless sync.seed_marker_unsigned is exactly "commit"."""
    import git_seed_common
    unsigned = (cfg.get("sync") or {}).get("seed_marker_unsigned")
    git_seed_common.UNSIGNED_POLICY["mode"] = "commit" if unsigned == "commit" else "refuse"


def refresh_git_identity(cfg, extra_env, legacy_value=None, *, fresh=True):
    """Refresh just the Git proof tag when a queued job crosses a policy change."""
    if copy_hygiene_policy(cfg, fresh=fresh).get("git_state") == "required":
        extra_env["HEAVY_GIT_STATE"] = "commit-required-v1"
    elif legacy_value is not None:
        extra_env["HEAVY_GIT_STATE"] = legacy_value
    else:
        extra_env.pop("HEAVY_GIT_STATE", None)
    facts = _REF_JOB.get("facts")
    if facts:
        if "HEAVY_GIT_STATE" in extra_env:
            facts["extra_env"]["HEAVY_GIT_STATE"] = extra_env["HEAVY_GIT_STATE"]
        else:
            facts["extra_env"].pop("HEAVY_GIT_STATE", None)


def config_problems(cfg):
    """Faults of a merged config that change admission by accident -> [text]. Example: an overlay that set only
    machines.<host>.jobs.lane_off; a jobs block switches on the strict job rule (no requirement allowed without
    requirements_ok), so the host refused every browser job for 20 minutes."""
    out = []
    hygiene = (cfg.get("sync") or {}).get("copy_hygiene", {})
    if (not isinstance(hygiene, dict) or hygiene.get("mode", "off") not in ("off", "shadow", "enforce")
            or hygiene.get("ignored", "shadow") not in ("shadow", "keep", "remove")
            or hygiene.get("git_state", "off") not in ("off", "required")):
        out.append("sync.copy_hygiene: mode must be off/shadow/enforce; ignored must be shadow/keep/remove; git_state must be off/required")
    if isinstance(hygiene, dict) and hygiene.get("mode") == "enforce" and hygiene.get("git_state") != "required":
        out.append("sync.copy_hygiene: enforce requires git_state=required; never delete Git without a replacement")
    if isinstance(hygiene, dict):
        names = hygiene.get("runtime_stray_dirs", [".wrangler"])
        if (not isinstance(names, list) or ".wrangler" not in names or any(not isinstance(name, str)
                or not re.fullmatch(r"[A-Za-z0-9_.-]+", name) or name in (".", "..", ".git", ".heavy", "node_modules") for name in names)):
            out.append("sync.copy_hygiene: runtime_stray_dirs must include .wrangler and safe directory names only")
    machines = cfg.get("machines")
    if not isinstance(machines, dict):
        return ["machines is not a map"]

    def regexes(where, patterns):
        if patterns is None:
            return
        if not isinstance(patterns, list):
            out.append("%s is not a list" % where)
            return
        for pattern in patterns:
            try:
                re.compile(pattern)
            except (re.error, TypeError) as error:
                out.append("%s: bad regex %r (%s)" % (where, pattern, error))

    def lanes(where, table):
        if table is None:
            return
        if not isinstance(table, dict):
            out.append("%s is not a map of repo -> lanes" % where)
            return
        for repo, names in table.items():
            bad = [x for x in (names if isinstance(names, list) else [names]) if x not in QUEUE_LANES]
            if not isinstance(names, list) or bad:
                out.append("%s.%s: lanes must be a list of %s (got %r)" % (where, repo, ", ".join(sorted(QUEUE_LANES)), names))
    for name, machine in machines.items():
        if not isinstance(machine, dict):
            continue
        lanes("machines.%s.lane_off" % name, machine.get("lane_off"))
        regexes("machines.%s.skip_patterns" % name, machine.get("skip_patterns"))
        jobs = machine.get("jobs")
        if jobs is None:
            continue
        if not isinstance(jobs, dict):
            out.append("machines.%s.jobs is not a map" % name)
            continue
        if "requirements_ok" not in jobs:
            out.append("machines.%s.jobs has no requirements_ok: a jobs block switches on the strict job rule (no browser, "
                       "docker or secret-env job); name what the host offers, or use machines.%s.lane_off for lanes only"
                       % (name, name))
        elif not isinstance(jobs.get("requirements_ok"), list):
            out.append("machines.%s.jobs.requirements_ok is not a list" % name)
        regexes("machines.%s.jobs.deny_any" % name, jobs.get("deny_any"))
        regexes("machines.%s.jobs.match_any" % name, jobs.get("match_any"))
        lanes("machines.%s.jobs.lane_off" % name, jobs.get("lane_off"))
        if jobs.get("heavy") not in (None, "open", "runners_and_linux_only"):
            out.append("machines.%s.jobs.heavy must be open or runners_and_linux_only (got %r)" % (name, jobs.get("heavy")))
    for key in ("park", "overflow", "sync", "seeds"):
        if key in cfg and not isinstance(cfg[key], dict):
            out.append("%s is not a map" % key)
    return out


# Once 35 of 40 waiting clients ran admission code older than heavy.py on disk
# (Python never reloads), so they kept refusing hosts that the new rule admits. A client that is still only WAITING
# (no reservation, no copy, no remote process) re-executes itself when the active router code changes.
# Keep the active path unresolved so a release switch is visible to the old process.
def router_code_dir(script, live_dir):
    active = os.path.join(live_dir, "heavy.py")
    if os.path.realpath(script) == os.path.realpath(active):
        return live_dir
    return os.path.dirname(os.path.realpath(script))


CODE_DIR = router_code_dir(__file__, DATA)
CODE_FILES = [os.path.join(CODE_DIR, n) for n in
              ("heavy.py", "placement.py", "file_checkpoint.py", "ssh_transport.py", "headroom_runtime.py",
               "infra_policy.py", "copy_back.py", "output_stage.py", "proof_stream.py",
               "staging_budget.py", "peak_admission.py", "home_work.py", "land_dry_policy.py", "outside.py", "outside_job.py", "long_job.py", "git_seed_common.py", "project_git.py", "gate_paths.py")]
CODE_FILES.extend([REMOTE_SCRIPT, *(os.path.join(CODE_DIR, "remote", name)
                                    for name in ("node_heap.py", "nested_heavy.py", "gate_admission.py", "command_timing.py", "mirror_cache.py", "copy_stage.py", "job_scope.py", "heavy_home.py"))])


REEXEC_MAX = 20


_CODE_HASHES = {}      # path -> ((mtime_ns, size, ino), sha1): a file is read again only when its stat changes


def code_stamp():
    """The CONTENT of heavy's code files (sha1 each). A stamp of (mtime, size) changed with every deploy (each
    deploy builds a new release folder, also for config-only changes: 11 deploys in two hours) and re-executed
    every waiting client. A re-exec leaves the queue and repeats the slow start; one long job (nice 19, caller at
    load 55) waited 2.5 h and one of its starts took 60 min."""
    out = {}
    for path in CODE_FILES:
        try:
            st = os.stat(path)
        except OSError:
            out[path] = None
            continue
        key = (st.st_mtime_ns, st.st_size, st.st_ino)
        cached = _CODE_HASHES.get(path)
        if cached and cached[0] == key:
            out[path] = cached[1]
            continue
        try:
            with open(path, "rb") as stream:
                digest = hashlib.sha1(stream.read()).hexdigest()
        except OSError:
            out[path] = None
            continue
        _CODE_HASHES[path] = (key, digest)
        out[path] = digest
    return out


_CODE_STAMP = code_stamp()


def retire_hold(directory, trash=None):
    """Move a disposable held-output directory to Trash without deleting it."""
    if not directory:
        return None
    import pwd, uuid
    trash = trash or os.path.join(REAL_HOME, '.local', 'share', 'Trash', 'files')
    try:
        os.makedirs(trash, mode=0o700, exist_ok=True)
        target = os.path.join(trash, outside_plug() + '-held-output-' + uuid.uuid4().hex)
        os.rename(directory, target)
        return target
    except OSError:
        return None


def infra_context():
    """HEAVY_INFRA_CONTEXT of a re-exec: the used infra retry budget, the failed hosts and outside machines, the staging leases."""
    stage = _INFRA_ATTEMPT.get("last_stage")
    stage_state = (dict(parent=os.path.dirname(stage.directory), job=os.path.basename(stage.directory), root=stage.destination,
                        env=[(remote, local, is_file) for remote, _, is_file, local in stage.env]) if stage else None)
    leases = []
    for item in _STAGING_LEASES:
        handle = item["budget"].handles.get(item["job"])
        if handle is not None:
            os.set_inheritable(handle.fileno(), True)
            leases.append({"job": item["job"], "fd": handle.fileno()})
    return json.dumps(dict(index=_INFRA_ATTEMPT["index"], root_job=_INFRA_ATTEMPT["root_job"], leases=leases,
        failed_hosts=list(_INFRA_ATTEMPT["failed_hosts"]), failed_outside_machines=list(_INFRA_ATTEMPT.get("failed_outside_machines", ())),
        last_failure=_INFRA_ATTEMPT.get("last_failure"), last_stage=stage_state,
        ssh_retry=_INFRA_ATTEMPT.get("ssh_retry"), slow_host_retried=_INFRA_ATTEMPT.get("slow_host_retried"),
        routed_reason=_INFRA_ATTEMPT.get("routed_reason")))


def requeue_outside(lr, stage, queued_at, owned_host_only=False, refusal=False, marks=None):
    """Return an outside attempt that did not run the command to its end to admission with its original queue time.
    Never returns. owned_host_only, or the last counted requeue (outside_job.count_requeue): the next asks no plug.
    marks: more environment of the new process. Every requeue of an outside start goes through here: it leaves this
    attempt (its running mark, its lane mark) and starts heavy again."""
    queue_note("%s requeue stage=%s" % (outside_plug(), stage), {}, quiet=True)
    not_before = max(outside_job.refusals(os.environ)[1], time.monotonic() + outside_job.REFUSAL_BACKOFF_S)
    env = dict(os.environ, **{outside_env("REQUEUE"): "1", "HEAVY_REEXEC_QUEUED_AT": str(queued_at),
                              outside_job.NOT_BEFORE_ENV: repr(not_before)}, **(marks or {}))
    if owned_host_only or not refusal and outside_job.count_requeue(env):
        env[outside_env("OWNED_HOST_ONLY")] = "1"
    if _INFRA_ATTEMPT["index"]:
        env["HEAVY_INFRA_CONTEXT"] = infra_context()
    with suppress(OSError):
        os.unlink(lr)
    with suppress(Exception):
        lane_mark(False)
    for stream in (sys.stdout, sys.stderr):
        with suppress(Exception):
            stream.flush()
    reexec_heavy([sys.executable] + sys.argv, env)


# Gate guard (the untrusted-runner guard of any outside runner). A pre-land gate may run outside, but its output
# reaches stdout only when the run is final (the land tool parses THIN_BEGIN/THIN_END blocks; a block printed two
# times makes the result invalid). A run that is not final starts again on a Mac or another box with its original
# queue time, inside the job's requeue bound. Slow boxes and outside-only failures are counted; after stop_after_infra of them in a row, pre-land
# gates stop going outside. Settings: routing.json outside_guard. Without them no guarded job goes outside.
GATE_GUARD_DEFAULTS = {"command_factor": 3.0, "command_min_s": 600, "stop_after_infra": 2}
SLOW_BOX_WINDOW_S = 24 * 3600


def gate_guard_state(plug=None):
    """The guard state file of a plug: one per plug name, so a stopped guard stays stopped."""
    return os.path.join(DATA, "%s-gate-guard.json" % (plug or outside_plug()))


def slow_boxes(plug=None):
    return os.path.join(DATA, "%s-slow-boxes.jsonl" % (plug or outside_plug()))


def gate_guard_settings(cfg):
    """The outside_guard settings when enabled is true, else None: a job that needs the guard then stays local."""
    guard = cfg.get("outside_guard")
    if not isinstance(guard, dict) or guard.get("enabled") is not True:
        return None
    out = dict(GATE_GUARD_DEFAULTS)
    for key, default in GATE_GUARD_DEFAULTS.items():
        try:
            out[key] = type(default)(guard.get(key, default))
        except (TypeError, ValueError):
            pass
    return out


def gate_guard_mode(cfg, gate_job):
    """Guard pre-land gates and qualification trials that can fall back to an owned host."""
    job = gate_job or {}
    return (bool(gate_guard_settings(cfg)) and (job.get("preland") or job.get("outside_trial"))
            and job.get("outside_owned_fallback", True))


def outside_refusal(cfg, job, env):
    """Why this job never asks a plug (heavy's own rules, before any ask), or None."""
    if env.get(outside_env("OWNED_HOST_ONLY")) == "1":
        return "owned_host_retry"
    if env.get("HEAVY_RERUN"):                  # only heavy's own rerun hook sets it: a rerun runs on local hosts
        return "rerun_local_only"
    if env.get("COMPUTE_OVERFLOW_OK") == "0":
        return "COMPUTE_OVERFLOW_OK=0"
    lane = "release" if job.get("release") else job_queue_lane(job)
    policy, qualification = fleet_config.provider_policy_for(cfg, fleet_config.OUTSIDE, lane)
    if policy == "off":
        return "project_lane_off"
    if policy == "not_qualified" or qualification == "not_qualified":
        return "unqualified"
    if qualification == "trial":
        if not gate_guard_settings(cfg):
            return "qualification_requires_guard"
        job["outside_trial"] = True
    return None


def gate_guard_outcome(end, action, plug):
    """-> (kind, reason) of an outside end. kind: pass, test (the command ran to its end and failed; copy-back was
    OK), slow (the run was stopped at its deadline), infra."""
    if outside_job.timed_out(end):
        return "slow", "%s box slow: %s" % (plug, end.why or "the run passed its deadline")
    if action == outside_job.OVERFLOW:
        return "infra", "%s output could not be held" % plug
    if action == outside_job.COPY_BACK:
        return "infra", "%s copy-back failed" % plug
    if action == outside_job.FINAL:
        return ("pass", "completed") if end.exit == 0 else ("test", "command exit %s" % end.exit)
    return "infra", "%s %s failed: %s" % (plug, end.stage, str(end.why or "no reason")[:outside_job.WHY_MAX])


def gate_guard_guest_infra(kind, reason, guest_infra):
    """An infra end that the runner's guest found itself is not a test result: a slow box is kind slow (the box goes
    on the slow-box list), any other guest infra end is kind infra. Example: a box took 26.7 ms for one sync
    write, the guest ended the gate with 98, and the guard counted it as a failed test."""
    if not guest_infra or kind == "pass":
        return kind, reason
    return ("slow" if str(guest_infra).startswith("slow box") else "infra"), str(guest_infra)


def gate_guard_command_limit(settings, expected):
    """-> (limit_s, expected_s). expected is the job's own history estimate, or None when heavy has none."""
    if isinstance(expected, (int, float)) and expected > 0:
        return max(settings["command_min_s"], settings["command_factor"] * expected), expected
    return settings["command_min_s"] * settings["command_factor"], None


def _gate_guard_read(path):
    try:
        with open(path) as stream:
            state = json.load(stream)
        if isinstance(state, dict):
            return state
    except (OSError, ValueError):
        pass
    return {}


def gate_guard_stopped(path=None):
    """True while the guard state file says stopped. A missing or broken file means not stopped."""
    return _gate_guard_read(path or gate_guard_state()).get("stopped") is True


def gate_guard_update(kind, job, machine, reason, settings, path=None, now=None):
    """Add one outcome to the guard state under an fcntl lock. -> (state, stopped_now)."""
    path = path or gate_guard_state()
    now = time.time() if now is None else now
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path + ".lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        old = _gate_guard_read(path)
        state = {"passed": 0, "infra_in_a_row": 0, "stopped": False, "stopped_reason": None, "stopped_at": None, "last": []}
        for key in ("passed", "infra_in_a_row", "red", "red_seen"):
            if isinstance(old.get(key), int) and not isinstance(old.get(key), bool):
                state[key] = old[key]
        for key in ("audit", "red_final_off"):          # the red-final rule's own records
            if old.get(key) is not None:
                state[key] = old[key]
        if isinstance(old.get("last"), list):
            state["last"] = old["last"]
        if old.get("stopped") is True:
            state.update(stopped=True, stopped_reason=old.get("stopped_reason"), stopped_at=old.get("stopped_at"))
        if kind == "pass":
            state["passed"] += 1
            state["infra_in_a_row"] = 0
        elif kind == "red":                              # a red gate result from outside that was taken as final
            state["red"] = state.get("red", 0) + 1
            state["infra_in_a_row"] = 0
        elif kind in ("infra", "slow"):
            state["infra_in_a_row"] += 1
        state["last"] = ([r for r in state["last"] if isinstance(r, dict)] +
                         [{"t": round(now, 2), "job": job, "machine": machine, "kind": kind, "reason": reason}])[-20:]
        stopped_now = False
        if not state["stopped"] and state["infra_in_a_row"] >= settings["stop_after_infra"]:
            stopped_now = True
            state.update(stopped=True, stopped_at=round(now, 2),
                         stopped_reason="%d %s-only failures in a row (last: %s)" % (state["infra_in_a_row"], outside_plug(), reason))
        tmp = path + ".%d.tmp" % os.getpid()
        with open(tmp, "w") as out:
            json.dump(state, out)
        os.replace(tmp, path)
    return state, stopped_now


RED_FINAL_AUDIT_ENV = outside_env("AUDIT")


def gate_guard_red_settings(cfg):
    """outside_guard.red_final -> {"sample_every": n} when enabled is true, else None (a red result from outside is
    never final: the earlier rule)."""
    rule = (cfg.get("outside_guard") or {}).get("red_final") if isinstance(cfg.get("outside_guard"), dict) else None
    if not isinstance(rule, dict) or rule.get("enabled") is not True:
        return None
    try:
        every = int(rule.get("sample_every", 10))
    except (TypeError, ValueError):
        every = 10
    return {"sample_every": max(1, every)}


def gate_guard_red_classified(kind, rc, phases, copied):
    """True when a red outside result is a test or check result that heavy can name as such: the guard's kind is `test`
    (the command ran to its end, no cancel, no held-output overflow, no infra end of the guest, copy-back done), the
    exit code is 1, the guest timed the command, and at least one file came back (the result file). Every other
    red (another exit code, no command time, no file) is not classified and gets its second run on a mini."""
    return (kind == "test" and rc == 1 and isinstance((phases or {}).get("command_s"), (int, float))
            and isinstance(copied, int) and not isinstance(copied, bool) and copied >= 1)


def gate_guard_red_decide(red, kind, rc, phases, copied, path=None):
    """Checked red outside gates were also red on a mini. -> "final" (the red
    result from outside is the gate's result), "sample" (one in sample_every: it runs again on a mini as an audit, and
    the pair is compared), or None (not final: the rule is off, was switched off by a pair that disagreed, or the red
    is not classified). Counts the classified reds under the guard's lock."""
    if not red or not gate_guard_red_classified(kind, rc, phases, copied):
        return None
    path = path or gate_guard_state()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path + ".lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        state = _gate_guard_read(path)
        if state.get("red_final_off"):
            return None
        seen = state.get("red_seen")
        seen = (seen if isinstance(seen, int) and not isinstance(seen, bool) else 0) + 1
        state["red_seen"] = seen
        tmp = path + ".%d.tmp" % os.getpid()
        with open(tmp, "w") as out:
            json.dump(state, out)
        os.replace(tmp, path)
    return "sample" if seen % red["sample_every"] == 0 else "final"


def gate_guard_audit(plug, outside_job_id, outside_rc, machine, mini_job, mini_rc, path=None, now=None):
    """The second run (on a mini) of a sampled red outside gate ended. -> "agree" (red too), "disagree" (the mini
    passed: the red-final rule switches itself off and says so in queue.log), or "unknown" (the mini run ended with
    another code: infra, a signal). Never raises."""
    try:
        path = path or gate_guard_state(plug)
        result = "agree" if mini_rc == 1 else "disagree" if mini_rc == 0 else "unknown"
        with open(path + ".lock", "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            state = _gate_guard_read(path)
            audit = state.get("audit") if isinstance(state.get("audit"), dict) else {}
            audit[result] = int(audit.get(result) or 0) + 1
            audit["last"] = (list(audit.get("last") or []) + [{
                "t": round(time.time() if now is None else now, 2), lk("job", plug): outside_job_id, lk("exit", plug): outside_rc,
                "machine": machine, "mini_job": mini_job, "mini_exit": mini_rc, "result": result}])[-20:]
            state["audit"] = audit
            if result == "disagree" and not state.get("red_final_off"):
                state["red_final_off"] = "audit pair disagreed: %s job %s (box %s) exit %s, mini job %s exit %s" % (
                    plug, outside_job_id, machine, outside_rc, mini_job, mini_rc)
            tmp = path + ".%d.tmp" % os.getpid()
            with open(tmp, "w") as out:
                json.dump(state, out)
            os.replace(tmp, path)
        note = "%s red-final audit: %s (job %s box %s exit %s; mini job %s exit %s)" % (
            plug, result, outside_job_id, machine, outside_rc, mini_job, mini_rc)
        if result == "disagree":
            note += "; the red-final rule is OFF (a red gate from %s runs again on a mini) until red_final_off is removed from %s" % (plug, path)
        queue_note(note, {})
        return result
    except Exception:
        return "unknown"


def gate_guard_audit_at_end(code, env=None):
    """Called at the end of every heavy run: when this run is the second (mini) run of a sampled red outside gate,
    record the pair. The mark is in the environment of the re-executed heavy (HEAVY_OUTSIDE_AUDIT =
    plug:job:exit:machine)."""
    mark = (env if env is not None else os.environ).get(RED_FINAL_AUDIT_ENV)
    if not mark:
        return None
    try:
        plug, outside_job_id, outside_rc, machine = mark.split(":", 3)
        if not outside_job.NAME.fullmatch(plug):
            return None
        return gate_guard_audit(plug, outside_job_id, int(outside_rc), machine, _GATE_JOB.get("job"), code)
    except (ValueError, TypeError):
        return None


def slow_box_append(machine, job, reason, phases, path=None, now=None):
    path = path or slow_boxes()
    now = time.time() if now is None else now
    row = {"ts": datetime.datetime.fromtimestamp(now).astimezone().isoformat(timespec="seconds"), "t": round(now, 2),
           "machine": machine, "job": job, "reason": reason, "phases": phases or {}}
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "a") as out:
        fcntl.flock(out, fcntl.LOCK_EX)
        out.write(json.dumps(row) + "\n")
        fcntl.flock(out, fcntl.LOCK_UN)


def slow_box_listed(machine, path=None, now=None, window_s=SLOW_BOX_WINDOW_S):
    """True when machine has a slow-box row in the last window_s seconds or is the box this run confirms. Never raises."""
    if not machine or machine == os.environ.get(outside_env("RED_BOX")):       # a red is never confirmed on its own box
        return bool(machine)
    now = time.time() if now is None else now
    try:
        with open(path or slow_boxes()) as stream:
            for line in stream:
                try:
                    row = json.loads(line)
                    if row.get("machine") == machine and now - float(row.get("t")) <= window_s:
                        return True
                except (ValueError, TypeError, AttributeError):
                    continue
    except OSError:
        pass
    return False


def gate_guard_account(settings, kind, job, machine, reason, phases):
    """Bookkeeping of one guard-mode outcome. Never raises: a failure here must not fail the job."""
    try:
        if kind == "slow":
            slow_box_append(machine, job, reason, phases)
            queue_note("%s slow box machine=%s job=%s reason=%s" % (outside_plug(), machine, job, reason), {})
    except Exception:
        pass
    try:
        state, stopped_now = gate_guard_update(kind, job, machine, reason, settings)
        if stopped_now:
            queue_note("%s gate guard stopped: %s; pre-land gates stay on the minis until %s is removed"
                       % (outside_plug(), state.get("stopped_reason"), gate_guard_state()), {})
    except Exception:
        pass


def requeue_outside_guard(machine, lr, reason, queued_at):
    """Start a not-final outside gate again through the queue: the first Mac that opens or another box
    (HEAVY_OUTSIDE_RED_BOX keeps this box out), after the job's third requeue (the requeue bound) a Mac only.
    queued_at is the original queue time: no outside time is added, so the job keeps its place. Never returns."""
    queue_note("%s gate not final job=%s reason=%s; requeueing (requeue bound: a Mac only after the third)" % (outside_plug(), _GATE_JOB.get("job", "unknown"), reason), {})
    requeue_outside(lr, "gate_guard", queued_at, marks={outside_env("RED_BOX"): str(machine or ""), "COMPUTE_PRO_OK": "0"})


def reexec_if_code_changed():
    """Call only from a waiting loop before anything is reserved. Never returns if it re-executes."""
    if _QUEUE_REGISTRATION and os.path.exists(_QUEUE_REGISTRATION):
        return
    if code_stamp() == _CODE_STAMP:
        return
    count = int(os.environ.get("HEAVY_REEXEC_COUNT", "0") or 0)
    if count >= REEXEC_MAX:
        return
    queued_at = os.environ.get("HEAVY_REEXEC_QUEUED_AT")
    if not queued_at:
        try:
            with open(os.path.join(DATA, "queue-state", "%d.json" % os.getpid())) as stream:
                queued_at = str(json.load(stream).get("queued_at") or time.time())
        except (OSError, ValueError):
            queued_at = str(time.time())
    say("router code changed on disk; re-entering the queue on the new code (waited %.0fs so far)" % (time.time() - float(queued_at)))
    try:
        lane_mark(False)
    except Exception:
        pass
    env = dict(os.environ, HEAVY_REEXEC_QUEUED_AT=queued_at, HEAVY_REEXEC_COUNT=str(count + 1))
    if _INFRA_ATTEMPT["index"]:
        env["HEAVY_INFRA_CONTEXT"] = infra_context()
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.flush()
        except Exception:
            pass
    original = sys.argv[0]
    script = os.path.join(DATA, "heavy.py") if CODE_DIR == DATA and os.path.realpath(original) == original else original
    reexec_heavy([sys.executable, script, *sys.argv[1:]], env)


_CFG_STAMP = {}


def config_stamp():
    out = {}
    path = site_routing_path()
    for one in filter(None, (path, site_config.system().sibling(path))):
        try:
            st = os.stat(one)
            out[one] = (st.st_mtime_ns, st.st_size)
        except OSError:
            out[one] = None
    return out


def config_changed_since(stamp):
    """Waiting clients re-read the config only when routing.json or its system file changed (2 stats per poll)."""
    current = config_stamp()
    if current != dict(stamp):
        stamp.clear()
        stamp.update(current)
        return True
    return False


def routing_env_ignored():
    """True when COMPUTE_ROUTING_CONFIG names another file on a host with an installed routing.json or system.json."""
    installed = os.path.isfile(INSTALLED_CONFIG) or site_config.system().sibling(INSTALLED_CONFIG)
    return bool(installed) and os.path.realpath(CONFIG) != os.path.realpath(INSTALLED_CONFIG)


_ROUTING_ENV_WARNED = False


def local_fallback_on(cfg):
    return cfg.get("local_fallback") is True


def load_cfg(trace=None):
    """The effective routing config, in 3 layers: the code defaults, the site's routing.json (with this caller host's
    entry and platform) and the project stages. Without a routing.json, the built-in routing of the system file beside
    it (router/system_config.py read_routing). trace (a list) gets one (source, deep copy) per step, in order
    (`heavy config sources`)."""
    def layer(source, cfg):
        if trace is not None:
            import copy
            trace.append((source, copy.deepcopy(cfg)))
        return cfg
    _CFG_STAMP.clear()
    _CFG_STAMP.update(config_stamp())
    global _ROUTING_ENV_WARNED
    if routing_env_ignored() and not _ROUTING_ENV_WARNED:
        warn("COMPUTE_ROUTING_CONFIG ignored: this host has an installed routing.json or system.json")
        _ROUTING_ENV_WARNED = True
    path = site_routing_path()
    for source, cfg in site_config.system().routing_layers(path):
        cfg = layer(source, cfg)
    cfg = layer("callers overlay", apply_caller_overlay(cfg))
    cfg["_queue_optional"] = local_fallback_on(cfg)
    cfg = layer("platform", apply_platform(cfg))
    return layer("project stages", fleet_config.apply_stages(cfg))


def now_iso():
    return datetime.datetime.now().astimezone().isoformat(timespec="seconds")


HUNG_EXTERNAL_COMMANDS = ["docker", "docker-compose", "colima", "ssh", "scp", "rsync", "curl", "wget", "git", "gh", "npm", "npx", "node"]


def hung_job_cfg(cfg):
    settings = cfg.get("hung_job", {})
    defaults = {"mode": "off", "idle_minutes": 30, "external_commands": HUNG_EXTERNAL_COMMANDS}
    if (not isinstance(settings, dict) or settings.get("mode", "log") not in ("off", "log", "enforce")
            or isinstance(settings.get("idle_minutes", 30), bool)):
        warn("invalid hung_job config; disabling hung-job termination")
        return defaults
    commands = settings.get("external_commands", HUNG_EXTERNAL_COMMANDS)
    try:
        minutes = float(settings.get("idle_minutes", 30))
        if (not math.isfinite(minutes) or minutes <= 20 or not isinstance(commands, list)
                or not all(isinstance(name, str) and name and "/" not in name for name in commands)):
            raise ValueError()
    except (TypeError, ValueError):
        warn("invalid hung_job config; disabling hung-job termination")
        return defaults
    return {"mode": settings.get("mode", "log"), "idle_minutes": minutes, "external_commands": commands}


def job_project(root, cfg):
    """Resolve the configured project name, then origin, then the project folder."""
    key = job_repo_key(root)
    if key:
        for name, spec in (cfg.get("capability_probes") or {}).items():
            if isinstance(spec, dict) and key in (spec.get("repos") or []):
                return name
        seeds = cfg.get("seeds") or {}
        if key in (seeds.get("repos") or []):
            for path in seeds.get("periodic_paths", []):
                if job_repo_key(path) == key:
                    return os.path.basename(os.path.normpath(path))
        return key.replace("__", "/", 1)
    parts = os.path.normpath(root).split(os.sep)
    if "Projects" in parts:
        i = parts.index("Projects")
        if len(parts) > i + 2 and parts[i + 1] == AGENT_PROJECTS_DIR:
            return parts[i + 2]
        if len(parts) > i + 1:
            return parts[i + 1]
    return os.path.basename(os.path.normpath(root)) or "unknown"


def gate_identity(env, cfg):
    slug = gate_repo(env)
    if not slug:
        return {}
    repo = fleet_config.repo_key(slug.lower())
    identity = {"repo": repo, "project": cfg.get("project_names", {}).get(repo, slug)}
    number = env.get("HEAVY_GATE_PR", "")
    if re.fullmatch(r"[1-9][0-9]{0,9}", number):
        identity["pr"] = int(number)
    return identity


def record_outside_facts(rec, facts, say_line=True):
    """Copy the phase times and the machine facts of an outside end into the job record and print one line. Never
    raises."""
    try:
        for name in ("machine", "cpu_model", "copy_in_s"):
            if facts.get(name) not in (None, ""):
                rec[lk(name)] = facts[name]
        if isinstance(facts.get("warm"), bool):
            rec[lk("warm")] = facts["warm"]
        for name in ("seed", "resources"):
            if isinstance(facts.get(name), dict) and facts[name]:
                rec[lk(name)] = {k: v for k, v in facts[name].items() if k != "files"}
        phases = {k: round(float(v), 1) for k, v in (facts.get("phases") or {}).items()
                  if isinstance(v, (int, float)) and not isinstance(v, bool)}
        if not phases:
            return
        rec[lk("phases")] = phases
        if say_line:
            sys.stderr.write("[heavy] " + outside_plug() + " phases: %s\n" % ", ".join("%s %.1fs" % (k[:-2] if k.endswith("_s") else k, v) for k, v in phases.items()))
    except Exception:
        pass


TEST_RESULTS_LOG = os.path.join(DATA, "test-results.jsonl")
_RERUN_SEED = {}        # the facts of this call that its rerun needs (rerun.after)

def log_test_results(rec, results):
    """Append the standard per-test-file records of one attempt (router/test_results.py)."""
    if len(results) == 1 and results[0]["seconds"] is None:      # one file: the command's own run time
        results[0]["seconds"] = (rec.get("resources") or {}).get("wall_s")
    rows = test_results.records(results, job=rec.get("job"), attempt=rec.get("attempt"), host=rec.get("host"),
                                load=rec.get("host_load1"), tree=(rec.get("tree") or {}).get("id"))
    rec["test_results"] = len(rows)
    try:
        with open(TEST_RESULTS_LOG, "a") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            stream.write("".join(json.dumps(row) + "\n" for row in rows))
    except OSError as error:
        warn("test results not stored: %s" % type(error).__name__)

def log_job(rec):
    rec.update(_CALLER_IDENTITY, **agent_inplace.routed_fields(_INFRA_ATTEMPT))
    pending = _GATE_JOB.get("tree")
    if pending is not None and "tree" not in rec and rec.get("job") == _GATE_JOB.get("job"):
        rec["tree"] = pending.result(wait=5)
    results = rec.pop("_test_results", None)
    if results:
        log_test_results(rec, results)
    _REF_JOB["last_rec"] = dict(rec)                         # the proof line reads the job's last record
    _REF_JOB["last_results"] = results or []                 # the rerun hook reads the last attempt's files
    if "attempt" in rec:
        rec.setdefault("attempt_class", "success" if rec.get("exit") == 0 else "command")
        rec.setdefault("attempt_reason", "completed" if rec.get("exit") == 0 else (rec.get("warning") or "command failed"))
    if rec.get("disk_reroute") and not (rec.get("reason") or "").startswith("disk-reroute"):
        rec["reason"] = rec["disk_reroute"] + "; " + (rec.get("reason") or "")
    os.makedirs(DATA, mode=0o700, exist_ok=True)
    with open(LOG, "a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        f.write(json.dumps(rec) + "\n")
        fcntl.flock(f, fcntl.LOCK_UN)
    if rec.get("retrying"):
        return
    if rec.get("job") and not rec.get("dry"):
        attempt_terminal(rec["job"], rec.get("host"), rec)       # item 9: the caller reads the end of the attempt
    try:
        t = {"ts": rec.get("ts"), "job": rec.get("job"), "host": rec.get("host"), "kind": rec.get("kind"),
             "project": rec.get("project"), "job_id": rec.get("job_id"), "worker": rec.get("worker"),
             "class": rec.get("class"), "suite": rec.get("suite"), "preland": rec.get("preland"), "wait_s": rec.get("queued_s"), "run_s": rec.get("duration_s"),
             "sync_s": rec.get("sync_s"), "exit": rec.get("exit"), "reason": rec.get("reason") or "",   # full reason, not cut
             "busy": rec.get("busy"), "burst": rec.get("burst"), "busy_parts": rec.get("busy_parts"), "seed": rec.get("seed"),
             "disk_need_gb": rec.get("disk_need_gb"), "disk_gb": rec.get("disk_gb"),
             "cmd": (rec.get("cmd") or "")[:160], "task": rec.get("task"),
             "expected_cost": rec.get("expected_cost"), "resources": rec.get("resources"),
             "placement": rec.get("placement"), "placement_reason": rec.get("placement_reason")}
        t.update(resource_kind=rec.get("resource_kind"), reservation_cpus=rec.get("reservation_cpus"),
                 cpu_reservation_source=rec.get("cpu_reservation_source"))
        if "command_family" in rec:
            t["command_family"] = rec["command_family"]
        for key in ("workload", "test_timeout_files", "execution_timeout", "mac_disk_profile", "merge_batch",
                    # per test file outcome by host load (CIQ home_family_load)
                    "test_files", "test_failed_files", "host_load_max", "host_ncpu", "host_overload",
                    "cpu_mean", "cpu_mean_source",
                    *command_timing.JOB_TIMING_FIELDS):
            if key in rec:
                t[key] = rec[key]
        for key in map(lk, ("phases", "machine", "warm", "seed", "resources")):     # where the time of an outside run goes
            if key in rec:
                t[key] = rec[key]
        for key in ("repo", "signature_family", "signature_task_shape", "signature_size", "peak_reservation_cpus", "peak_reservation_source",
                    "peak_reservation_samples", "cpu_family_p90", "cpu_family_p90_pooled", "vitest_workers", "timing_sensitive", "tiny", "short", "short_kind",     # peak model and short lane
                    "mem_ask_gb", "mem_ask_source", "mem_ask_samples"):                                  # memory ask
            if key in rec:
                t[key] = rec[key]
        if 'signature_repo' in rec:
            t['repo'] = rec['signature_repo']  # preserve learned peak cohorts, separate from display attribution
        with open(TIMING_LOG, "a") as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            f.write(json.dumps(t) + "\n")
            fcntl.flock(f, fcntl.LOCK_UN)
    except Exception:
        pass


# Caller hosts. Each copy on a mini records the caller host that owns it (.heavy/owner_host); cleanup.py
# judges "source worktree gone" only for copies of its own host. A copy with no tag was made by the legacy caller.


def is_mac():
    """True on macOS. The Pro lane (local admission: sysctl, vm_stat, iostat, mach CPU ticks, APFS cp -c,
    /opt/homebrew) exists only on a macOS caller; on a Linux caller it is off and those calls are not made."""
    return sys.platform == "darwin"


def apply_platform(cfg):
    """On a caller host that is not macOS, the Pro lane, its copies and the local fallback are off,
    whatever the config says (the jobs go to the minis or an outside runner; an explicit --local still runs here)."""
    if is_mac():
        return cfg
    lane = dict(cfg.get("local_lane") if isinstance(cfg.get("local_lane"), dict) else {}, enabled=False)
    if isinstance(lane.get("copies"), dict):
        lane["copies"] = dict(lane["copies"], enabled=False)
    cfg["local_lane"] = lane
    cfg["local_fallback"] = False
    return cfg


def caller_name(cfg=None):
    """The name of this caller host: COMPUTE_CALLER, else the routing.json callers.hosts entry whose hostnames list
    this host's name, else LEGACY_OWNER on macOS (the laptop was the only caller) and the short host name elsewhere."""
    name = os.environ.get("COMPUTE_CALLER", "").strip()
    if name:
        return name
    host = socket.gethostname().split(".")[0].lower()
    hosts = ((cfg or {}).get("callers") or {}).get("hosts") if isinstance((cfg or {}).get("callers"), dict) else None
    for cname, entry in (hosts or {}).items():
        if isinstance(entry, dict) and host in [str(h).split(".")[0].lower() for h in entry.get("hostnames") or []]:
            return cname
    return (LEGACY_OWNER if sys.platform == "darwin" else None) or host or "unknown"


def caller_copy_argv(argv, cfg):
    if (cfg is not None and sys.platform.startswith("linux") and caller_name(cfg) == AGENT_HOME_HOST
            and home_work.caller_in_agent_slice()):
        return home_work.copy_scope_argv(argv)
    return argv


def apply_caller_overlay(cfg):
    """Merge this caller host's entry (callers.hosts.<name>) and its host exclusions into the config."""
    callers = cfg.get("callers")
    if not isinstance(callers, dict):
        return cfg
    name = caller_name(cfg)
    entry = (callers.get("hosts") or {}).get(name) if isinstance(callers.get("hosts"), dict) else None
    if isinstance(entry, dict) and isinstance(entry.get("set"), dict):
        _deep_merge(cfg, json.loads(json.dumps(entry["set"])))
    own_ip = entry.get("tailscale_ip") if isinstance(entry, dict) else None
    never = list(dict.fromkeys(cfg.get("never_use_hosts") or []))
    for mname in (entry.get("never_use_hosts_add") or []) if isinstance(entry, dict) else []:
        if mname not in never:          # hosts this caller has no access to (e.g. guest machines)
            never.append(mname)
    # A caller entry with "self_host_ok": true may send jobs to its own host over ssh
    # (the agents run as one user; the job host is another user on the same machine).
    self_ok = isinstance(entry, dict) and entry.get("self_host_ok") is True
    for mname, machine in (cfg.get("machines") or {}).items():
        if self_ok:
            break
        if mname not in never and (mname == name or (own_ip and isinstance(machine, dict) and machine.get("tailscale_ip") == own_ip)):
            never.append(mname)
    if never != list(cfg.get("never_use_hosts") or []):
        cfg["never_use_hosts"] = never
    cfg["_caller"] = name
    return cfg


def caller_ips(cfg):
    """The Tailscale IPs of the caller hosts (this host first) for the e2e services relay allow-list."""
    hosts = (cfg.get("callers") or {}).get("hosts") if isinstance(cfg.get("callers"), dict) else None
    hosts = hosts if isinstance(hosts, dict) else {}
    own = hosts.get(caller_name(cfg)) or {}
    found = [own.get("tailscale_ip") if isinstance(own, dict) else None]
    found += [entry.get("tailscale_ip") for _, entry in sorted(hosts.items()) if isinstance(entry, dict)]
    out = []
    for ip in found:
        if ip and ip not in out:
            out.append(ip)
    return out


RUNNER_SITE_MARK = "SITE = {}  # Site values embedded by push_runner."


def runner_site():
    """The site values of the remote runner, as the source line that replaces RUNNER_SITE_MARK."""
    return "SITE = " + repr(site_config.remote_subset())


def runner_source(path=None):
    with open(path or REMOTE_SCRIPT) as source:
        body = node_heap.embed_node_heap(source.read())
    with open(heavy_home.__file__) as source:
        marker = 'if "heavy_home" not in globals():'
        body = body.replace(marker, source.read() + "\n" + marker, 1)
    body = gate_admission.embed_gate_admission(copy_stage.embed_copy_stage(nested_heavy.embed_nested_heavy(body)))
    return job_scope.embed_job_scope(mirror_cache.embed_mirror_cache(command_timing.embed_command_timing(body)))


def runner_source_and_site(path=None):
    return runner_source(path), runner_site()


def runner_version():
    return hashlib.sha1("".join(runner_source_and_site()).encode()).hexdigest()[:12]


def runner_body(path=None):
    body, site = runner_source_and_site(path)
    version = hashlib.sha1((body + site).encode()).hexdigest()[:12]
    return body.replace("__VERSION__", version).replace(RUNNER_SITE_MARK, site, 1)


def runner_spec(host):
    backend = backend_for(host, load_cfg())
    hashes = {name: hashlib.sha256(text.encode("utf-8")).hexdigest()
              for name, text in json.loads(backend.runner_payload).items()}
    return {"base": backend.base, "path": backend.runner_path, "bundle": backend.runner_digest, "hashes": hashes}


@functools.lru_cache(maxsize=32)
def runner_bundle(source, pressure, copy):
    payload = json.dumps({
        "cr_remote.py": runner_body(source),
        "pressure-policy.json": pressure,
        "copy-policy.json": copy,
    }, sort_keys=True, separators=(",", ":"))
    return payload, hashlib.sha256(payload.encode("ascii")).hexdigest()


def is_live_heavy():
    return os.path.realpath(os.path.join(DATA, "heavy.py")) == HEAVY_SOURCE


def capability_cache_scope():
    if is_live_heavy():
        return "live"
    return hashlib.sha256((socket.gethostname() + "\0" + HEAVY_SOURCE).encode()).hexdigest()[:24]


INSTALL_RUNNER = r'''
import errno, fcntl, hashlib, json, os, sys, tempfile

destination, digest = sys.argv[1:]
raw = sys.stdin.buffer.read()
if hashlib.sha256(raw).hexdigest() != digest:
    raise ValueError("runner bundle digest mismatch")
files = json.loads(raw)
if files.keys() != {"cr_remote.py", "pressure-policy.json", "copy-policy.json"}:
    raise ValueError("invalid runner bundle files")
parent = os.path.dirname(destination)
os.makedirs(parent, exist_ok=True)
with tempfile.TemporaryDirectory(prefix=".install-", dir=parent) as staging:
    bundle = os.path.join(staging, "bundle")
    os.mkdir(bundle, 0o700)
    for name, content in files.items():
        with open(os.path.join(bundle, name), "wb") as stream:
            stream.write(content.encode("utf-8"))
    while True:
        try:
            if not os.path.lexists(destination):
                os.rename(bundle, destination)
                break
        except OSError as error:
            if error.errno not in (errno.EEXIST, errno.ENOTEMPTY):
                raise
        try:
            fd = os.open(destination, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                fcntl.flock(fd, fcntl.LOCK_SH)
                if not os.path.samestat(os.fstat(fd), os.stat(destination, follow_symlinks=False)):
                    continue
                for name, content in files.items():
                    member = os.open(os.path.join(destination, name), os.O_RDONLY | os.O_NOFOLLOW)
                    with os.fdopen(member, "rb") as stream:
                        if stream.read() != content.encode("utf-8"):
                            raise ValueError("installed runner bundle differs from " + digest)
                os.utime(fd)
                break
            finally:
                os.close(fd)
        except FileNotFoundError:
            if os.path.lexists(destination):
                raise
'''


# ====================== backends (pluggable) ======================
SEED_GENERATED_DIRS = [".prisma", ".cache", ".vite", ".vitest", ".tmp"]
# The seed slot of a host: at most SEED_MAX_CONCURRENT clones at a time; a job waits SEED_LOCK_WAIT_S for one,
# then copies without a seed.
SEED_MAX_CONCURRENT, SEED_LOCK_WAIT_S, SEED_STALE_LOCK_S, SEED_NICE, SEED_CLONE_BUDGET_S = 2, 600, 900, 10, 300
GIT_BUNDLE_TIMEOUT_S = 120
GIT_BUNDLE_MAX_BYTES = 300 * 1024 * 1024

GIT_INDEX_APPLY = r'''
import base64, json, os, subprocess, sys, tempfile
wt, = sys.argv[1:]
data = json.load(sys.stdin)
gitdir = os.path.join(wt, ".git")
if os.path.islink(gitdir) or not os.path.isdir(gitdir):
    raise ValueError("unsafe mirror git directory")
def git(*args, **kwargs):
    return subprocess.run(["git", "-C", wt] + list(args), check=True, capture_output=True, **kwargs)
pack = base64.b64decode(data["pack"], validate=True)
if pack:
    git("index-pack", "--stdin", input=pack)
fd, index = tempfile.mkstemp(prefix="cr-index-", dir=gitdir)
os.close(fd)
os.unlink(index)
try:
    env = dict(os.environ, GIT_INDEX_FILE=index)
    git("read-tree", "--empty", env=env)
    git("update-index", "-z", "--index-info", env=env,
        input=base64.b64decode(data["entries"], validate=True))
    os.replace(index, os.path.join(gitdir, "index"))
    st = os.lstat(gitdir)
    if os.path.islink(os.path.join(wt, ".heavy")):
        raise ValueError("unsafe sync metadata directory")
    os.makedirs(os.path.join(wt, ".heavy"), exist_ok=True)
    marker_fd, marker_tmp = tempfile.mkstemp(prefix="git-owned-", dir=os.path.join(wt, ".heavy"))
    with os.fdopen(marker_fd, "w") as stream:
        json.dump({".git": [st.st_dev, st.st_ino]}, stream)
    os.replace(marker_tmp, os.path.join(wt, ".heavy", "git-owned.json"))
finally:
    if os.path.exists(index):
        os.unlink(index)
'''

GIT_BUNDLE_APPLY = r'''
import base64, os, subprocess, sys, tempfile
wt, head, branch, ref = sys.argv[1:]
gitdir = os.path.join(wt, ".git")
if not os.path.lexists(gitdir):
    subprocess.run(["git", "init", "-q", wt], check=True, capture_output=True)
if os.path.islink(gitdir) or not os.path.isdir(gitdir):
    raise ValueError("unsafe mirror git directory")
def git(*args):
    return subprocess.run(["git", "-C", wt] + list(args), check=True, capture_output=True)
if git("rev-parse", "--show-object-format").stdout.strip() != b"sha1":
    raise ValueError("unsupported mirror object format")
if branch:
    if not branch.startswith("refs/heads/"):
        raise ValueError("invalid branch")
    git("check-ref-format", branch)
shallow = os.path.join(gitdir, "shallow")
previous = open(shallow, "rb").read() if os.path.exists(shallow) else None
try:
    if ref == "refs/heads/snapshot":
        with open(shallow, "wb") as stream:
            stream.write((previous or b"") + head.encode() + b"\n")
    with tempfile.TemporaryDirectory(prefix="cr-bundle-") as temp:
        bundle = os.path.join(temp, "head.bundle")
        with open(bundle, "wb") as stream:
            stream.write(base64.b64decode(sys.stdin.buffer.read(), validate=True))
        git("fetch", "--no-tags", bundle, ref)
    if git("rev-parse", "FETCH_HEAD").stdout.decode().strip() != head:
        raise ValueError("bundle HEAD changed")
    if branch:
        git("update-ref", branch, head)
        git("symbolic-ref", "HEAD", branch)
    else:
        git("update-ref", "--no-deref", "HEAD", head)
except Exception as error:
    if ref == "refs/heads/snapshot":
        if previous is None:
            os.unlink(shallow)
        else:
            with open(shallow, "wb") as stream:
                stream.write(previous)
    if isinstance(error, subprocess.CalledProcessError) and error.stderr:
        sys.stderr.write(error.stderr.decode("utf-8", "replace"))
        sys.exit(1)
    raise
'''


# What an SSH step raises when the host or the network fails: _startup_ssh ends in RuntimeError after its retries.
# Callers that turn a transport fault into a result (cancel, probe, cleanup) catch exactly this tuple.
SSH_FAULTS = (OSError, ValueError, RuntimeError, subprocess.SubprocessError)


class StorageReserveError(gate_paths.ReserveError):
    def __init__(self, code, message, fingerprint=None):
        super().__init__(message, fingerprint or "RuntimeError: " + message)
        self.code = code


class Backend(object):
    """Interface every backend implements. `heavy` only talks to these four methods."""
    def __init__(self, name, mcfg, cfg):
        self.name, self.m, self.cfg = name, mcfg, cfg
    def probe(self):                 # -> dict(load=[..], ncpu, mem_free_pct, running=[..]) or None if unreachable
        raise NotImplementedError
    def sync(self, root, files, wt_name, seed_sources=None):    # copy working tree files; -> seconds
        raise NotImplementedError
    def run(self, header, manifest):  # stream output, -> exit code
        raise NotImplementedError
    def emit_console(self):
        try:
            with open(self.console_path, "rb") as source:
                shutil.copyfileobj(source, sys.stdout.buffer, 1024 * 1024)
            sys.stdout.buffer.flush()
        except FileNotFoundError:
            pass

    @functools.cached_property
    def copy_policy(self):
        return copy_hygiene_policy(self.cfg)

    @functools.cached_property
    def runner_bundle(self):
        return runner_bundle(REMOTE_SCRIPT,
                             json.dumps(storage_pressure_policy(self.name, self.cfg), sort_keys=True),
                             json.dumps(self.copy_policy, sort_keys=True))

    @property
    def runner_payload(self):
        return self.runner_bundle[0]

    @property
    def runner_digest(self):
        return self.runner_bundle[1]

    @property
    def runner_path(self):
        return os.path.join(self.m.get("runtime_dir") or self.base, "runners", self.runner_digest, "cr_remote.py")

    def remote_command(self, action):
        return "CR_REMOTE_BASE=%s /usr/bin/python3 -B %s %s" % (
            shlex.quote(self.base), shlex.quote(self.runner_path), action)

    def transport_fault(self, sig, reason=None, status=None, launched=True):
        """End an attempt that has no command exit: 128+signal after a caller signal, else 255 as an infra fault.
        `status` is the finished reply, when there is one, and says how far the remote exit is known. `launched` is
        False only when the runner answered the first start without launching the job, so no lease can be live."""
        self.transport_failed = not sig
        if reason:
            self.transport_failure_reason = reason
        if status is not None:
            self.prior_exit = prior_exit_state(status)
        if not launched:
            self.prior_exit = PRIOR_NOT_STARTED
        return 128 + sig if sig else 255

    def cancel_and_confirm(self, job_id, wait_s=30.0):
        """Request cancellation and wait up to wait_s for the exit. -> how the remote exit is known ("contained" or
        "group_ended"), None when it is not."""
        command = self.remote_command("detached")
        deadline = time.monotonic() + wait_s
        while time.monotonic() < deadline:
            try:
                result = self._ssh(command, timeout=10, mux=False, lane="probe",
                                   input=json.dumps({"action": "cancel", "job": job_id, "offset": 0}))
                if result.returncode:
                    if not getattr(self, "cancel_runner_repaired", False):
                        self.cancel_runner_repaired = True
                        if self.push_runner(timeout=10):
                            continue
                    return None
                status = json.loads(result.stdout)
                if status.get("state") == "finished":
                    return prior_exit_state(status)
            except SSH_FAULTS:
                return None
            time.sleep(1)
        return None

    def pull(self, wt_name, rel, root):
        raise NotImplementedError

    def storage(self, job_id, **details):
        machine = self.cfg.get("machines", {}).get(self.name, {})
        setting = gate_storage_rule(machine)
        if details.get("action") == "reserve" and machine.get("storage_budget"):
            details["mac_disk_need_gib"] = candidate_disk_need(self.name, self.cfg, job_disk_need(self.cfg))
            if _GATE_JOB.get("mac_disk_allowance_gib") is not None:
                details["mac_disk_allowance_gib"] = details["mac_disk_need_gib"]
        if details.get("action") == "reserve" and setting:
            if self.base != setting["base_dir"]:
                raise StorageReserveError("gate_storage_wrong_disk", "gate reservation requires the internal disk")
            details["gate_min_free_gib"] = setting["min_free_gb"] + job_disk_need(self.cfg)
            _GATE_JOB.setdefault("storage_base_dirs", {})[self.name] = self.base
            queue_note("gate storage host=%s base=%s" % (self.name, self.base), {})
        request = json.dumps(dict(details, job=job_id))
        command = self.remote_command("storage")
        if details.get("action") == "reserve":
            result = self._startup_ssh(command, "storage-reserve", timeout=60, input=request)
        else:
            result = self._ssh(command, timeout=300 if details.get("action") == "maintain" else 60, input=request)
        if result.returncode:
            stderr = result.stderr if isinstance(result.stderr, str) else (result.stderr or b"").decode("utf-8", "replace")
            reserve = details.get("action") == "reserve"
            if reserve:
                diagnostic, fingerprint = gate_paths.reserve_diagnostic(stderr, details.get("wt_name"), retry_stderr)
                queue_note("storage reserve refused host=%s: %s" % (self.name, diagnostic), {})
            if "HEAVY_GATE_STORAGE_FLOOR" in stderr:
                raise RuntimeError("HEAVY_GATE_STORAGE_FLOOR")
            if reserve and "HEAVY_COPY_BUSY:" in stderr:
                raise gate_paths.ReserveError("HEAVY_COPY_BUSY: reserved name unavailable on %s" % self.name,
                                          "copy busy: " + fingerprint)
            if reserve:
                code = {
                    "fresh caller copy reservation protocol required; no copy input was written": "copy_reservation_protocol_required",
                    "the same job already has a remote runner; refusing another sync": "copy_runner_already_active",
                    "copy process guard unavailable; no copy input was written": "copy_process_guard_unavailable",
                }.get(fingerprint, "storage_runner_refused")
                last_line = stderr.rstrip().rpartition("\n")[2]
                if last_line.startswith("RuntimeError: job ownership already exists (state "):
                    code = "storage_job_already_owned"
                elif match := re.match(r"\w+Error: \[Errno ([0-9]{1,5})\]", last_line):
                    code = "storage_runner_errno_" + match[1]
                raise StorageReserveError(code, "storage acknowledgement failed on %s" % self.name,
                                          "runner refusal: " + fingerprint)
            raise RuntimeError("storage acknowledgement failed on %s" % self.name)
        if details.get("action") == "reserve":
            self.storage_job = job_id
        return json.loads(result.stdout)


MAC_FAMILY_FALLBACK_GIB = 5  # Rule R071: unknown and copy-in-heavy families.


def mac_write_allowance_default(cfg):
    cleanup = cfg.get("cleanup", {})
    if cleanup.get("mac_job_family_allowance_enabled"):
        return MAC_FAMILY_FALLBACK_GIB
    return float(cleanup.get("mac_job_write_gib", 5))


def storage_pressure_policy(name, cfg):
    machine = cfg.get("machines", {}).get(name, {})
    cleanup = cfg.get("cleanup", {})
    if not cleanup.get("host_pressure_enabled"):
        return {}
    gate = gate_cfg(cfg)
    floor = internal_disk_floor(name, cfg) * 1073741824 / 1e9
    return {"enabled": True, "floor_gb": floor,
            "copy_gb": float(machine.get("cleanup_pressure_copy_gb", 6)),
            "default_need_gb": host_disk_need(name, cfg, float(gate["default_need_gb"].get("medium", 5))),
            "min_idle_s": max(1800, float(cleanup.get("wt_min_idle_s", 1800))),
            "prerequisites": machine.get("cleanup_copy_prerequisites", {}),
            **({"storage_budget": dict(machine["storage_budget"], job_write_gib=mac_write_allowance_default(cfg))}
               if "storage_budget" in machine else {}),
            "overlay": machine.get("overlay_copies"),
            "defer_release": name in DEFER_RELEASE_HOSTS}


COPY_IN_PHASES = frozenset((
    "base_checkout_s", "overlay_mount_s", "apfs_clone_s", "transfer_s", "lock_wait_s",
    "tree_proof_s", "dependency_setup_s", "dependency_restore_s", "dependency_lock_wait_s",
))


class SSHBackend(Backend):
    def add_copy_in_phases(self, answer):
        phases = getattr(self, "copy_in_phases", None)
        if phases is None:
            phases = self.copy_in_phases = {}
        for phase, seconds in answer.items():
            if phase in COPY_IN_PHASES and type(seconds) in (int, float) and 0 <= seconds < float("inf"):
                phases[phase] = round(phases.get(phase, 0) + seconds, 3)

    def copy_in_rsync_path(self, directory, protect=False):
        path = shlex.quote(directory)
        check = f"test ! -L {path} && " if protect else ""
        return f"--rsync-path={check}mkdir -p {path} && rsync"

    def copy_in_rsync(self, command):
        started = time.monotonic()
        try:
            return run_rsync_bounded(command, text=True, idle_s=copyin_idle(self.cfg))
        finally:
            self.add_copy_in_phases({"transfer_s": time.monotonic() - started})

    def copy_argv(self, argv):
        return caller_copy_argv(argv, self.cfg)

    def refresh_job_copy_policy(self, root, remote_ref=None, facts=None):
        self.cfg.setdefault("sync", {})["copy_hygiene"] = self.copy_policy
        self.commit_git = commit_git_request(self.cfg, root, remote_ref, facts)

    def ssh_options(self):
        normal = int(self.cfg.get("ssh_connect_timeout_s", 4))
        t = str(max(normal, 15) if last_probe_pressure(self.name, self.cfg) else normal)
        return ["-F", SSH_CONFIG] + list(self.m.get("ssh_opts", [])) + [
            "-o", "BatchMode=yes", "-o", "ConnectTimeout=" + t,
            "-o", "ServerAliveInterval=5", "-o", "ServerAliveCountMax=3"]

    def ssh_base(self, mux=True):
        settings = self.cfg.get("ssh_transport", {})
        return [sys.executable, os.path.join(os.path.dirname(os.path.realpath(__file__)), "ssh_transport.py"),
                self.host, json.dumps(self.ssh_options()), json.dumps(settings), "--"]

    @property
    def host(self):
        h = self.m.get("ssh_host", self.name)
        if h in self.cfg.get("never_use_hosts", []):
            raise SystemExit("[heavy] refusing to use host %s" % h)
        return h

    @property
    def base(self):
        return self.m.get("base_dir", "compute-router.noindex")

    def _ssh(self, remote_cmd, timeout=20, mux=True, lane=None, **kw):
        if lane == "probe" and (not mux or self.name == LEGACY_OWNER):
            command = [ssh_transport.SSH, "-o", "ControlMaster=no", "-o", "ControlPath=none"] + self.ssh_options()
        elif lane == "probe":
            command = self.ssh_base(mux=mux)
            settings = json.loads(command[4])
            command[4] = json.dumps(dict(settings, lane=lane, operation_timeout_s=max(.1, timeout - 1),
                                         max_sessions=int(settings.get('lane_max_sessions', 4))))
        else:
            settings = self.cfg.get("ssh_transport", {})
            if lane:
                settings = dict(settings, lane=lane, max_sessions=int(settings.get("lane_max_sessions", 4)))
            return ssh_transport.capture(self.host, self.ssh_options(), settings, remote_cmd, run_capture, timeout, **kw)
        return run_capture(command + [self.host, remote_cmd], timeout=timeout, text=True, **kw)

    def _startup_ssh(self, remote_cmd, operation, timeout, **kw):
        started = time.monotonic()
        deadline = started + timeout
        preauth = False
        attempts = len(SSH_PREAUTH_BACKOFF_S) + 1
        for attempt in range(1, attempts + 1):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                lane = "probe" if self.name == LEGACY_OWNER and operation in (
                    "prepare-runner", "host-pressure-watch", "storage-reserve") else None
                if lane:
                    kw["lane"] = lane
                result = self._ssh(remote_cmd, timeout=min(timeout / 3, remaining), mux=attempt == 1, **kw)
            except subprocess.TimeoutExpired:
                reason, transient, preauth = "timeout", True, False
                code = "ssh_timeout"
            else:
                if result.returncode == 0:
                    if attempt > 1:
                        queue_note("ssh startup recovered host=%s operation=%s attempts=%d" %
                                   (self.name, operation, attempt), {})
                    return result
                reason = "ssh exit %d" % result.returncode
                code = "ssh_exit_%d" % result.returncode
                stderr = result.stderr if isinstance(result.stderr, str) else (result.stderr or b"").decode("utf-8", "replace")
                if operation == "storage-reserve":
                    if result.returncode == 1 or "HEAVY_GATE_STORAGE_FLOOR" in stderr:
                        return result
                    reason += ": " + retry_stderr(stderr)
                preauth = result.returncode == 255 and _ssh_preauth_refused(stderr)
                transient = result.returncode == 255 and (_disk_transient_ssh_error(stderr) or preauth)
                if preauth:
                    reason += " (refused before auth)"
                    code = "ssh_preauth_refused"
            remaining = deadline - time.monotonic()
            if not transient or attempt == attempts or remaining <= 0:
                break
            if preauth:
                delay = min(SSH_PREAUTH_BACKOFF_S[attempt - 1] + random.uniform(0, 1), remaining)
            else:
                delay = min(0.5 * attempt, remaining)
            queue_note("ssh startup retry host=%s operation=%s attempt=%d/%d reason=%s backoff=%.1fs" %
                       (self.name, operation, attempt + 1, attempts, reason, delay), {})
            time.sleep(delay)
        message = "%s on %s failed after %d attempts in %.1fs (budget %.1fs): %s" % (
            operation, self.name, attempt, time.monotonic() - started, timeout, reason)
        queue_note("ssh startup failed host=%s operation=%s: %s" % (self.name, operation, message), {})
        if operation == "storage-reserve":
            raise StorageReserveError(code, message, "ssh startup: " + reason)
        raise RuntimeError(message)

    def push_runner(self, timeout=30):
        command = shlex.join(["/usr/bin/python3", "-B", "-c", INSTALL_RUNNER,
                              os.path.dirname(self.runner_path), self.runner_digest])
        return self._startup_ssh(command, "prepare-runner", timeout=timeout, input=self.runner_payload).returncode == 0

    def start_pressure_watch(self, timeout=20):
        command = "/usr/bin/nice -n 10 env %s </dev/null >/dev/null 2>&1 &" % self.remote_command("pressure-watch --activate")
        return self._startup_ssh(command, "host-pressure-watch", timeout=timeout).returncode == 0

    def probe(self, _retry=True, deadline=None):
        deadline = time.monotonic() + 20 if deadline is None else deadline
        for attempt in range(2):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            try:
                ds = machine_docker_start(self.name, self.cfg)
                prefix = ("CR_DOCKER_START=%s " % shlex.quote(" ".join(shlex.quote(x) for x in ds))) if ds else ""
                caps = capability_probes(self.cfg, host_roles=self.m.get("roles", ()))
                if caps:
                    request = {"scope": capability_cache_scope(), "probes": {k: v["cmd"] for k, v in caps.items()}}
                    prefix += "CR_CAP_PROBES=%s " % shlex.quote(json.dumps(request))
                use_mux = attempt == 0 and not ssh_transport.is_open(self.host, self.ssh_options(), "probe")
                r = self._ssh("%s%s 2>/dev/null || echo '{\"runner\":\"none\"}'" % (prefix, self.remote_command("probe")),
                              timeout=min(remaining, 6.0), mux=use_mux, lane="probe")
            except (OSError, subprocess.SubprocessError):
                if attempt == 0 and time.monotonic() < deadline:
                    continue
                return None
            if r.returncode == 0:
                break
            if r.returncode != 255 or attempt:
                return None
        try:
            p = json.loads(r.stdout.strip().splitlines()[-1])
        except Exception:
            return None
        if (p.get("runner") != runner_version() or
                p.get("storage_pressure_policy", {}) != storage_pressure_policy(self.name, self.cfg) or
                (copy_policy_supported() and p.get("copy_hygiene_policy") != self.copy_policy)):
            try:
                remaining = deadline - time.monotonic()
                if _retry and remaining > 0 and self.push_runner(timeout=remaining):
                    return self.probe(_retry=False, deadline=deadline)
            except SSH_FAULTS:
                return None
            return None
        if (is_live_heavy() and storage_pressure_policy(self.name, self.cfg).get("enabled")
                and not p.get("pressure_watch")):
            remaining = deadline - time.monotonic()
            if remaining > 0:
                try:
                    self.start_pressure_watch(timeout=remaining)
                except SSH_FAULTS:
                    pass
        p["cpu_ps"] = p.get("cpu_busy")
        p["cpu_busy"] = p.get("cpu_now")
        return p

    def seed(self, wt_name, sources, files, root):
        """New copy (or extra same-worktree copy) only: APFS-clone (cp -cR) the most recently used copy on this mini
        whose .heavy/source is a worktree of the same repo, then drop every file of the clone that is not in this
        job's file list (node_modules kept: the runner checks its .heavy-hash). -> dict or None (not seeded)."""
        lock_wait_s = SEED_LOCK_WAIT_S
        hdr = json.dumps({"sources": sorted(set(sources)), "root": root, "owner_host": caller_name(self.cfg), "job_id": getattr(self, "storage_job", None), "max_conc": SEED_MAX_CONCURRENT,
                          "stale_s": SEED_STALE_LOCK_S, "lock_wait_s": lock_wait_s, "nice": SEED_NICE,
                          "generated_dirs": SEED_GENERATED_DIRS}).encode()
        man = b"\0".join(x.encode("utf-8", "surrogateescape") for x in files)
        say("seeding on %s (waits <= %ds for a seed slot)" % (self.name, lock_wait_s))
        command = shlex.join(["/usr/bin/python3", "-B", "-c", SEED_PY, self.base, wt_name, self.runner_path])
        r = run_capture(self.ssh_base() + [self.host, command],
            input=hdr + b"\n" + man, timeout=lock_wait_s + SEED_CLONE_BUDGET_S)
        try:
            out = json.loads(r.stdout.decode("utf-8", "replace").strip().splitlines()[-1])
        except Exception:
            raise RuntimeError("seed: no result (ssh exit %d): %s" % (r.returncode, r.stderr.decode("utf-8", "replace").strip()[-300:]))
        return out if out.get("seeded") else None

    def sync_git(self, root, dest):
        if not os.path.lexists(os.path.join(root, ".git")):
            return
        try:
            env = dict(os.environ, GIT_OPTIONAL_LOCKS="0")
            def git(*args, **kwargs):
                return subprocess.run(self.copy_argv(["git", "-C", root] + list(args)), env=env,
                                      capture_output=True, check=True, timeout=GIT_BUNDLE_TIMEOUT_S, **kwargs)
            head = git("rev-parse", "--verify", "HEAD").stdout.decode().strip()
            if len(head) != 40:
                raise ValueError("unsupported Git object format")
            branch_result = subprocess.run(["git", "-C", root, "symbolic-ref", "-q", "HEAD"],
                                           env=env, capture_output=True)
            if branch_result.returncode not in (0, 1):
                raise ValueError("cannot read source branch")
            branch = branch_result.stdout.decode().strip() if branch_result.returncode == 0 else None
            quoted = shlex.quote(dest)
            query = self._ssh("if [ -e %s/.git ] || [ -L %s/.git ]; then git -C %s rev-parse --show-object-format || exit; git -C %s rev-parse --verify HEAD 2>/dev/null || :; fi" % (quoted, quoted, quoted, quoted), timeout=20)
            if query.returncode:
                raise RuntimeError("mirror query failed: " + query.stderr)
            lines = query.stdout.splitlines()
            if lines and lines[0] != "sha1":
                raise ValueError("unsupported mirror object format")
            old = lines[1] if len(lines) > 1 else None
            if old == head:
                return self.sync_git_index(root, dest, head, git)
            ancestor = bool(old and re.fullmatch(r"[0-9a-f]{40}", old) and
                            subprocess.run(["git", "-C", root, "merge-base", "--is-ancestor", old, head],
                                           env=env, capture_output=True).returncode == 0)
            with tempfile.TemporaryDirectory(prefix="cr-git-") as temp:
                for incremental in ([True, False] if ancestor else [False]):
                    bundle = os.path.join(temp, "incremental.bundle" if incremental else "snapshot.bundle")
                    if incremental:
                        git("bundle", "create", bundle, "HEAD", "^" + old)
                        ref = "HEAD"
                    else:
                        shallow = os.path.join(temp, "shallow.git")
                        # never inherit GIT_DIR & co: with them set, the depth-1 fetch writes .git/shallow into the SOURCE repo
                        common = subprocess.run(["git", "-C", root, "rev-parse", "--path-format=absolute", "--git-common-dir"],
                                                env=env, capture_output=True).stdout.decode().strip()
                        source_shallow = os.path.join(common, "shallow") if common else None
                        had_shallow = bool(source_shallow and os.path.exists(source_shallow))
                        temp_env = dict({k: v for k, v in os.environ.items() if k not in ("GIT_DIR", "GIT_WORK_TREE", "GIT_COMMON_DIR", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY", "GIT_ALTERNATE_OBJECT_DIRECTORIES", "GIT_NAMESPACE", "GIT_SHALLOW_FILE", "GIT_PREFIX")}, GIT_OPTIONAL_LOCKS="0")
                        opts = dict(env=temp_env, capture_output=True, check=True, timeout=GIT_BUNDLE_TIMEOUT_S)
                        subprocess.run(["git", "init", "--bare", "-q", shallow], **opts)
                        subprocess.run(self.copy_argv(["git", "--git-dir=" + shallow, "fetch", "-q", "--depth=1", "--no-tags", root, head]), **opts)
                        subprocess.run(["git", "--git-dir=" + shallow, "update-ref", "refs/heads/snapshot", "FETCH_HEAD"], **opts)
                        subprocess.run(self.copy_argv(["git", "--git-dir=" + shallow, "bundle", "create", bundle, "refs/heads/snapshot"]), **opts)
                        if source_shallow and not had_shallow and os.path.exists(source_shallow):
                            os.unlink(source_shallow)   # guard: a snapshot must never make the source repo shallow
                            sys.stderr.write("[heavy] WARNING: removed a shallow marker the snapshot wrote into %s\n" % common)
                        ref = "refs/heads/snapshot"
                    listed = subprocess.run(["git", "bundle", "list-heads", bundle], env=env, capture_output=True, check=True, timeout=GIT_BUNDLE_TIMEOUT_S).stdout.decode().splitlines()
                    if not any(line.split() == [head, ref] for line in listed):
                        raise ValueError("source HEAD changed during bundle creation")
                    if os.path.getsize(bundle) > GIT_BUNDLE_MAX_BYTES:
                        raise ValueError("bundle exceeds %d bytes" % GIT_BUNDLE_MAX_BYTES)
                    with open(bundle, "rb") as stream:
                        payload = base64.b64encode(stream.read()).decode("ascii")
                    command = "/usr/bin/python3 -c %s %s %s %s %s" % tuple(map(shlex.quote, (GIT_BUNDLE_APPLY, dest, head, branch or "", ref)))
                    try:
                        result = self._ssh(command, timeout=300, input=payload)
                        if result.returncode:
                            raise RuntimeError("bundle fetch failed: " + result.stderr)
                    except (OSError, subprocess.SubprocessError, RuntimeError):
                        if incremental:
                            del payload
                            continue
                        raise
                    break
            return self.sync_git_index(root, dest, head, git)
        except (OSError, ValueError, subprocess.SubprocessError, RuntimeError) as error:
            detail = getattr(error, "stderr", None) or str(error) or type(error).__name__
            if isinstance(detail, bytes):
                detail = detail.decode("utf-8", "replace")
            detail = " ".join(detail.split())[-400:]
            warn("git metadata sync skipped on %s: %s" % (self.name, detail))

    def stage_pinned_git(self, root, wt_name, head, comparison_refs=None, *, job_history=None):
        """Stage private Git history, including HEAD objects when a comparison has no seed."""
        from git_seed_common import pinned_history, shallow_job_history

        seed = getattr(self, "last_git_seed", None) or {}
        borrowed = seed.get("hit") and seed.get("commit") == head[:12]
        if job_history is None and not borrowed and not comparison_refs:
            raise RuntimeError("pinned Git state needs a verified host mirror")
        env = git_copy_env()
        def git(*args, timeout=120, check=True, **kwargs):
            return subprocess.run(self.copy_argv(["git", "-C", root, *args]), env=env,
                                  check=check, capture_output=True, timeout=timeout, **kwargs)

        try:
            if job_history is None:
                history, objects = pinned_history(
                    head, git, comparison_refs, borrowed_head=borrowed,
                    never_sync=(self.cfg.get("sync") or {}).get("never_sync_globs", ()))
                request = dict(commit=head, pinned=True, **history)
                if borrowed:
                    request["mirror"] = seed["mirror"] + ".git"
                pack_name = "git-history.pack"
            else:
                base, job = job_history
                history, objects = shallow_job_history(
                    head, base, git, borrowed, (self.cfg.get("sync") or {}).get("never_sync_globs", []))
                request = dict(commit=head, job_history=dict(base=base, pack=bool(objects), **history))
                if borrowed:
                    request["mirror"] = seed["mirror"] + ".git"
                if not objects:
                    say("Git copy history: 0 pack bytes (seeded HEAD and base)")
                    return request
                pack_name = "git-history-%s.pack" % job
            with tempfile.TemporaryDirectory(prefix="cr-pinned-git-") as temp:
                pack = os.path.join(temp, pack_name)
                with open(pack, "wb") as stream:
                    subprocess.run(self.copy_argv(["git", "-C", root, "pack-objects", "-q", "--stdout"]),
                                   env=env, check=True, timeout=300, stdout=stream, stderr=subprocess.PIPE,
                                   input=b"\n".join(objects) + b"\n")
                pack_bytes = os.path.getsize(pack)
                if pack_bytes > GIT_BUNDLE_MAX_BYTES:
                    raise ValueError("pinned history pack exceeds %d bytes" % GIT_BUNDLE_MAX_BYTES)
                self.ship_git_history(pack, wt_name, pack_bytes)
                if job_history is not None:
                    say("Git copy history: %d pack bytes" % pack_bytes)
        except SlotWaitTimeout:
            raise
        except (OSError, ValueError, subprocess.SubprocessError, RuntimeError) as error:
            if not comparison_refs and isinstance(error, RuntimeError):
                raise
            detail = getattr(error, "stderr", None) or str(error)
            if isinstance(detail, bytes):
                detail = detail.decode("utf-8", "replace")
            if comparison_refs:
                names = ", ".join(name.removeprefix("refs/remotes/") for name in comparison_refs)
                raise RemoteRefRefused("git_base_unavailable",
                                       "%s: %s" % (names, " ".join(detail.split())[-300:])) from error
            raise RuntimeError("could not stage pinned Git history: " + detail[-300:]) from error
        return request

    def ship_git_history(self, pack, wt_name, pack_bytes):
        directory = "%s/wt/%s/.heavy" % (self.base, wt_name)
        ssh_e = " ".join(shlex.quote(arg) for arg in self.ssh_base())
        cmd = [RSYNC, "-W", "--info=progress2", "--timeout=" + str(rsync_io_timeout(self.cfg)),
               self.copy_in_rsync_path(directory, protect=True),
               "-e", ssh_e, pack, remote_spec(self.host, directory + "/")]
        cmd = self.copy_argv(cmd)
        seeds = seeds_cfg(self.cfg)
        pack_mb = pack_bytes / 1e6
        needs_slot = pack_mb > seeds["slot_free_mb"]
        slot = sync_slot(self.name, self.cfg, max_wait=seeds["pack_slot_wait_s"]) if needs_slot else nullcontext()
        slot_started = time.monotonic()
        with slot:
            started = time.monotonic()
            if needs_slot:
                self.add_copy_in_phases({"lock_wait_s": started - slot_started})
            result = self.copy_in_rsync(cmd)
            if result.returncode:
                raise RuntimeError("pinned Git history transfer failed (%d): %s" %
                                   (result.returncode, result.stderr.strip()[-300:]))
            record_copy_in(self.name, max(0.1, time.monotonic() - started), pack_mb,
                           adaptive_total_cap(self.cfg.get("sync") or {}, note=False))

    def sync_git_index(self, root, dest, head, git):
        entries = git("ls-files", "--stage", "-z").stdout
        objects = set()
        for entry in entries.split(b"\0"):
            if entry:
                metadata, _ = entry.split(b"\t", 1)
                mode, oid, _ = metadata.split(b" ")
                if mode != b"160000" and oid.strip(b"0"):
                    objects.add(oid)
        pack = git("pack-objects", "--stdout", input=b"\n".join(sorted(objects)) + b"\n").stdout if objects else b""
        if len(pack) > GIT_BUNDLE_MAX_BYTES:
            raise ValueError("index pack exceeds %d bytes" % GIT_BUNDLE_MAX_BYTES)
        if git("rev-parse", "--verify", "HEAD").stdout.decode().strip() != head or git("ls-files", "--stage", "-z").stdout != entries:
            raise ValueError("source index or HEAD changed during sync")
        payload = json.dumps({"entries": base64.b64encode(entries).decode("ascii"),
                              "pack": base64.b64encode(pack).decode("ascii")})
        command = "/usr/bin/python3 -c %s %s" % (shlex.quote(GIT_INDEX_APPLY), shlex.quote(dest))
        result = self._ssh(command, timeout=300, input=payload)
        if result.returncode:
            raise RuntimeError("index sync failed: " + result.stderr)
        return True

    def uses_cheap_seed(self, wt_name):
        return (self.name == AGENT_HOME_HOST and job_queue_lane(_GATE_JOB) == "work"
                and not (_GATE_JOB.get("overlay") or {}).get("shared_lower")
                and bool(re.fullmatch(r"ovl-[0-9]{14}-[0-9a-f]{4}", wt_name or "")))

    def record_cheap_seed(self, info, answer):
        record = answer.get("cheap_worktree")
        if (not isinstance(record, dict) or record.get("state") not in ("ready", "refused")
                or record["state"] == "refused" and record.get("exit") not in (1, 3, 4, 5, 7, 8)):
            raise RemoteRefRefused("cheap_worktree_unconfirmed", "%s gave no cheap-worktree checkout result" % self.name)
        info["cheap_worktree"] = record
        if record["state"] == "refused":
            warn("cheap-worktree on %s refused the checkout (exit %s). Used the existing seed." %
                 (self.name, record.get("exit")))

    def git_seed(self, root, files, wt_name):
        """Seed the runner's Git mirror and record the files still needed by rsync.
        Return seed info on a hit or None to use the full copy-in path."""
        self.git_delta = None
        self.last_git_seed = None
        cfg = seeds_cfg(self.cfg)
        ref_git = bool(getattr(self, "commit_git", None)) or (bool(getattr(self, "git_state_requested", False)) and bool((_REF_JOB.get("facts") or {}).get("ref")))
        if not cfg["enabled"] or os.environ.get("HEAVY_SEED") == "0" or os.environ.get("HEAVY_NO_SEED"):
            return None
        cheap = self.uses_cheap_seed(wt_name)
        info, t0 = {"hit": False}, time.time()
        overlay = _GATE_JOB.get("overlay") if str(wt_name or "").startswith("ovl-") else None
        try:
            env = git_copy_env()
            marker = seed_marker(root)                   # non-git snapshot folder that names its source worktree
            src = marker["worktree"] if marker else root
            def git(*args, **kw):
                command = ["git", "-C", src, *args]
                if args[:2] == ("hash-object", "--stdin-paths"):
                    command = self.copy_argv(command)
                return subprocess.run(command, env=env, capture_output=True, check=True,
                                      timeout=kw.pop("timeout", 120), **kw)
            if not cheap:
                key = mirror_key(project_git.remote_url(src, scrubbed=True), src)
                info["mirror"] = key
                if cfg["repos"] is not None and key not in cfg["repos"] and not (ref_git or overlay or _GATE_JOB.get("git_bases")):
                    info["reason"] = "repo not enabled"
                    return None
            sha = git("rev-parse", "--verify", (getattr(self, "commit_git", None) or {}).get("commit") or (marker or {}).get("commit") or "HEAD").stdout.decode().strip()
            if not re.fullmatch(r"[0-9a-f]{40}", sha):
                raise ValueError("unsupported object format")
            if cheap:
                key = remote_ref_mirror_key(src, sha, scrubbed=True)
                info["mirror"] = key
            info["commit"] = sha[:12]
            paths, remove, deleted, delta = seed_delta(root, files, git, marker, sha, (self.cfg.get("sync") or {}).get("never_sync_globs", ()))
            if marker:
                info["snapshot"] = os.path.basename(os.path.normpath(src))
            delta_mb = 0.0
            for f in delta:
                try:
                    delta_mb += os.lstat(os.path.join(root, f)).st_size / 1e6
                except OSError:
                    pass
            base = {"key": key, "sha": sha, "job": "%s-%d" % (_GATE_JOB.get("job") or "job", os.getpid()), "lock_wait_s": cfg["lock_wait_s"], "copy_policy_protocol": 1, "commit_git": bool(getattr(self, "commit_git", None))}
            steps = info["steps"] = {}
            def call(request, timeout):
                t_call = time.time()
                r = self._ssh(self.remote_command("git-seed"), timeout=timeout, input=json.dumps(dict(base, **request)))
                check_seed_reply(r, request["action"], _ssh_banner_timeout)
                answer = json.loads(r.stdout.strip().splitlines()[-1])
                steps[request["action"]] = round(time.time() - t_call, 1)
                if answer.get("lock_wait_s"):
                    steps[request["action"] + "_lock"] = answer["lock_wait_s"]
                phases = answer.get("copy_in_phases")
                if isinstance(phases, dict):
                    self.add_copy_in_phases(phases)
                return answer
            ensured = call({"action": "ensure"}, 120)
            mode = "present"
            if ensured.get("status") != "present":
                # the commit plus every tree and blob of ITS tree (not the history): the mirror is shallow-grafted
                root_tree = git("rev-parse", "--verify", sha + "^{tree}").stdout.decode().strip()
                objects = [sha, root_tree] + sorted({entry.split(b" ")[2].split(b"\t")[0].decode("ascii") for entry in
                                                     git("ls-tree", "-r", "-t", "-z", sha, timeout=300).stdout.split(b"\0") if entry and b"\t" in entry and not entry.startswith(b"160000 ")})
                ensured = call({"action": "ensure", "objects": objects, "sources": seed_sources_for(root)}, cfg["ensure_timeout_s"])
                missing = ensured.get("missing") or []
                info["imported_from"] = ensured.get("imported_from")
                mode = "pack"
                if missing:
                    t_pack = time.time()
                    with tempfile.NamedTemporaryFile(prefix="cr-seed-", suffix=".pack", delete=False) as handle:
                        pack_path = handle.name
                    try:
                        with open(pack_path, "wb") as stream:
                            subprocess.run(self.copy_argv(["git", "-C", src, "pack-objects", "-q", "--stdout"]), env=env, check=True, timeout=cfg["pack_timeout_s"],
                                           input=("\n".join(missing) + "\n").encode(), stdout=stream, stderr=subprocess.PIPE)
                        pack_mb = os.path.getsize(pack_path) / 1e6
                        info["pack_mb"] = round(pack_mb, 1)
                        info["pack_objects"] = len(missing)
                        if pack_mb > cfg["max_pack_mb"]:
                            raise ValueError("pack %.0f MB exceeds seeds.max_pack_mb %s" % (pack_mb, cfg["max_pack_mb"]))
                        remote_pack = "%s/mirrors/incoming/%s.pack" % (self.base, base["job"])
                        ssh_e = " ".join(shlex.quote(x) for x in self.ssh_base())
                        cmd = [RSYNC, "-W", "--info=progress2", "--timeout=" + str(rsync_io_timeout(self.cfg)), "-e", ssh_e,
                               self.copy_in_rsync_path(self.base + "/mirrors/incoming"), pack_path,
                               remote_spec(self.host, remote_pack)]
                        cmd = self.copy_argv(cmd)
                        if pack_mb > cfg["slot_free_mb"]:
                            say("git seed: shipping %.0f MB of objects to %s (copy-in slot)" % (pack_mb, self.name))
                            slot_started = time.monotonic()
                            with sync_slot(self.name, self.cfg, max_wait=cfg["pack_slot_wait_s"]):
                                self.add_copy_in_phases({"lock_wait_s": time.monotonic() - slot_started})
                                r = self.copy_in_rsync(cmd)
                        else:
                            r = self.copy_in_rsync(cmd)
                        if r.returncode:
                            raise RuntimeError("pack transfer failed (%d): %s" % (r.returncode, r.stderr.strip()[-300:]))
                        steps["pack_transfer"] = round(time.time() - t_pack, 1)
                        record_copy_in(self.name, max(0.1, time.time() - t_pack), pack_mb, adaptive_total_cap(self.cfg.get("sync") or {}, note=False))
                    finally:
                        try:
                            os.unlink(pack_path)
                        except OSError:
                            pass
                else:
                    mode = "import"
                call({"action": "ingest", "pack": base["job"] + ".pack", "objects": objects}, cfg["ensure_timeout_s"])
            if wt_name is None:                        # heavy mirrors: pre-fill only
                info.update(hit=True, mode=mode, seed_s=round(time.time() - t0, 1))
                return info
            request = {"action": "checkout", "wt_name": wt_name, "remove": remove, "deleted": sorted(deleted), "paths": paths}
            if overlay:
                request["overlay"] = overlay
            if cheap:
                request["cheap_worktree"] = True
            checked = call(request, cfg["checkout_timeout_s"])
            if cheap:
                self.record_cheap_seed(info, checked)
            if ((overlay or {}).get("shared_lower")
                and not (isinstance(checked.get("overlay"), dict) and checked["overlay"].get("shared_lower"))):
                raise RemoteRefRefused("shared_lower_unconfirmed", "%s gave no shared lower checkout result" % self.name)
            if overlay:
                info["overlay"] = checked.get("overlay_error") or checked.get("overlay") or "not mounted"
            info.update(hit=True, mode=mode, checkout=checked.get("mode"), checkout_changed=checked.get("changed"),
                        delta_files=len(delta), delta_mb=round(delta_mb, 2), deleted=len(deleted), seed_s=round(time.time() - t0, 1))
            self.git_delta = delta
            say("git seed hit on %s: %s@%s (%s, checkout %s%s), delta %d files %.1f MB in %.1fs" % (
                self.name, key, sha[:12], mode, checked.get("mode"), (" %d changed" % checked["changed"]) if checked.get("changed") is not None else "",
                len(delta), delta_mb, time.time() - t0))
            return info
        except Exception as error:
            if isinstance(error, CopySeedConnectTimeout) or isinstance(error, RemoteRefRefused) and not isinstance(error, NeverSyncRefused):
                raise
            detail = seed_marker_problem(root) or getattr(error, "stderr", None) or str(error) or type(error).__name__
            if isinstance(detail, bytes):
                detail = detail.decode("utf-8", "replace")
            info.update(reason=" ".join(str(detail).split())[-300:], seed_s=round(time.time() - t0, 1))
            if cheap or (overlay or {}).get("shared_lower"):
                reason = "cheap_worktree_seed_failed" if cheap else "shared_lower_failed"
                raise RemoteRefRefused(reason, info["reason"]) from error
            if isinstance(error, NeverSyncRefused):
                info["policy_refusal"] = (error.reason, error.detail)
            warn("git seed skipped on %s: %s" % (self.name, info["reason"]))
            return None
        finally:
            self.last_git_seed = info

    def remote_ref_copy_in(self, root, wt_name, rr, sources=None):
        """--remote-ref: the copy-in of a commit with no tree on the caller. The mirror step of
        git_seed (ensure, a pack of the missing objects from the caller's object store, ingest), then a full checkout
        of the commit into wt/<wt_name> with no delta. The mini answers with the tree id of the files that it checked
        out (cr_remote.py rr_checkout_tree); heavy compares it with <commit>^{tree}. Then the inputs go by stdin to
        `cr_remote.py remote-ref-inputs`, which writes them and checks their SHA-256 in the tree.
        -> seconds. RuntimeError for a transport failure (the copy-in retry), RemoteRefRefused to end the job (75).
        No path falls back to an rsync of the caller's work tree."""
        t0 = time.time()
        info = self.last_git_seed = {"hit": False, "remote_ref": True, "commit": rr["commit"][:12]}
        self.git_delta = []
        cfg = seeds_cfg(self.cfg)
        if not cfg["enabled"]:
            raise RemoteRefRefused("mirror_off", "seeds.enabled is false in the routing config; the minis' Git mirrors are off")
        env = dict(os.environ, GIT_OPTIONAL_LOCKS="0")

        def git(*args, **kw):
            return subprocess.run(self.copy_argv(["git", "-C", root] + list(args)), env=env, capture_output=True, check=True,
                                  timeout=kw.pop("timeout", 120), **kw)
        key = remote_ref_mirror_key(root, rr["commit"])
        info["mirror"] = key
        overlay = _GATE_JOB.get("overlay") if str(wt_name or "").startswith("ovl-") else None
        sha = rr["commit"]
        cheap = self.uses_cheap_seed(wt_name)
        base = {"key": key, "sha": sha, "job": "%s-%d" % (_GATE_JOB.get("job") or "job", os.getpid()), "lock_wait_s": cfg["lock_wait_s"], "copy_policy_protocol": 1, "commit_git": bool(getattr(self, "commit_git", None))}
        steps = info["steps"] = {}

        def call(command, request, timeout):
            t_call = time.time()
            r = self._ssh(self.remote_command(command), timeout=timeout,
                          input=json.dumps(dict(base, **request)))
            if r.returncode:
                detail = "remote-ref %s failed (ssh %d): %s" % (request.get("action") or command, r.returncode, " ".join(r.stderr.split())[-300:])
                if r.returncode != 255:
                    if request.get("cheap_worktree"):
                        raise RemoteRefRefused("cheap_worktree_seed_failed", detail)
                    if (request.get("overlay") or {}).get("shared_lower"):
                        raise RemoteRefRefused("shared_lower_failed", detail)
                raise RuntimeError(detail)
            try:
                answer = json.loads(r.stdout.strip().splitlines()[-1])
            except (ValueError, IndexError):
                raise RuntimeError("remote-ref %s: no answer from %s" % (request.get("action") or command, self.name))
            steps[request.get("action") or command] = round(time.time() - t_call, 1)
            phases = answer.get("copy_in_phases")
            if isinstance(phases, dict):
                self.add_copy_in_phases(phases)
            return answer
        mode = "present"
        ensured = call("git-seed", {"action": "ensure"}, 120)
        if ensured.get("status") != "present":
            try:
                objects = [sha, rr["tree"]] + sorted({entry.split(b" ")[2].split(b"\t")[0].decode("ascii") for entry in
                                                     git("ls-tree", "-r", "-t", "-z", sha, timeout=300).stdout.split(b"\0")
                                                     if entry and b"\t" in entry and not entry.startswith(b"160000 ")})
            except (OSError, subprocess.SubprocessError) as error:
                raise RemoteRefRefused("object_unavailable", "git ls-tree %s failed in the caller's object store (%s)" % (sha[:12], type(error).__name__))
            ensured = call("git-seed", {"action": "ensure", "objects": objects,
                                        "sources": list(sources or [])}, cfg["ensure_timeout_s"])
            missing = ensured.get("missing") or []
            mode = "pack" if missing else "import"
            if missing:
                t_pack = time.time()
                with tempfile.NamedTemporaryFile(prefix="cr-rr-", suffix=".pack", delete=False) as handle:
                    pack_path = handle.name
                try:
                    try:
                        with open(pack_path, "wb") as stream:
                            subprocess.run(self.copy_argv(["git", "-C", root, "pack-objects", "-q", "--stdout"]), env=env, check=True, timeout=cfg["pack_timeout_s"],
                                           input=("\n".join(missing) + "\n").encode(), stdout=stream, stderr=subprocess.PIPE)
                    except subprocess.CalledProcessError as error:
                        raise RemoteRefRefused("object_unavailable", "git pack-objects failed: %d objects of %s, some not in the caller's object store (%s)"
                                               % (len(missing), sha[:12], " ".join((error.stderr or b"").decode("utf-8", "replace").split())[-200:]))
                    except (OSError, subprocess.SubprocessError) as error:
                        raise RemoteRefRefused("object_unavailable", "git pack-objects failed (%s)" % type(error).__name__)
                    pack_mb = os.path.getsize(pack_path) / 1e6
                    info.update(pack_mb=round(pack_mb, 1), pack_objects=len(missing))
                    if pack_mb > cfg["max_pack_mb"]:
                        raise RemoteRefRefused("pack_too_large", "pack %.0f MB exceeds seeds.max_pack_mb %s" % (pack_mb, cfg["max_pack_mb"]))
                    ssh_e = " ".join(shlex.quote(x) for x in self.ssh_base())
                    cmd = [RSYNC, "-W", "--info=progress2", "--timeout=" + str(rsync_io_timeout(self.cfg)), "-e", ssh_e,
                           self.copy_in_rsync_path(self.base + "/mirrors/incoming"), pack_path,
                           remote_spec(self.host, "%s/mirrors/incoming/%s.pack" % (self.base, base["job"]))]
                    cmd = self.copy_argv(cmd)
                    if pack_mb > cfg["slot_free_mb"]:
                        say("remote-ref: shipping %.0f MB of objects to %s (copy-in slot)" % (pack_mb, self.name))
                        slot_started = time.monotonic()
                        with sync_slot(self.name, self.cfg, max_wait=cfg["pack_slot_wait_s"]):
                            self.add_copy_in_phases({"lock_wait_s": time.monotonic() - slot_started})
                            r = self.copy_in_rsync(cmd)
                    else:
                        r = self.copy_in_rsync(cmd)
                    if r.returncode:
                        raise RuntimeError("pack transfer failed (%d): %s" % (r.returncode, r.stderr.strip()[-300:]))
                    steps["pack_transfer"] = round(time.time() - t_pack, 1)
                finally:
                    try:
                        os.unlink(pack_path)
                    except OSError:
                        pass
            call("git-seed", {"action": "ingest", "pack": base["job"] + ".pack", "objects": objects}, cfg["ensure_timeout_s"])
        payload = [{"path": e["path"], "sha256": e["sha256"], "data": base64.b64encode(e["data"]).decode("ascii")} for e in rr["inputs"]]
        total_mb = sum(e["size"] for e in rr["inputs"]) / 1e6
        # the inputs go with the checkout (one SSH call); a runner without that answer gets the separate call below
        checked = call("git-seed", dict({"action": "checkout", "wt_name": wt_name, "remove": [], "deleted": [], "paths": None,
                                         "remote_ref": True, "copy_hygiene": self.cfg.get("sync", {}).get("copy_hygiene"),
                                         "commit_git": bool(getattr(self, "commit_git", None))},
                                        **({"overlay": overlay} if overlay else {}), **({"inputs": payload} if payload else {}),
                                        **({"cheap_worktree": True} if cheap else {})),
                       cfg["checkout_timeout_s"] + 4 * total_mb)
        if cheap:
            self.record_cheap_seed(info, checked)
        if ((overlay or {}).get("shared_lower")
            and not (isinstance(checked.get("overlay"), dict) and checked["overlay"].get("shared_lower"))):
            raise RemoteRefRefused("shared_lower_unconfirmed", "%s gave no shared lower checkout result" % self.name)
        if overlay:
            info["overlay"] = checked.get("overlay_error") or checked.get("overlay") or "not mounted"
        info.update(mode=mode, checkout=checked.get("mode"), checkout_changed=checked.get("changed"),
                    remote_tree=checked.get("tree"), tree_s=checked.get("tree_s"), cleaned=checked.get("cleaned"))
        if checked.get("tree") != rr["tree"]:
            if "tree" not in checked:
                detail = "the runner on %s gave no tree id (an old cr_remote.py?)" % self.name
            else:
                detail = "the checkout on %s has tree %s, the commit has %s (changed: %s; not in the commit: %s)" % (
                    self.name, checked.get("tree") or "none", rr["tree"], ", ".join(checked.get("tree_changed") or []) or "-",
                    ", ".join(checked.get("tree_extra") or []) or "-")
            raise RemoteRefRefused("tree_mismatch", detail)
        if rr["inputs"]:
            answer = checked.get("inputs_answer")
            if isinstance(answer, dict):
                info["inputs_with_checkout"] = True
            else:
                answer = call("remote-ref-inputs", {"action": "inputs", "wt_name": wt_name, "inputs": payload}, 60 + 4 * total_mb)
            info["inputs_written"] = answer.get("written")
            if answer.get("status") != "ok":
                raise RemoteRefRefused(str(answer.get("reason") or "input_mismatch"), "input %s on %s: %s" % (
                    answer.get("path") or "?", self.name, answer.get("detail") or "refused"))
        info.update(hit=True, seed_s=round(time.time() - t0, 1))
        say("remote-ref copy-in on %s: %s@%s (%s, checkout %s), tree %s checked in %ss, %d input(s), %.1fs" % (
            self.name, key, sha[:12], mode, checked.get("mode"), rr["tree"][:12], checked.get("tree_s"), len(rr["inputs"]), time.time() - t0))
        return time.time() - t0

    def preseed(self, root, files, wt_name, seed_sources):
        """The APFS seed clone is disk work on the mini (no Pro bandwidth), so _main runs
        it before taking the copy-in slot; sync() then reuses self.last_seed. The Git mirror seed (git_seed) runs
        here too, after the clone, and leaves self.git_delta = the files sync() still has to rsync."""
        self.last_seed = None
        self.git_delta = None
        self.last_git_seed = None
        if seed_sources and self.cfg.get("sync", {}).get("seed_from_same_repo", True) and not os.environ.get("HEAVY_NO_SEED") \
                and not str(wt_name or "").startswith("ovl-"):          # an overlay copy needs no seed copy
            try:
                self.last_seed = self.seed(wt_name, seed_sources, files, root)
            except Exception as e:
                warn("seed skipped on %s: %s" % (self.name, str(e)[:300]))
        if seed_sources is not None or seed_marker(root):    # a git worktree, or a snapshot that names one
            self.git_seed(root, files, wt_name)
        return self.last_seed

    def sync(self, root, files, wt_name, seed_sources=None):
        t0 = time.time()
        if seed_sources is not None:
            self.preseed(root, files, wt_name, seed_sources)
        if getattr(self, "git_state_requested", False) and not _GATE_JOB.get("git_bases"):
            head = _REF_JOB["facts"]["commit"]
            seed = getattr(self, "last_git_seed", None) or {}
            if not seed.get("hit") or seed.get("commit") != head[:12]:
                raise RemoteRefRefused("git_state_unavailable",
                                       "no verified Git seed for %s on %s" % (head, self.name))
        delta = getattr(self, "git_delta", None)
        if delta is not None:                            # git seed hit: the checkout is on the mini; ship the delta only
            files = [x for x in delta if os.path.lexists(os.path.join(root, x))]
            if not files:
                self.git_index_synced = False
                if getattr(self, "git_sync", False):
                    self.git_index_synced = bool(self.sync_git(root, "%s/wt/%s" % (self.base, wt_name)))
                    if not self.git_index_synced:
                        raise RuntimeError("required Git metadata sync failed")
                return time.time() - t0
        fd, lst = tempfile.mkstemp(prefix="cr-files-")
        with os.fdopen(fd, "wb") as f:
            f.write(b"\0".join(x.encode("utf-8", "surrogateescape") for x in files
                               if not x.endswith("/") and not os.path.islink(os.path.join(root, x))))
        dest = "%s/wt/%s" % (self.base, wt_name)
        ssh_e = " ".join(shlex.quote(x) for x in self.ssh_base())
        # -W: whole files, no delta pass (LAN; saves cpu on a loaded mini). -c only right after seeding: the clone's
        # mtimes come from another worktree, so compare content once (unchanged files are kept, mtimes fixed by -t)
        flags = "-rlptW" + ("c" if self.last_seed else "")
        cmd = [RSYNC, flags, "--stats", "--info=progress2", "--timeout=" + str(rsync_io_timeout(self.cfg)), "--from0", "--files-from=" + lst, "-e", ssh_e,
               self.copy_in_rsync_path(dest), root + "/", remote_spec(self.host, dest + "/")]
        cmd = self.copy_argv(cmd)
        backoff = copy_in_backoff(_GATE_JOB)
        try:
            for attempt, delay in enumerate(backoff):
                if attempt:
                    time.sleep(delay + random.uniform(0, 1))
                t_copy = time.time()
                r = self.copy_in_rsync(cmd)
                sent = re.search(r"Total bytes sent:\s*([\d,]+)", r.stdout or "")
                if sent:                                     # feeds adaptive_total_cap()
                    record_copy_in(self.name, time.time() - t_copy, int(sent.group(1).replace(",", "")) / 1e6,
                                   adaptive_total_cap(self.cfg.get("sync") or {}, note=False))
                if r.returncode not in COPYBACK_TRANSPORT_RC:
                    break
                action = "retry" if attempt + 1 < len(backoff) else "gave up"
                queue_note("copy-in %s host=%s attempt=%d/%d exit=%d stderr=%s" %
                           (action, self.name, attempt + 1, len(backoff), r.returncode,
                            retry_stderr(r.stderr)), {})
        finally:
            os.unlink(lst)
        if r.returncode not in (0, 24):  # 24 = some files vanished mid-transfer (agents editing) -> fine
            if missing_copy_source(r.returncode, r.stderr, root):
                raise CopyInSourceMissing("copy-in source disappeared during rsync")
            if r.returncode not in COPYBACK_TRANSPORT_RC:
                queue_note("copy-in gave up host=%s exit=%d stderr=%s" %
                           (self.name, r.returncode, retry_stderr(r.stderr)), {})
            raise RuntimeError("rsync to %s failed (%d): %s" % (self.name, r.returncode, r.stderr.strip()[-500:]))
        self.git_index_synced = False
        if getattr(self, "git_sync", False):
            self.git_index_synced = bool(self.sync_git(root, dest))
            if not self.git_index_synced:
                raise RuntimeError("required Git metadata sync failed")
        return time.time() - t0

    def run(self, header, manifest):
        header = dict(header, manifest_len=len(manifest), detached=True, git_index_synced=getattr(self, "git_index_synced", False),
                      lease_s=2 * float(self.cfg.get("remote_reconnect_s", 600)) + 60)
        self.transport_failed = False
        self.transport_failure_reason = self.remote_phase = self.prior_exit = None
        self.output_tail = b""
        # every work-lane run names its failed test files, on the Macs too, so CIQ can
        # compare one test file's outcomes on the home host (by load) with the Macs (work_home_timing load lines)
        self.test_timeouts = work_timing.TestTimeouts() if header.get("queue_lane") == "work" else None
        self.test_results = test_results.Collector()
        self.output_passthrough = not bool(header.get("capture_attempt_output"))
        self.console_path = os.path.join(DATA, "attempt-outputs", header["job_id"], "console.log")
        if not self.output_passthrough:
            os.makedirs(os.path.dirname(self.console_path), exist_ok=True)
        request = dict(action="start", header=header, manifest=base64.b64encode(manifest).decode("ascii"))
        command = self.remote_command("detached")
        control_lane = "work-control" if header.get("queue_lane") == "work" else None
        stream = None
        if self.name == LEGACY_OWNER:
            # One SSH channel per job keeps status polling off the shared copy master.
            stream = ssh_transport.DetachedSession(self.host, self.ssh_options(),
                                                   self.remote_command("detached-stream"))

        def nested_exchange(message):
            for attempt in range(2):
                try:
                    response = self._ssh(command, timeout=20, mux=False, lane=control_lane,
                                         input=json.dumps(message))
                    if response.returncode != 0:
                        raise OSError("nested protocol SSH exit %d" % response.returncode)
                    reply = json.loads(response.stdout)
                    if "error" in reply:
                        raise ValueError(reply["error"])
                    return reply
                except (OSError, subprocess.TimeoutExpired):
                    if attempt:
                        raise

        nested = (nested_heavy.NestedCalls(header, nested_exchange, os.path.join(CODE_DIR, "heavy.py"))
                  if header.get("nested_heavy") else None)
        state = {"sig": None}
        # Item 9: the transport facts of this attempt (never reset by healthy polls), for the receipts
        self.transport_facts = facts = {"ssh_reconnects": 0, "ssh_unreachable_s": 0.0, "host_load1": None,
                                        "host_ncpu": None, "host_load_max": None, "host_overload": False}
        gate_admission.seed_transport_load(self, facts, host_overloaded)
        live = {"unreachable_since": None}
        healthy_start_reported = False
        long_watch = getattr(self, "long_watch", None)

        def transport_snapshot():
            out = dict(facts)
            if live["unreachable_since"] is not None:
                out["ssh_unreachable_s"] = round(facts["ssh_unreachable_s"] + time.monotonic()
                                                 - live["unreachable_since"], 1)
                out["unreachable_now"] = True
            return out

        def on_sig(signum, frame):
            first = not state["sig"]
            state["sig"] = signum
            if first:
                # Write the terminal receipt now: the caller can SIGKILL 2 s after SIGTERM.
                try:
                    rec = getattr(self, "caller_rec", None) or {}
                    self.caller_end = caller_end_receipt(dict(rec, job=header["job_id"], host=self.name), signum,
                                                         transport_snapshot(), self.cfg)
                except Exception:
                    pass
        offset, failures = 0, 0
        unreachable_since = None
        reconnects = 0
        healthy_polls = 0
        cancelling = False
        cancel_deadline = None
        hung_warned = False
        self.hung_event = None
        budget = float(self.cfg.get("remote_reconnect_s", 600))
        reconnect_limit = max(1, int(self.cfg.get("remote_reconnect_limit", 10)))
        signals = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
        previous = {s: signal.signal(s, on_sig) for s in signals}
        try:
            while True:
                if state["sig"]:
                    request = dict(action="cancel", job=header["job_id"], offset=offset)
                # After a caller signal: one cancel try with a short timeout (the caller can SIGKILL in 2 s)
                exchange_s = 1.5 if state["sig"] else 20
                first_start = request["action"] == "start" and failures == 0
                try:
                    if stream is not None:
                        try:
                            status = stream.exchange(request, timeout=exchange_s)
                        except ssh_transport.DetachedStreamUnsupported:
                            stream = None
                        except ssh_transport.DetachedProtocolError as error:
                            if request["action"] != "start":
                                raise
                            warn("remote job protocol failed on %s: %s" % (self.name, retry_stderr(str(error))))
                            return self.transport_fault(None, launched=not (first_start and start_refused(error.rc)))
                    if stream is None:
                        result = self._ssh(command, timeout=exchange_s, mux=False, lane=control_lane, input=json.dumps(request))
                        if result.returncode == 255:
                            raise ConnectionError("ssh exit 255: " + retry_stderr(result.stderr))
                        if result.returncode:
                            warn("remote job protocol failed on %s: %s" % (self.name, result.stderr.strip()[-500:]))
                            if request["action"] != "start":
                                raise ConnectionError("remote job protocol exit %d" % result.returncode)
                            return self.transport_fault(None, launched=not (first_start and start_refused(result.returncode)))
                        status = json.loads(result.stdout)
                except (OSError, subprocess.TimeoutExpired, ValueError) as error:
                    if long_watch:
                        long_watch.pause()
                    now = time.monotonic()
                    if unreachable_since is None:
                        unreachable_since = now
                        live["unreachable_since"] = now
                    failures += 1
                    healthy_polls = 0
                    if state["sig"]:
                        # The caller ended the job and the host does not answer: do not wait for a reconnect.
                        warn("detached job %s on %s: no cancel reply after caller signal; remote lease expires if no client renews it"
                             % (header["job_id"], self.name))
                        facts["ssh_unreachable_s"] = transport_snapshot()["ssh_unreachable_s"]
                        live["unreachable_since"] = None
                        return 128 + state["sig"]
                    if cancelling or now - unreachable_since >= budget:
                        warn("detached job %s on %s could not be contacted; remote lease expires if no client renews it" %
                             (header["job_id"], self.name))
                        if not cancelling:
                            mark_down(self.name, self.cfg)
                        return self.transport_fault(state["sig"], "remote reply unavailable after SSH reconnects")
                    delay = min(2 ** min(failures - 1, 4), budget - (now - unreachable_since))
                    facts["ssh_reconnects"] += 1
                    queue_note("ssh reconnect host=%s job=%s attempt=%d backoff=%.1fs reason=%s" %
                               (self.name, header["job_id"], failures, delay,
                                retry_stderr(str(error))), {})
                    wake = time.monotonic() + delay
                    while not state["sig"] and time.monotonic() < wake:     # a caller signal ends the backoff
                        time.sleep(min(0.2, max(0.0, wake - time.monotonic())))
                    continue
                if unreachable_since is not None:
                    reconnects += 1
                    facts["ssh_unreachable_s"] = round(facts["ssh_unreachable_s"] + time.monotonic() - unreachable_since, 1)
                    live["unreachable_since"] = None
                unreachable_since, failures = None, 0
                if long_watch:
                    long_watch.observe(status.get("command_timing"), check_command=not (state["sig"] or cancelling))
                gate_admission.update_transport_load(status, facts, self.cfg, host_overloaded)
                healthy_polls += 1
                if healthy_polls >= 30:
                    reconnects = 0
                if status.get("hung_warning") and not hung_warned:
                    warn("job %s on %s has been idle for %s seconds" % (header["job_id"], self.name, status["hung_warning"].get("idle_s")))
                    hung_warned = True
                if status.get("hung_event") and self.hung_event is None:
                    self.hung_event = status["hung_event"]
                    queue_note("%s job=%s host=%s evidence=%s" %
                               ("would-stop hung" if self.hung_event.get("mode") == "log" else "hung",
                                header["job_id"], self.name, json.dumps(self.hung_event, sort_keys=True)), {})
                output = base64.b64decode(status.get("output", ""))
                self.remote_phase = status.get("phase") or self.remote_phase
                if header.get("report_gate_start") and self.remote_phase == "execution" and not healthy_start_reported and not state["sig"]:
                    healthy_start_reported = gate_admission.report_gate_start(self, header, status, facts, attempt_receipt, say)
                if output:
                    has_frame = "output_start" in status or "output_sha256" in status
                    if has_frame and (status.get("output_start") != offset or status.get("output_sha256") != hashlib.sha256(output).hexdigest()):
                        warn("detached output checksum or sequence mismatch on %s" % self.name)
                        return self.transport_fault(None)
                    sys.stdout.buffer.write(output)
                    sys.stdout.buffer.flush()
                    if not self.output_passthrough:
                        if offset + len(output) > 64 * 1024 * 1024:
                            self.output_passthrough = True
                        else:
                            try:
                                with open(self.console_path, "ab") as console:
                                    console.write(output)
                                    console.flush()
                                    os.fsync(console.fileno())
                            except OSError:
                                self.output_passthrough = True
                    self.output_tail = (self.output_tail + output)[-32768:]
                    if self.test_timeouts is not None:
                        self.test_timeouts.feed(output)
                    self.test_results.feed(output)
                    reconnects = 0
                offset = status.get("offset", offset)
                if nested and not state["sig"] and not cancelling and status.get("nested_heavy"):
                    nested.dispatch(status["nested_heavy"])
                if status.get("state") == "finished" and not status.get("more"):
                    if isinstance(phases := status.get("dependency_timing"), dict):
                        self.add_copy_in_phases(phases)
                        (getattr(self, "caller_rec", None) or {})["node"] = phases.get("node")   # the release it ran
                    if state["sig"]:
                        return 128 + state["sig"]
                    reason = remote_infra_end(status)
                    return self.transport_fault(None, reason, status) if reason else int(status["exit"])
                if status.get("state") == "missing":
                    warn("detached job %s on %s is gone without an exit file" % (header["job_id"], self.name))
                    return self.transport_fault(state["sig"], "remote exit missing", launched=not first_start)
                if not cancelling and reconnects >= reconnect_limit:
                    warn("detached job %s on %s had %d reconnects without log progress; cancelling" %
                         (header["job_id"], self.name, reconnects))
                    cancelling = True
                    cancel_deadline = time.monotonic() + 30
                if cancelling and time.monotonic() >= cancel_deadline:
                    warn("detached job %s cancellation was not confirmed; remote lease may still be active" % header["job_id"])
                    return self.transport_fault(state["sig"])
                request = dict(action="cancel" if cancelling else "status", job=header["job_id"], offset=offset)
                if not status.get("more"):
                    time.sleep(1)
        finally:
            self.fence_until = time.monotonic() + header["lease_s"] + LEASE_FENCE_MARGIN_S
            if stream is not None:
                stream.close()
            if nested:
                nested.close()
            for sig, handler in previous.items():
                signal.signal(sig, handler)

    def pull_abs(self, remote_rel, local_path, is_file):
        ssh_e = " ".join(shlex.quote(x) for x in self.ssh_base())
        src = remote_spec(self.host, "%s/%s%s" % (self.base, remote_rel, "" if is_file else "/"))
        return copyback_rsync(self, ["-e", ssh_e, src, local_path if is_file else local_path.rstrip("/") + "/"], local_path)

    def pull_changed(self, job_id, wt_name, root):
        try:
            r = run_capture(self.ssh_base() + [self.host, "cat %s 2>/dev/null" % shlex.quote("%s/results/%s.changed" % (self.base, job_id))],
                            timeout=30)
        except subprocess.TimeoutExpired as error:
            if isinstance(getattr(self, "_copyback", None), dict):
                self._copyback["diagnostic"] = ("unavailable", error.stderr or b"timeout")
            return 1
        if r.returncode:
            if isinstance(getattr(self, "_copyback", None), dict):
                self._copyback["diagnostic"] = (r.returncode, getattr(r, "stderr", b""))
            return r.returncode
        files = [x for x in r.stdout.split(b"\0") if x and copyback_phase_matches(self, x)]
        if not files:
            return 0
        with tempfile.NamedTemporaryFile(prefix="cr-back-", delete=True) as lst:
            lst.write(b"\0".join(files) + b"\0"); lst.flush()
            ssh_e = " ".join(shlex.quote(x) for x in self.ssh_base())
            return copyback_rsync(self, ["--from0", "--files-from=" + lst.name, "-e", ssh_e,
                                  remote_spec(self.host, "%s/wt/%s/" % (self.base, wt_name)), root + "/"], root)

    def pull(self, wt_name, rel, root):
        ssh_e = " ".join(shlex.quote(x) for x in self.ssh_base())
        try:
            src = remote_spec(self.host, "%s/wt/%s/%s" % (self.base, wt_name, rel.rstrip("/")))
        except ValueError as error:
            warn("--pull %s: %s" % (rel, error))
            return 1
        return copyback_rsync(self, ["-e", ssh_e, src, os.path.join(root, os.path.dirname(rel.rstrip("/")), "")], rel)


class LocalBackend(SSHBackend):
    """This machine as a job host (system.json "local": true): every step of an SSH host, with local_host.argv in
    place of ssh. The runner, its detached jobs and the copies live under the Heavy home, as on an SSH host."""
    def ssh_base(self, mux=True):
        return local_host.argv()

    def _ssh(self, remote_cmd, timeout=20, mux=True, lane=None, input=None, env=None):
        if isinstance(input, str):
            input = input.encode("utf-8", "surrogateescape")
        result = run_capture(self.ssh_base() + [self.host, remote_cmd], timeout=timeout, input=input)
        return subprocess.CompletedProcess(result.args, result.returncode, result.stdout.decode("utf-8", "replace"),
                                           result.stderr.decode("utf-8", "replace"))


BACKENDS = {"ssh": SSHBackend, "local": LocalBackend}


def backend_for(name, cfg):
    m = cfg["machines"][name]
    selected_base = (_GATE_JOB.get("storage_base_dirs") or {}).get(name)
    if selected_base:
        m = dict(m, base_dir=selected_base)
    return BACKENDS[m.get("backend", "ssh")](name, m, cfg)


def gate_storage_rule(machine):
    lane = "release" if _GATE_JOB.get("release") else job_queue_lane(_GATE_JOB)
    return gate_paths.rule(machine, lane)


def gate_backend(name, cfg):
    backend = backend_for(name, cfg)
    setting = gate_storage_rule(cfg["machines"][name])
    if setting:
        backend.m = dict(backend.m, base_dir=setting["base_dir"])
    return backend


# ====================== Pro job copies ======================
# Node check jobs placed on the Pro run in a router-owned copy of the worktree under PRO_BASE/wt, never in the
# agent's live worktree: the same runner (cr_remote.py, run locally), same-repo seed clone (SEED_PY), rsync of the
# job's files, deps restored from PRO_BASE/nmcache/<dep hash> (cr_remote.py layout and hash), and the same
# --pull / --pull-changed / env-path copy-back as the minis. A job whose dep hashes are not all cached skips the
# Pro (no wait) and kicks one background warm: clone node_modules from a NON-MAIN worktree of the same repo with
# identical package-lock.json+package.json, the rest via the runner on a warm copy (npm ci --prefer-offline,
# install.post, cache fill) under nice. After each Pro copy job __pro-gc keeps the newest keep_per_repo idle copies
# per repo and holds copies + nmcache under cap_gb (allocated sizes from du). routing.json local_lane.copies;
# enabled false = old in-place Pro runs.
PRO_BASE = os.path.join(DATA, "pro.noindex")
PRO_NODE_BIN = "/opt/homebrew/opt/node@22/bin"
PRO_SYS_PATH = "/opt/homebrew/bin:/opt/homebrew/sbin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
NODE_JOB_RX = re.compile(r"(^|[\s/;&|(])(npx |pnpm (exec )?|yarn )?(vitest|eslint|tsc|prettier)(\s|$)"
                         r"|\bnpm (test|t|run(-script)?|exec|x)\b|(^|[\s/;&|(])(npx|node) \S|node_modules/")
PRO_COPIES_DEFAULTS = {"enabled": False, "keep_per_repo": 2, "cap_gb": 8, "gc_floor_gb": 40, "warm_stale_s": 3600,
                       "warm_retry_s": 1800, "nice": 10}
# A smoke test showed node_modules cloned from agent worktrees were not hermetic (vite ran from another task tree via relative
# links) and seeded copies lost packages/*/dist (SEED_PY prunes unlisted files; the dep marker then skips postinstall).
# Defaults: nmcache only from npm ci in a router-owned warm copy; each new Pro copy is a fresh rsync + cache restore.


def pro_copies_cfg(cfg):
    d = dict(PRO_COPIES_DEFAULTS)
    d.update({k: v for k, v in ((cfg.get("local_lane") or {}).get("copies") or {}).items() if not k.startswith("_")})
    for key in ("cap_gb", "gc_floor_gb"):
        try:
            value = float(d[key])
            if isinstance(d[key], bool) or not math.isfinite(value) or value < 0:
                raise ValueError(key)
            d[key] = value
        except (ValueError, TypeError, OverflowError):
            d[key] = PRO_COPIES_DEFAULTS[key]
    if "warm_state_cap_gib" in d:
        try:
            value = float(d["warm_state_cap_gib"])
            if isinstance(d["warm_state_cap_gib"], bool) or not math.isfinite(value) or value < 0:
                raise ValueError("warm_state_cap_gib")
            d["warm_state_cap_gib"] = value
        except (ValueError, TypeError, OverflowError):
            d.pop("warm_state_cap_gib", None)
    return d


def _pro_env():
    e = {k: os.environ[k] for k in ("USER", "LOGNAME", "TMPDIR", "SHELL") if k in os.environ}
    e.update(HOME=REAL_HOME, PATH=PRO_NODE_BIN + os.pathsep + PRO_SYS_PATH, LANG="en_US.UTF-8")
    return e


def _pro_free_gb():
    try:
        st = os.statvfs(REAL_HOME)
        return st.f_bavail * st.f_frsize / 1073741824.0
    except OSError:
        return None


def _pid_alive(pid):
    try:
        os.kill(int(pid), 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except (ValueError, TypeError, OSError):
        return False


def _pro_lock_dirs(root, rel_targets, always_globs, also=None):
    import glob
    dirs = []
    def add(d):
        d = os.path.normpath(d)
        if d not in dirs:
            dirs.append(d)
    for pat in always_globs:
        for f in sorted(glob.glob(os.path.join(root, pat), recursive=True)):
            if "/node_modules/" in f:
                continue
            add(os.path.relpath(os.path.dirname(f), root))
    for t in rel_targets:
        d = os.path.normpath(os.path.join(root, t))
        while True:
            if os.path.isfile(os.path.join(d, "package-lock.json")):
                add(os.path.relpath(d, root))
                break
            if os.path.abspath(d) == os.path.abspath(root) or not d.startswith(root):
                break
            d = os.path.dirname(d)
    for d in list(dirs):
        for extra in (also or {}).get(d, []):
            if os.path.isfile(os.path.join(root, extra, "package-lock.json")):
                add(extra)
    return sorted(dirs, key=lambda d: (0 if d == "." else 1 if d.startswith("packages/") else 2, d))


def _pro_dep_hash(root, rel, node_ver):
    import platform
    h = hashlib.sha256()
    h.update(("%s|%s|%s\n" % (rel, node_ver, platform.machine())).encode())
    for fn in ("package-lock.json", "package.json"):
        p = os.path.join(root, rel, fn)
        if os.path.exists(p):
            h.update(open(p, "rb").read())
    return h.hexdigest()[:20]


def _pro_node_ver(root, cwd):
    from remote.cr_remote import job_node_version
    return job_node_version({}, root, cwd, os.path.join(PRO_BASE, "node"))

def pro_dep_dirs(root, cwd, rel_cwd, args, cmdstr, cfg):
    """Dirs the runner installs in a Pro copy for this job (superset: install targets + dep_check_dirs)."""
    inst = cfg.get("install", {})
    targets = install_targets(args, rel_cwd) + dep_check_dirs(root, args, rel_cwd, cmdstr, cfg)
    return _pro_lock_dirs(root, targets, inst.get("always", []), inst.get("also", {}))


def pro_dep_status(root, cwd, dirs, ver=None):
    """-> (node_ver, node_ok, [[rel, hash, cached], ...])."""
    ver = ver or _pro_node_ver(root, cwd)
    if ver is None:
        return None, True, []
    st = []
    for d in dirs:
        h = _pro_dep_hash(root, d, ver)
        st.append([d, h, os.path.isdir(os.path.join(PRO_BASE, "nmcache", h, "node_modules"))])
    return ver, os.path.exists(os.path.join(PRO_BASE, "node", "v" + ver, "bin", "node")), st


def _pro_rm(p, min_idle_s=0):
    from remote.cr_remote import contains_mount, known_router_copy, copy_has_process, cleanup_last_used
    rp, rb = os.path.realpath(p), os.path.realpath(PRO_BASE)
    if not rp.startswith(rb + "/") or rp == rb:
        raise RuntimeError("refusing to remove %s (outside %s)" % (p, PRO_BASE))
    if contains_mount(p):
        raise RuntimeError("refusing to remove a tree containing a mount")
    name, kind = os.path.basename(p), os.path.basename(os.path.dirname(p))
    os.makedirs(LOCAL_RUN, exist_ok=True)
    with ExitStack() as leases:
        registry = leases.enter_context(open(os.path.join(LOCAL_RUN, ".lock"), "a"))
        fcntl.flock(registry, fcntl.LOCK_EX)
        if kind == "wt" and (not known_router_copy(p) or copy_has_process(p)):
            raise RuntimeError("unknown copy or live process; kept")
        lock = (os.path.join(p, ".heavy", "lock") if kind == "wt" else
                os.path.join(PRO_BASE, "nmcache", ".%s.lock" % name))
        if kind == "nmcache" or os.path.exists(lock):
            lease = leases.enter_context(open(lock, "a"))
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if kind == "wt" and (name in _pro_live_copies() or (name.startswith("warm-") and _warm_holder())):
            raise RuntimeError("copy %s is in use" % name)
        if kind == "wt" and min_idle_s:
            stamps = []
            for marker in ("last_used", "lock", "source"):
                try:
                    stamps.append(os.path.getmtime(os.path.join(p, ".heavy", marker)))
                except OSError:
                    pass
            if time.time() - max(stamps + [cleanup_last_used(p)]) < min_idle_s:
                raise RuntimeError("copy %s was recently used" % name)
        if kind == "nmcache":
            if _warm_holder() or any(name in _copy_nm_hashes(w) for w in glob.glob(os.path.join(PRO_BASE, "wt", "*"))):
                raise RuntimeError("cache %s is in use" % name)
        trash = os.path.join(PRO_BASE, "tmp", "trash-%s-%d-%04x" % (name, os.getpid(), random.randint(0, 0xffff)))
        os.rename(p, trash)
    shutil.rmtree(trash)


def _warm_key(root, dirs):
    return hashlib.sha1((repo_key(root) + "|" + ",".join(sorted(dirs))).encode()).hexdigest()[:12]


def _warm_holder(cc=None):
    d = os.path.join(PRO_BASE, "tmp", ".warm-lock")
    if not os.path.isdir(d):
        return None
    try:
        pid, t = open(os.path.join(d, "owner")).read().split()[:2]
    except Exception:
        return -1 if time.time() - os.path.getmtime(d) < 30 else None
    if _pid_alive(pid) and time.time() - float(t) < float((cc or PRO_COPIES_DEFAULTS)["warm_stale_s"]):
        return int(pid)
    return None


def _warm_take(cc):
    d = os.path.join(PRO_BASE, "tmp", ".warm-lock")
    os.makedirs(os.path.dirname(d), exist_ok=True)
    for _ in range(2):
        try:
            os.mkdir(d)
            open(os.path.join(d, "owner"), "w").write("%d %f\n" % (os.getpid(), time.time()))
            return d
        except FileExistsError:
            if _warm_holder(cc):
                return None
            shutil.rmtree(d, ignore_errors=True)
    return None


def kick_pro_warm(root, rel_cwd, dirs, cfg):
    """Start one detached background warm (nice) for these dirs unless one runs or this set failed recently."""
    cc = pro_copies_cfg(cfg)
    pro_gc_if_low(cfg)
    if not pro_cfg(cfg).get("enabled", True) or not is_mac():     # APFS cp -c, Homebrew node
        return "Pro routing disabled"
    try:
        if pro_free_gb() < local_floor_gb(cfg):
            return "warm blocked by Pro disk floor"
    except OSError:
        return "warm blocked: Pro disk space unknown"
    fm = os.path.join(PRO_BASE, "tmp", "warm-fail-" + _warm_key(root, dirs))
    if os.path.exists(fm) and time.time() - os.path.getmtime(fm) < float(cc["warm_retry_s"]):
        return "warm failed < %ss ago" % cc["warm_retry_s"]
    h = _warm_holder(cc)
    if h:
        return "warm running (pid %s)" % h
    try:
        os.makedirs(os.path.join(PRO_BASE, "tmp"), exist_ok=True)
        lf = open(os.path.join(PRO_BASE, "warm.log"), "a")
        nice = int(cc.get("nice", 10))
        subprocess.Popen(["/usr/bin/python3", os.path.realpath(__file__), "__pro-warm", root, rel_cwd, json.dumps(dirs)],
                         stdin=subprocess.DEVNULL, stdout=lf, stderr=subprocess.STDOUT, start_new_session=True,
                         env=dict(os.environ, COMPUTE_LOCAL="1"), preexec_fn=lambda: _raise_nice(nice))
        return "warming in background"
    except Exception as e:
        return "warm kick failed: %s" % str(e)[:80]


def cmd_pro_warm(cfg, root, rel_cwd, dirs):
    cc = pro_copies_cfg(cfg)
    pro_gc_if_low(cfg)
    if not pro_cfg(cfg).get("enabled", True) or not is_mac():     # APFS cp -c, Homebrew node
        print("[pro-warm] Pro routing disabled")
        return 1
    try:
        if pro_free_gb() < local_floor_gb(cfg):
            print("[pro-warm] blocked by Pro disk floor")
            return 1
    except OSError:
        print("[pro-warm] Pro disk space unknown")
        return 1
    lk = _warm_take(cc)
    if not lk:
        print("[pro-warm] %s another warm holds the lock" % now_iso())
        return 0
    t0, ok, key = time.time(), False, _warm_key(root, dirs)
    print("[pro-warm] %s start %s dirs %s" % (now_iso(), root, dirs), flush=True)
    try:
        cwd = os.path.normpath(os.path.join(root, rel_cwd))
        _, node_ok, st = pro_dep_status(root, cwd, dirs)
        if not node_ok or not all(c for _, _, c in st):
            # 2) the rest (and the node runtime) through the runner on a router-owned warm copy, as on a mini:
            #    restore cached dirs, npm ci --prefer-offline the others + install.post, fill nmcache
            be = ProCopyBackend(cfg)
            name = "warm-" + wt_name_for(root)
            files = list_files(root, cfg, True)
            be.refresh_job_copy_policy(root)
            be.sync(root, files, name, seed_sources_for(root))
            inst = cfg.get("install", {})
            cmdl = list(inst.get("cmd", ["npm", "ci"]))
            header = {"job_id": "warm-%s-%04x" % (datetime.datetime.now().strftime("%Y%m%d%H%M%S"), random.randint(0, 0xffff)),
                      "host_name": LOCAL_HOST, "cpus": 2, "env_paths": {}, "pull_changed": False, "wt_name": name, "rel_cwd": ".",
                      "worktree": root, "argv": ["true"], "shell": False, "class": "compute", "env": {}, "targets": list(dirs),
                      "install_always": inst.get("always", []), "install_cmd": cmdl, "install_all": False,
                      "install_also": inst.get("also", {}), "post_install": inst.get("post", {}), "no_install": False,
                      "services": [], "services_cfg": {}, "docker_start": [],
                      "seed_generated_dirs": SEED_GENERATED_DIRS}
            header["copy_hygiene"] = be.copy_policy
            header["copy_policy_protocol"] = 1
            if be.commit_git:
                header["commit_git"] = be.commit_git
            rc = be.run(header, build_manifest(root, files))
            print("[pro-warm] runner warm copy %s exit %d" % (name, rc), flush=True)
            _, node_ok, st = pro_dep_status(root, cwd, dirs)
        ok = node_ok and all(c for _, _, c in st)
    except Exception as e:
        print("[pro-warm] error: %s" % str(e)[:300], flush=True)
    finally:
        if not ok:
            try:
                open(os.path.join(PRO_BASE, "tmp", "warm-fail-" + key), "w").write(now_iso())
            except OSError:
                pass
        shutil.rmtree(lk, ignore_errors=True)
        pro_gc_if_low(cfg)
        print("[pro-warm] %s done ok=%s in %.0fs" % (now_iso(), ok, time.time() - t0), flush=True)
    return 0 if ok else 1


def kick_pro_gc():
    try:
        subprocess.Popen(["/usr/bin/python3", os.path.realpath(__file__), "__pro-gc"], stdin=subprocess.DEVNULL,
                         stdout=open(os.path.join(PRO_BASE, "gc.log"), "a"), stderr=subprocess.STDOUT, start_new_session=True,
                         env=dict(os.environ, COMPUTE_LOCAL="1"), preexec_fn=lambda: _raise_nice(10))
    except Exception:
        pass


def _pro_live_copies():
    live = set()
    for d, need_pro in ((LOCAL_RUN, True), (os.path.join(PRO_BASE, "running"), False)):
        if not os.path.isdir(d):
            continue
        for f in os.listdir(d):
            if not f.endswith(".json"):
                continue
            try:
                j = json.load(open(os.path.join(d, f)))
            except Exception:
                continue
            if need_pro and j.get("host") != LOCAL_HOST:
                continue
            if j.get("wt_name") and _pid_alive(j.get("pid", 0)):
                live.add(j["wt_name"])
    return live


def _copy_nm_hashes(p):
    out = set()
    for root, dirs, files in os.walk(p):
        if "node_modules" in dirs:
            try:
                with open(os.path.join(root, "node_modules", ".heavy-hash")) as marker:
                    out.add(marker.read().strip())
            except OSError:
                pass
        dirs[:] = [d for d in dirs if d not in ("node_modules", ".git", ".heavy", "dist", ".wrangler")]
    return out


def pro_free_gb():
    st = os.statvfs(PRO_BASE if os.path.exists(PRO_BASE) else REAL_HOME)
    return st.f_bavail * st.f_frsize / 1073741824.0


def local_floor_gb(cfg):
    return float(gate_cfg(cfg)["local_floor_gb"])


def pro_gc_floor_gb(cfg):
    return max(local_floor_gb(cfg), float(pro_copies_cfg(cfg)["gc_floor_gb"]))


def pro_gc_if_low(cfg):
    try:
        if pro_free_gb() < pro_gc_floor_gb(cfg):
            kick_pro_gc()
    except OSError:
        pass


def pro_gc_before_placement(cfg):
    """Schedule a background scan when disk is low or the cached store size is stale or high."""
    try:
        tmp = os.path.join(PRO_BASE, "tmp")
        os.makedirs(tmp, exist_ok=True)
        with open(os.path.join(tmp, ".gc-schedule.lock"), "a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return
            now = time.time()
            stamp = os.path.join(tmp, ".gc-scheduled")
            try:
                if now - os.path.getmtime(stamp) < 60:
                    return
            except OSError:
                pass
            try:
                with open(os.path.join(tmp, ".gc-size")) as stream:
                    cached = json.load(stream)
                stale = now - float(cached["time"]) >= 60
                pc = pro_copies_cfg(cfg)
                high = float(cached["size_gb"]) > min(pc["cap_gb"], pc.get("warm_state_cap_gib", pc["cap_gb"]))
            except (OSError, ValueError, TypeError, KeyError):
                stale, high = True, False
            try:
                low = pro_free_gb() < pro_gc_floor_gb(cfg)
            except OSError:
                low = False
            if stale or high or low:
                with open(stamp, "a"):
                    os.utime(stamp, None)
                kick_pro_gc()
    except OSError as error:
        warn("Pro GC scheduling failed: %s" % error)


def cmd_pro_gc(cfg, dry=False):
    """Reclaim idle Pro entries under the store cap and free-space floor."""
    from remote.cr_remote import (contains_mount, known_router_copy, copy_has_process, cleanup_last_used,
                                  process_copy_paths, reap_runner_bundles)
    cc = pro_copies_cfg(cfg)
    wt, nmc = os.path.join(PRO_BASE, "wt"), os.path.join(PRO_BASE, "nmcache")
    os.makedirs(os.path.join(PRO_BASE, "tmp"), exist_ok=True)
    with open(os.path.join(PRO_BASE, "tmp", ".gc.lock"), "a") as lkf:
        try:
            fcntl.flock(lkf, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return 0
        runner_gc = reap_runner_bundles(os.path.join(PRO_BASE, "runners"), dry)
        live, warm = _pro_live_copies(), bool(_warm_holder(cc))
        copies, caches = [], []
        unknown, process_busy = [], []
        cwds = process_copy_paths([wt])
        for kind, directory in (("wt", wt), ("nmcache", nmc)):
            for name in (os.listdir(directory) if os.path.isdir(directory) else []):
                path = os.path.join(directory, name)
                if name.startswith(".") or ".tmp-" in name or os.path.islink(path) or not os.path.isdir(path):
                    continue
                if kind == "wt":
                    if not known_router_copy(path):
                        unknown.append(name)
                        continue
                    if cwds is None or copy_has_process(path, cwds):
                        process_busy.append(name)
                        continue
                    try:
                        with open(os.path.join(path, ".heavy", "repo")) as stream:
                            repo = stream.read().strip()
                    except OSError:
                        repo = "?"
                    marker = os.path.join(path, ".heavy", "last_used")
                    target = copies
                else:
                    repo = None
                    marker = os.path.join(path, ".last_used")
                    target = caches
                try:
                    used = os.path.getmtime(marker if os.path.exists(marker) else path)
                    if kind == "wt":
                        for extra in ("lock", "source"):
                            extra_path = os.path.join(path, ".heavy", extra)
                            if os.path.exists(extra_path):
                                used = max(used, os.path.getmtime(extra_path))
                except OSError:
                    continue
                if kind == "wt":
                    used = max(used, cleanup_last_used(path))
                target.append((used, name, path, repo, kind))
        paths = [row[2] for row in copies + caches]
        scan = subprocess.run(["du", "-sk", PRO_BASE] + paths, capture_output=True, text=True)
        sizes = {p: int(kb) / 1048576.0 for kb, p in
                 (line.split("\t", 1) for line in scan.stdout.splitlines())}
        if PRO_BASE not in sizes or any(p not in sizes and os.path.exists(p) for p in paths):
            raise RuntimeError("Pro GC size scan incomplete: " + scan.stderr.strip())
        total = sizes[PRO_BASE]
        floor = pro_gc_floor_gb(cfg)
        removed = []
        min_idle_s = float((cfg.get("cleanup") or {}).get("wt_min_idle_s", 0))
        target = min(cc["cap_gb"], cc.get("warm_state_cap_gib", cc["cap_gb"]))
        dry_free = pro_free_gb() if dry else None
        candidates = sorted(row for row in copies + caches if not
                            (row[4] == "wt" and (row[1] in live or (warm and row[1].startswith("warm-")))))
        def pressure():
            try:
                low = (dry_free if dry else pro_free_gb()) < floor
            except OSError as error:
                print("[pro-gc] cannot read free space: %s" % error, file=sys.stderr)
                low = False
            return low or total > target
        while pressure() and candidates:
            progress = False
            for row in list(candidates):
                if not pressure():
                    break
                _, name, path, _, kind = row
                # The lower warm-state cap must not expand the existing nmcache cleanup.
                if kind == "nmcache" and total <= cc["cap_gb"] and (dry_free if dry else pro_free_gb()) >= floor:
                    continue
                if kind == "wt" and min_idle_s and time.time() - row[0] < min_idle_s:
                    continue
                if contains_mount(path):
                    print("[pro-gc] tree contains a mount: %s" % path, file=sys.stderr)
                    continue
                try:
                    if not dry:
                        _pro_rm(path, min_idle_s=min_idle_s)
                except Exception as error:
                    print("[pro-gc] could not remove %s: %s" % (path, error), file=sys.stderr)
                    continue
                candidates.remove(row)
                removed.append(("nm:" if kind == "nmcache" else "") + name)
                total -= sizes.get(path, 0)
                if dry:
                    dry_free += sizes.get(path, 0)
                progress = True
            if not progress:
                break
            # APFS clones and hard links can make per-entry sizes overstate reclaimed space.
            if not dry:
                scan = subprocess.run(["du", "-sk", PRO_BASE], capture_output=True, text=True)
                try:
                    total = int(scan.stdout.split("\t", 1)[0]) / 1048576.0
                except (ValueError, IndexError):
                    raise RuntimeError("Pro GC store size scan incomplete: " + scan.stderr.strip())
        per = {}
        for used, name, path, repo, kind in sorted(copies, reverse=True):
            if name in removed or name in live or (warm and name.startswith("warm-")):
                continue
            per[repo] = per.get(repo, 0) + 1
            if per[repo] > int(cc["keep_per_repo"]):
                try:
                    if min_idle_s and time.time() - used < min_idle_s:
                        continue
                    if contains_mount(path):
                        continue
                    if not dry:
                        _pro_rm(path, min_idle_s=min_idle_s)
                    removed.append(name)
                    if dry:
                        total -= sizes.get(path, 0)
                except Exception as error:
                    print("[pro-gc] could not remove %s: %s" % (path, error), file=sys.stderr)
        if removed and not dry:
            scan = subprocess.run(["du", "-sk", PRO_BASE], capture_output=True, text=True)
            try:
                total = int(scan.stdout.split("\t", 1)[0]) / 1048576.0
            except (ValueError, IndexError):
                raise RuntimeError("Pro GC store size scan incomplete: " + scan.stderr.strip())
        cache_path = os.path.join(PRO_BASE, "tmp", ".gc-size")
        if not dry:
            try:
                temp_path = cache_path + ".%d" % os.getpid()
                with open(temp_path, "w") as stream:
                    json.dump({"time": time.time(), "size_gb": total}, stream)
                os.replace(temp_path, cache_path)
            except OSError as error:
                print("[pro-gc] cannot cache store size: %s" % error, file=sys.stderr)
        print(json.dumps({"ts": now_iso(), "removed": removed, "allocated_gb": round(total, 2),
                          "dry": dry, "runner_gc": runner_gc, "sizes_gib": {row[1]: round(sizes.get(row[2], 0), 3) for row in copies + caches},
                          "target_gib": target, "kept_unknown": unknown, "kept_process": process_busy,
                          "kept": [name for _, name, _, _, _ in copies if name not in removed]}), file=sys.stderr)
    return 0


class ProCopyBackend(SSHBackend):
    """Runs cr_remote.py on the Pro itself with base PRO_BASE (no ssh): same seed / sync / deps / run / copy-back."""
    def git_seed(self, root, files, wt_name):      # Pro copies are local clones already; the Git mirror path is minis-only
        self.git_delta = None
        self.last_git_seed = None
        return None

    def local_ref_mirror(self, root, commit):
        """Local caller: borrow its object store, without copying objects."""
        def git(*args):
            return subprocess.check_output(["git", "-C", root] + list(args), text=True).strip()
        key = mirror_key(project_git.remote_url(root), root)
        common = git("rev-parse", "--path-format=absolute", "--git-common-dir")
        mirror = os.path.join(PRO_BASE, "mirrors", key + ".git")
        os.makedirs(os.path.dirname(mirror), exist_ok=True)
        with open(mirror + ".lock", "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not os.path.isdir(mirror):
                subprocess.run(["git", "init", "--bare", "-q", mirror], check=True, capture_output=True)
            alternate = os.path.join(mirror, "objects", "info", "alternates")
            old = open(alternate).read().splitlines() if os.path.isfile(alternate) else []
            objects = os.path.join(os.path.realpath(common), "objects")
            if objects not in old:
                with open(alternate, "a") as stream:
                    stream.write(objects + "\n")
            subprocess.run(["git", "--git-dir=" + mirror, "cat-file", "-e", commit + "^{commit}"], check=True, capture_output=True)
        return mirror

    def remote_ref_copy_in(self, root, wt_name, rr, sources=None):
        self.local_ref_mirror(root, rr["commit"])
        return super().remote_ref_copy_in(root, wt_name, rr, sources)

    def stage_pinned_git(self, root, wt_name, head, comparison_refs=None, *, job_history=None):
        if comparison_refs:
            mirror = self.local_ref_mirror(root, head)
            self.last_git_seed = dict(hit=True, mirror=os.path.basename(mirror).removesuffix(".git"), commit=head[:12])
        return super().stage_pinned_git(root, wt_name, head, comparison_refs, job_history=job_history)

    def ship_git_history(self, pack, wt_name, pack_bytes):
        directory = os.path.join(self.base, "wt", wt_name, ".heavy")
        if os.path.islink(directory):
            raise ValueError("symlink at sync metadata directory")
        os.makedirs(directory, exist_ok=True)
        shutil.copyfile(pack, os.path.join(directory, os.path.basename(pack)))

    def __init__(self, cfg):
        Backend.__init__(self, LOCAL_HOST, {"base_dir": PRO_BASE}, cfg)
        self.nice = int(pro_copies_cfg(cfg).get("nice", pro_cfg(cfg).get("nice", 10)))
        self.last_seed, self.capped_s = None, None

    @property
    def host(self):
        return LOCAL_HOST

    @property
    def base(self):
        return PRO_BASE

    def ssh_base(self, mux=True):
        raise RuntimeError("the Pro copy backend has no ssh")

    def _pre(self):
        n = self.nice
        return lambda: _raise_nice(n)

    def _ssh(self, remote_cmd, timeout=20, mux=True, **kw):
        return subprocess.run(["/bin/bash", "-c", remote_cmd], capture_output=True, text=True, timeout=timeout,
                              env=_pro_env(), **kw)

    def ensure_runner(self):
        if not os.path.isfile(self.runner_path) and not self.push_runner():
            raise RuntimeError("could not install Pro runner")

    def probe(self, _retry=True):
        return None

    def seed(self, wt_name, sources, files, root):
        stale_s = SEED_STALE_LOCK_S
        hdr = json.dumps({"sources": sorted(set(sources)), "root": root, "owner_host": caller_name(self.cfg), "max_conc": SEED_MAX_CONCURRENT,
                          "stale_s": stale_s, "lock_wait_s": SEED_LOCK_WAIT_S, "nice": SEED_NICE,
                          "generated_dirs": SEED_GENERATED_DIRS}).encode()
        man = b"\0".join(x.encode("utf-8", "surrogateescape") for x in files)
        if getattr(self, "storage_job", None):
            self.ensure_runner()
        r = subprocess.run(["/usr/bin/python3", "-B", "-c", SEED_PY, PRO_BASE, wt_name, self.runner_path],
                           input=hdr + b"\n" + man,
                           capture_output=True, timeout=300 + stale_s + 120, env=_pro_env(), preexec_fn=self._pre())
        try:
            out = json.loads(r.stdout.decode("utf-8", "replace").strip().splitlines()[-1])
        except Exception:
            raise RuntimeError("seed: no result (exit %d): %s" % (r.returncode, r.stderr.decode("utf-8", "replace").strip()[-300:]))
        return out if out.get("seeded") else None

    def sync(self, root, files, wt_name, seed_sources=None):
        t0 = time.time()
        self.last_seed = None
        for d in ("wt", "tmp", "results", "running", "nmcache", "node"):
            os.makedirs(os.path.join(PRO_BASE, d), exist_ok=True)
        fd, lst = tempfile.mkstemp(prefix="cr-files-")
        with os.fdopen(fd, "wb") as f:
            f.write(b"\0".join(x.encode("utf-8", "surrogateescape") for x in files
                               if not x.endswith("/") and not os.path.islink(os.path.join(root, x))))
        dest = os.path.join(PRO_BASE, "wt", wt_name)
        os.makedirs(dest, exist_ok=True)
        flags = "-rlptW" + ("c" if self.last_seed else "")
        r = subprocess.run([RSYNC, flags, "--from0", "--files-from=" + lst, root + "/", dest + "/"],
                           capture_output=True, text=True, preexec_fn=self._pre())
        os.unlink(lst)
        if r.returncode not in (0, 24):
            raise RuntimeError("rsync to the Pro copy failed (%d): %s" % (r.returncode, r.stderr.strip()[-500:]))
        request = getattr(self, "commit_git", None)
        if request:
            marker = seed_marker(root)
            self.local_ref_mirror(marker["worktree"] if marker else root, request["commit"])
        facts = _REF_JOB.get("facts") or {}
        if facts.get("ref") is not None and getattr(self, "git_state_requested", False):
            mirror = self.local_ref_mirror(root, facts["commit"])
            os.makedirs(os.path.join(dest, ".heavy"), exist_ok=True)
            with open(os.path.join(dest, ".heavy", "git-seed"), "w") as stream:
                json.dump({"sha": facts["commit"], "mirror": os.path.basename(mirror)}, stream)
            self.last_git_seed = {"hit": True, "metadata_only": True}
        try:
            os.makedirs(os.path.join(dest, ".heavy"), exist_ok=True)
            open(os.path.join(dest, ".heavy", "repo"), "w").write(repo_key(root) + "\n")
        except OSError:
            pass
        return time.time() - t0

    def run(self, header, manifest):
        self.ensure_runner()
        header = dict(header, manifest_len=len(manifest), heartbeat_s=5)
        cap = pro_cfg(self.cfg).get("safety_cap_s") or None
        p = subprocess.Popen(["/usr/bin/python3", "-B", self.runner_path, "run"], stdin=subprocess.PIPE,
                             env=dict(_pro_env(), CR_REMOTE_BASE=PRO_BASE),
                             preexec_fn=self._pre())
        state = {"sig": None}

        def on_sig(signum, frame):
            state["sig"] = signum
            try:
                p.stdin.close()      # the runner sees EOF on stdin -> kills the job's process group
            except Exception:
                pass
        previous = {s: signal.signal(s, on_sig) for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
        try:
            try:
                p.stdin.write(json.dumps(header).encode() + b"\n" + manifest)
                p.stdin.flush()
            except BrokenPipeError:
                pass

            def heartbeat():
                while p.poll() is None and not state["sig"]:
                    time.sleep(5)
                    try:
                        p.stdin.write(b"\n"); p.stdin.flush()
                    except Exception:
                        return
            import threading
            threading.Thread(target=heartbeat, daemon=True).start()
            if getattr(self, "long_watch", None):
                self.long_watch.cancel = lambda _job: p.stdin.close()
            path = command_timing.command_timing_path(PRO_BASE, header["job_id"], False)
            return long_job.wait_pro_copy(self, p, cap, state, path, warn)
        finally:
            for s, handler in previous.items():
                signal.signal(s, handler)

    def pull_abs(self, remote_rel, local_path, is_file):
        src = os.path.join(PRO_BASE, remote_rel) + ("" if is_file else "/")
        return copyback_rsync(self, [src, local_path if is_file else local_path.rstrip("/") + "/"], local_path)

    def pull_changed(self, job_id, wt_name, root):
        try:
            with open(os.path.join(PRO_BASE, "results", job_id + ".changed"), "rb") as stream:
                data = stream.read()
        except OSError:
            return 1
        files = [x for x in data.split(b"\0") if x and copyback_phase_matches(self, x)]
        if not files:
            return 0
        with tempfile.NamedTemporaryFile(prefix="cr-back-", delete=True) as lst:
            lst.write(b"\0".join(files) + b"\0"); lst.flush()
            return copyback_rsync(self, ["--from0", "--files-from=" + lst.name,
                                  os.path.join(PRO_BASE, "wt", wt_name) + "/", root + "/"], root)

    def pull(self, wt_name, rel, root):
        src = os.path.join(PRO_BASE, "wt", wt_name, rel.rstrip("/"))
        return copyback_rsync(self, [src, os.path.join(root, os.path.dirname(rel.rstrip("/")), "")], rel)



# runs on the mini: python3 -c SEED_PY <base> <wt_name> <runner>; stdin = json header line + NUL-separated file list
SEED_PY = r"""
import sys, os, json, subprocess, shutil, time, random, fcntl
base, name, runner = sys.argv[1:]
data = sys.stdin.buffer.read()
hdr, _, man = data.partition(b"\n")
h = json.loads(hdr.decode())
wt = os.path.join(base, "wt")
dest = os.path.join(wt, name)
def done(**k):
    print(json.dumps(k)); sys.exit(0)
# Per-host seed serialization (fseventsd on the CI volume). mkdir lock slots in <base>/tmp/.seed-locks/slot-<i>,
# owner = "pid ts name". A slot is stale (reclaimed) when its pid is gone or it is older than stale_s.
def lock_stale(p, stale_s):
    try:
        pid, ts = open(os.path.join(p, "owner")).read().split()[:2]
        pid, ts = int(pid), float(ts)
    except Exception:
        try:
            return time.time() - os.path.getmtime(p) > 60     # owner not written yet (or garbage)
        except OSError:
            return False
    if time.time() - ts > stale_s:
        return True
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except OSError:
        pass
    return False
def seed_lock(n, stale_s, lock_wait_s=None):
    if n <= 0:
        return None
    d = os.path.join(base, "tmp", ".seed-locks")
    os.makedirs(d, exist_ok=True)
    deadline = time.time() + (lock_wait_s if lock_wait_s is not None else stale_s + 60)
    while True:
        for i in range(n):
            p = os.path.join(d, "slot-%d" % i)
            try:
                os.mkdir(p)
            except FileExistsError:
                if lock_stale(p, stale_s):
                    g = "%s.reclaimed-%d-%d" % (p, os.getpid(), int(time.time() * 1000))
                    try:
                        os.rename(p, g)
                        shutil.rmtree(g, ignore_errors=True)
                    except OSError:
                        pass
                continue
            except OSError:
                return "error"
            with open(os.path.join(p, "owner"), "w") as f:
                f.write("%d %f %s" % (os.getpid(), time.time(), name))
            return p
        if time.time() > deadline:
            return "overflow"
        time.sleep(0.5 + random.random())
def seed_unlock(p):
    if not p or p in ("overflow", "error"):
        return
    try:
        if open(os.path.join(p, "owner")).read().split()[0] != str(os.getpid()):
            return                                  # reclaimed from us: not ours to remove
    except Exception:
        return
    shutil.rmtree(p, ignore_errors=True)
if os.path.lexists(dest):
    done(seeded=None, why="exists")
srcs = set(h["sources"])
candidates = []
for n in os.listdir(wt):
    p = os.path.join(wt, n)
    if n == name or n.startswith(".") or ".stale-" in n or not os.path.isdir(p):   # evicted <name>.stale-<date> copies never seed
        continue
    try:
        s = open(os.path.join(p, ".heavy", "source")).read().strip()
    except OSError:
        continue
    if s not in srcs:
        continue
    t = 0.0
    for f in ("last_used", "lock", "source"):
        try:
            t = max(t, os.path.getmtime(os.path.join(p, ".heavy", f)))
        except OSError:
            pass
    candidates.append((t, n))
if not candidates:
    done(seeded=None, why="no same-repo copy")
tmp = os.path.join(base, "tmp", "seed-%s-%d" % (name, os.getpid()))
if h.get("job_id"):
    os.environ["CR_REMOTE_BASE"] = base
    sys.path.insert(0, os.path.dirname(runner))
    import cr_remote as storage_owner
    with storage_owner.storage_lock(h["job_id"]):
        with open(storage_owner.storage_path(h["job_id"])) as stream:
            owner = json.load(stream)
        storage_owner.register_tree(owner, "seed-copy", tmp)
t0 = time.time()
try:
    os.makedirs(os.path.join(base, "tmp"), exist_ok=True)
    lws = h.get("lock_wait_s")
    lk = seed_lock(int(h.get("max_conc", 1)), float(h.get("stale_s", 900)), None if lws is None else float(lws))
    lock_wait = round(time.time() - t0, 2)
    lock_state = "none" if lk is None else (lk if lk in ("overflow", "error") else "held")
    if os.path.lexists(dest):
        seed_unlock(lk)
        done(seeded=None, why="exists", lock_wait_s=lock_wait)
    if lk == "overflow" and lws is not None:      # bounded wait timed out -> no seed, caller rsyncs
        done(seeded=None, why="seed lock wait > %ss" % lws, lock_wait_s=lock_wait, lock=lock_state)
    t0 = time.time()
    nice_cmd = ["/usr/bin/nice", "-n", str(int(h.get("nice", 10)))] if int(h.get("nice", 10)) > 0 else []
    donor_lock = None
    try:
        for candidate in sorted(candidates, reverse=True):
            try:
                lease = open(os.path.join(wt, candidate[1], ".heavy", "lock"), "a")
                try:
                    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except OSError:
                    lease.close()
                    continue
            except OSError:
                continue
            donor_lock, best = lease, candidate
            break
        if donor_lock is None:
            done(seeded=None, why="same-repo copies busy")
        clone = ["/bin/cp", "-cRp"] if sys.platform == "darwin" else ["/bin/cp", "-a", "--reflink=auto"]   # GNU cp on a Linux host
        cp = subprocess.run(nice_cmd + clone + [os.path.join(wt, best[1]), tmp], capture_output=True)   # -p: mtimes kept, so a cloned git-index still matches
    finally:
        if donor_lock is not None:
            donor_lock.close()
        seed_unlock(lk)
    if cp.returncode != 0 or not os.path.isdir(tmp):
        raise RuntimeError("cp -cR exit %d: %s" % (cp.returncode, cp.stderr.decode("utf-8", "replace")[-200:]))
    t1 = time.time()
    clone_lock = open(os.path.join(tmp, ".heavy", "lock"), "a")
    fcntl.flock(clone_lock, fcntl.LOCK_EX)
    keep = set(x for x in man.decode("utf-8", "surrogateescape").split("\0") if x)
    pruned, dirs_seen = 0, []
    for d, dirs, fs in os.walk(tmp):
        rd = os.path.relpath(d, tmp)
        rd = "" if rd == "." else rd + "/"
        nd = []
        for x in dirs:
            p = os.path.join(d, x)
            if os.path.islink(p):
                if rd + x not in keep:
                    os.unlink(p); pruned += 1
                continue
            if x == "node_modules":
                removed = False
                for generated in h.get("generated_dirs", []):
                    target = os.path.join(p, generated)
                    if os.path.islink(target):
                        os.unlink(target)
                    elif os.path.isdir(target):
                        shutil.rmtree(target)
                    else:
                        continue
                    removed = True
                if removed:
                    open(os.path.join(p, ".heavy-post-needed"), "w").close()
                continue
            if not rd and x == ".heavy":
                for entry in os.listdir(p):
                    if entry in ("lock", "git-seed", "git-index"):     # git-seed state rides along with the clone
                        continue
                    target = os.path.join(p, entry)
                    if os.path.isdir(target) and not os.path.islink(target):
                        shutil.rmtree(target)
                    else:
                        os.unlink(target)
                continue
            nd.append(x)
        dirs[:] = nd
        dirs_seen.extend(os.path.join(d, x) for x in nd)
        for f in fs:
            if rd + f not in keep:
                try:
                    os.unlink(os.path.join(d, f)); pruned += 1
                except OSError:
                    pass
    for d in reversed(dirs_seen):
        if os.path.relpath(d, tmp) + "/" in keep:
            continue
        try:
            os.rmdir(d)
        except OSError:
            pass
    os.makedirs(os.path.join(tmp, ".heavy"), exist_ok=True)
    open(os.path.join(tmp, ".heavy", "source"), "w").write(h.get("root") or "")
    if h.get("owner_host"):   # the seeded copy belongs to the caller host that asked for it
        open(os.path.join(tmp, ".heavy", "owner_host"), "w").write(str(h["owner_host"]))
    elif os.path.lexists(os.path.join(tmp, ".heavy", "owner_host")):   # not the donor's owner
        os.unlink(os.path.join(tmp, ".heavy", "owner_host"))
    open(os.path.join(tmp, ".heavy", "last_used"), "w").write(str(time.time()))
    clone_lock.close()
    if os.path.lexists(dest):
        shutil.rmtree(tmp, ignore_errors=True)
        done(seeded=None, why="exists")
    os.rename(tmp, dest)
    done(seeded=best[1], cp_s=round(t1 - t0, 2), prune_s=round(time.time() - t1, 2), pruned=pruned, cp_rc=cp.returncode,
         lock_wait_s=lock_wait, lock=lock_state)
except SystemExit:
    raise
except Exception as e:
    shutil.rmtree(tmp, ignore_errors=True)
    done(seeded=None, why="error: %s" % str(e)[:200])
"""


SEEDS_DEFAULTS = {"enabled": True, "repos": None, "slot_free_mb": 50.0, "max_pack_mb": 2500.0,
                  "lock_wait_s": 600.0, "ensure_timeout_s": 1800.0, "checkout_timeout_s": 1500.0, "pack_timeout_s": 900.0, "pack_slot_wait_s": 600.0,
                  "periodic_paths": []}


def seeds_cfg(cfg):
    """routing.json `seeds`: {enabled, repos (null = every git worktree, else list of owner__repo keys), slot_free_mb
    (a seeded job whose delta is at most this skips the copy-in slot cap), max_pack_mb, periodic_paths}."""
    d = dict(SEEDS_DEFAULTS)
    d.update({k: v for k, v in ((cfg or {}).get("seeds") or {}).items() if not k.startswith("_")})
    return d


def overlay_copy_rule(cfg, host, root):
    """rule R018/R019/R022: machines.<host>.overlay_copies {enabled, repos: {key: bool}, deps,
    trees_cap_gb, tree_idle_h, release_after_s, shared_lower_repos}. For a git worktree (or a snapshot that names one) of a repository whose
    switch is on, the job gets a per-job copy ovl-<job> that the host mounts as overlay layers (clean tree of the
    commit + node_modules cache entry + a throwaway upper). -> the rule to send, or None (the normal reused copy)."""
    machine = ((cfg or {}).get("machines") or {}).get(host) or {}
    rule = machine.get("overlay_copies")
    if not isinstance(rule, dict) or rule.get("enabled") is not True or not root:
        return None
    if not seeds_cfg(cfg).get("enabled") or os.environ.get("HEAVY_SEED") == "0" or os.environ.get("HEAVY_NO_SEED"):
        return None
    key = job_repo_key(root)
    if not key or (rule.get("repos") or {}).get(key) is not True:
        return None
    out = {k: v for k, v in rule.items() if k in ("deps", "trees_cap_gb", "tree_idle_h", "release_after_s")}
    out.update(enabled=True, repo=key)
    if host == AGENT_HOME_HOST and job_queue_lane(_GATE_JOB) == "work" and key in rule.get("shared_lower_repos", []):
        out["shared_lower"] = True
    return out


def overlay_wt_name(job_id):
    return "ovl-" + re.sub(r"[^A-Za-z0-9._-]", "_", str(job_id))


SEED_MARKER = ".heavy-seed.json"


def seed_marker(root):
    """Seed interface for non-git snapshot folders (quick.py's quick-input-*): a file <root>/.heavy-seed.json
    {"worktree": "<git worktree the snapshot was built from>", "commit": "<sha, optional, default its HEAD>"} lets
    heavy check the snapshot's paths out of the mini's mirror and rsync only files whose content differs.
    -> dict or None (git roots never use a marker). The reader is in git_seed_common so an outside runner's seed uses the same rule."""
    from git_seed_common import seed_marker as read_marker
    return read_marker(root)


def commit_git_request(cfg, root, remote_ref=None, facts=None):
    """Default-OFF behaviour. Describe Git independently of checkout seed success.

    Known commit inputs must either get that commit's Git state or fail before
    their command. Dirty worktree input is not rewritten or hidden in an index.
    """
    if (cfg.get("sync", {}).get("copy_hygiene") or {}).get("git_state", "off") != "required":
        return None
    marker = seed_marker(root)
    source = marker["worktree"] if marker else root
    if not marker and not os.path.lexists(os.path.join(root, ".git")):
        if os.path.lexists(os.path.join(root, SEED_MARKER)):
            raise RuntimeError("commit Git state requires a valid snapshot seed marker: " + str(seed_marker_problem(root)))
        return None
    env = dict(os.environ, GIT_OPTIONAL_LOCKS="0", GIT_TERMINAL_PROMPT="0")
    def git(*args):
        return subprocess.run(["git", "-C", source] + list(args), env=env, capture_output=True, check=True, timeout=30).stdout.decode().strip()
    facts = facts or {}
    known = (remote_ref or {}).get("commit") or (facts.get("commit") if facts.get("ref") is not None else None) or (marker or {}).get("commit")
    try:
        sha = git("rev-parse", "--verify", (known or "HEAD") + "^{commit}")
        key = remote_ref_mirror_key(source, sha) if remote_ref else mirror_key(project_git.remote_url(source), source)
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        raise RuntimeError("commit Git state cannot resolve source commit/origin (%s)" % type(error).__name__) from error
    if not re.fullmatch(r"[0-9a-f]{40}", sha):
        raise RuntimeError("commit Git state requires a SHA1 commit")
    request = dict(commit=sha, mirror=key + ".git", snapshot=bool(marker))
    refs = git("for-each-ref", "--format=%(refname) %(objectname)", "refs/remotes/origin/")
    if refs:
        request["refs"] = dict(line.split(" ", 1) for line in refs.splitlines())
    return request


def seed_marker_problem(root):
    """Explain invalid snapshot markers after Git seed fails; do not change seed selection."""
    if os.path.lexists(os.path.join(root, ".git")):
        return None
    try:
        probe = subprocess.run(["git", "-C", root, "rev-parse", "--is-inside-work-tree"],
                               capture_output=True, timeout=20, env=dict(os.environ, GIT_OPTIONAL_LOCKS="0"))
        if probe.returncode == 0 and probe.stdout.strip() == b"true":
            return None
    except (OSError, subprocess.SubprocessError):
        pass
    path = os.path.join(root, SEED_MARKER)
    try:
        with open(path) as stream:
            marker = json.load(stream)
    except FileNotFoundError:
        return "seed marker missing at %s" % path
    except (OSError, ValueError, TypeError):
        return "seed marker invalid or unreadable at %s" % path
    if not isinstance(marker, dict) or not isinstance(marker.get("worktree"), str) or not marker["worktree"]:
        return "seed marker has no worktree at %s" % path
    worktree = os.path.realpath(marker["worktree"])
    if not os.path.isdir(worktree):
        return "marker worktree missing at %s" % worktree
    if not os.path.lexists(os.path.join(worktree, ".git")):
        return "marker worktree %s is not a git checkout" % worktree
    try:
        probe = subprocess.run(["git", "-C", worktree, "rev-parse", "--is-inside-work-tree"],
                               capture_output=True, timeout=20, env=dict(os.environ, GIT_OPTIONAL_LOCKS="0"))
        if probe.returncode != 0 or probe.stdout.strip() != b"true":
            return "marker worktree %s is not a git checkout" % worktree
    except (OSError, subprocess.SubprocessError):
        return "marker worktree %s is not a git checkout" % worktree
    commit = marker.get("commit")
    if commit is not None and not re.fullmatch(r"[0-9a-f]{40}", str(commit)):
        return "seed marker has invalid commit at %s" % path
    from git_seed_common import marker_unsigned_problem
    return marker_unsigned_problem(root)


def capability_probes(cfg, host_roles=None):
    """routing.json capability_probes: {name: {"cmd": shell command run on the mini with $BASE, "repos": [mirror keys],
    "classes": [job classes, optional]}}. A host whose probe fails is excluded from that repo's jobs."""
    out = {}
    for name, spec in ((cfg or {}).get("capability_probes") or {}).items():
        if name.startswith("_") or not isinstance(spec, dict) or not spec.get("cmd"):
            continue
        role = spec.get("host_role")
        if role and host_roles is not None and role not in host_roles:
            continue
        out[name] = spec
    if pin := _GATE_JOB.get("node_pin"):
        out["node@" + pin] = node_need.node_probe(pin)
    return out


def job_repo_key(root):
    """mirror key of the git worktree (or snapshot marker) at root, or None."""
    try:
        marker = seed_marker(root)
        src = marker["worktree"] if marker else root
        if not os.path.lexists(os.path.join(src, ".git")):
            return None
        url = project_git.remote_url(src)
        return mirror_key(url, src) if url else None
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


CAPABILITY_REQUIREMENTS = frozenset(("docker", "browser", "java", "node", "node22-path", "git-lfs", "headed-session", "gui_session") + SITE_REQUIREMENTS)


def infer_capability_requirements(cmd, resource_kind, needs_docker, explicit=()):
    """Conservative inference; indirect tools must be declared with --requires."""
    required = set(explicit)
    if needs_docker:
        required.add("docker")
    if resource_kind == "browser":
        required.add("browser")
    patterns = {
        "java": r"(?<![\w.-])(?:java|javac|mvn|gradle|gradlew)(?=$|[\s/;&|()])",
        "node22-path": r"/opt/homebrew/opt/node@22(?:/|\b)|\btest_asset_verify\b",
        "git-lfs": r"(?<![\w.-])git[ \t]+lfs(?:[ \t]|$)|\btest-skills\b",
    }
    for name, pattern in patterns.items():
        if re.search(pattern, cmd, re.I):
            required.add(name)
    return required


def command_matches_rule(command, spec):
    patterns = spec.get("match_any") or []
    if patterns and not any(re.search(pattern, command or "", re.I) for pattern in patterns):
        return False
    flags = spec.get("plan_flags") or {}
    if not flags:
        return True
    try:
        args = shlex.split(command)
        source = args[-1]
        match = re.search(r"Buffer\.from\('([A-Za-z0-9+/=]+)','base64'\)", source)
        if not match or len(match.group(1)) > 2_000_000:
            return True
        packed = base64.b64decode(match.group(1), validate=True)
        stream = zlib.decompressobj()
        decoded = stream.decompress(packed, 8_000_001)
        if len(decoded) > 8_000_000 or not stream.eof:
            return True
        plan = json.loads(decoded)
        return all(plan.get(key) == value for key, value in flags.items())
    except (ValueError, IndexError, TypeError, AttributeError, zlib.error):
        return True


def required_capabilities(root, cls, cfg, requirements=(), command=""):
    key = job_repo_key(root) if root else None
    names = []
    for name, spec in capability_probes(cfg).items():
        repos, classes, needs = spec.get("repos") or [], spec.get("classes") or [], spec.get("requires_any") or []
        matches = spec.get("match_any") or []
        if "node_pin" in spec:
            if spec["node_pin"] == _GATE_JOB.get("node_pin"):
                names.append(name)
                _STRICT_CAPS.add(name)
            continue
        if repos and key not in repos:
            continue
        if classes and cls not in classes:
            continue
        if spec.get("select") == "any":
            # Required when the caller declares it (--requires) OR the command names it
            declared = bool(set(needs).intersection(requirements))
            named = (not spec.get("match_repos") or key in spec["match_repos"]) and any(re.search(pattern, command or "", re.I) for pattern in matches)
            if not (declared or named):
                continue
            names.append(name)
            if spec.get("strict"):
                _STRICT_CAPS.add(name)
            continue
        if not command_matches_rule(command, spec):
            continue
        if needs:
            if not set(needs).intersection(requirements):
                continue
        elif not repos and not matches:
            # A status-only check with no selector never affects placement.
            continue
        names.append(name)
    return names


_STRICT_CAPS = set()      # required capabilities that must be KNOWN ok (unknown or pending = refused)


def job_capability_block(probe, job):
    return (node_requirement_block(job.get("node_requirement"), probe)
            or capability_block(probe, job_capabilities(job, (probe or {}).get("platform"))))


def capability_block(p, names):
    return placement_capability_block(p, names, _STRICT_CAPS)


def seedable(root, cfg):
    """True when a copy-in of root would go through the Git mirror (so placement need not avoid a host whose copy-in
    slots are all held: a seeded job ships only its delta and skips the slot cap)."""
    sc = seeds_cfg(cfg)
    if not sc["enabled"] or os.environ.get("HEAVY_SEED") == "0" or os.environ.get("HEAVY_NO_SEED"):
        return False
    marker = seed_marker(root)
    src = marker["worktree"] if marker else root
    if not os.path.lexists(os.path.join(src, ".git")):
        return False
    if sc["repos"] is None:
        return True
    try:
        return mirror_key(project_git.remote_url(src), src) in sc["repos"]
    except (OSError, ValueError, subprocess.SubprocessError):
        return False


def source_origin(url, root, max_hops=3):
    """Follow local clone origins without contacting a remote or following an unbounded chain."""
    from urllib.parse import urlsplit, unquote
    seen = set()
    for hop in range(max_hops + 1):
        url = url.strip()
        if url.startswith("file://"):
            parsed = urlsplit(url)
            if parsed.netloc not in ("", "localhost"):
                raise ValueError("non-local file origin")
            path = unquote(parsed.path)
        elif re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*://|^[^/]+@[^/]+:|^[^/:]+:", url):
            return url
        else:
            path = url
        if not path:
            raise ValueError("empty local origin")
        path = os.path.realpath(os.path.join(root, path))
        if path in seen or hop == max_hops:
            raise ValueError("local origin cycle or hop limit")
        seen.add(path)
        url = project_git.remote_url(path)
        root = path


def command_platform(root, command, cfg, explicit=None):
    """Config requirements apply before any outside start."""
    key = job_repo_key(root)
    required = {rule["os"] for rule in cfg.get("command_platforms", [])
                if (not rule.get("repos") or key in rule["repos"]) and command_matches_rule(command, rule)}
    if explicit:
        required.add(explicit)
    if len(required) > 1:
        raise ValueError("command platform conflicts with --os / COMPUTE_OS")
    return next(iter(required), None)


def mirror_key(url, root=None):
    """origin URL -> <owner>__<repo> (https://github.com/o/r.git, git@github.com:o/r.git, ssh://git@host/o/r, /local/path/r)."""
    if root is not None:
        url = source_origin(url, root)
    path = re.sub(r"^[a-z+]+://[^/]+/", "", url.strip())
    path = re.sub(r"^[^@/]+@[^:/]+:", "", path)
    parts = [p for p in path.rstrip("/").split("/") if p]
    if not parts:
        raise ValueError("origin URL has no path")
    repo = re.sub(r"\.git$", "", parts[-1])
    owner = parts[-2] if len(parts) > 1 else "local"
    key = "%s__%s" % (owner, repo)
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,80}__[A-Za-z0-9._-]{1,120}", key) or ".." in key:
        raise ValueError("origin URL not usable as a mirror key: %s" % url)
    return key


def remote_ref_mirror_key(root, commit, git=None, *, scrubbed=False):
    """Prefer an upstream mirror, then the declared repository or the caller's Git store."""
    try:
        url = git("remote", "get-url", "origin") if git else project_git.remote_url(root, scrubbed=scrubbed)
        return mirror_key(url, root)
    except (OSError, ValueError, subprocess.SubprocessError):
        return fallback_mirror_key(repo_key(root), commit, gate_identity(os.environ, {}).get("repo", ""))


def seed_sources_for(root):
    """Pro worktree paths of root's repo (git worktree list; read-only), root first."""
    out = [root]
    try:
        env = dict(os.environ, GIT_OPTIONAL_LOCKS="0")
        r = subprocess.run(["git", "-C", root, "worktree", "list", "--porcelain"], capture_output=True, text=True, env=env, timeout=10)
        for l in r.stdout.splitlines():
            if l.startswith("worktree "):
                p = l[9:].strip()
                out += [p, os.path.realpath(p)]
    except Exception:
        pass
    return list(dict.fromkeys(out))


def class_prefer(cls, cfg):
    return list(cfg["classes"].get(cls, {}).get("prefer", []))


def repo_key(root):
    """Shared git dir of root (same for every worktree of one repo); root itself when not a git checkout."""
    g = os.path.join(root, ".git")
    try:
        if os.path.isdir(g):
            return os.path.realpath(g)
        line = open(g).read().strip()
        if line.startswith("gitdir:"):
            gd = os.path.join(root, line[7:].strip())
            cd = os.path.join(gd, "commondir")
            if os.path.isfile(cd):
                return os.path.realpath(os.path.join(gd, open(cd).read().strip()))
            return os.path.realpath(gd)
    except OSError:
        pass
    return os.path.realpath(root)


# ====================== busy% placement ======================
BUSY_DEFAULTS = {"enabled": True, "mini_busy_threshold": 80, "pro_busy_threshold": 70, "tie_window": 10,
                 "burst_penalty_s": 30, "cache_s": 10, "burst_points": {"heavy": 10, "medium": 6, "browser": 6, "quick": 3}}


def busy_cfg(cfg):
    d = dict(BUSY_DEFAULTS)
    d.update({k: v for k, v in (cfg.get("busy") or {}).items() if not k.startswith("_")})
    return d


def busy_of(load1, cores, mem_free_pct, cpu_pct=None, pressure_lvl=None, parts=None):
    """busy% = max(cpu utilisation, memory used, load1 / (1.5 x cores)); memory unknown -> no memory term.
    cpu_pct None (unmeasured) -> the old load1 / cores estimate. macOS load counts runnable threads, so it runs
    well above real CPU use; with a measured cpu_pct it only guards at 1.5x cores.
    pressure_lvl (kern.memorystatus_vm_pressure_level): 4 critical -> busy 100, 2 warn -> +10 (not a block).
    -> (busy, cpu, mem); parts (a dict) gets every component for the job log."""
    n = max(int(cores or 1), 1)
    load1 = float(load1)
    measured = cpu_pct is not None and cpu_pct >= 0
    cpu = float(cpu_pct) if measured else 100.0 * load1 / n
    load = 100.0 * load1 / (n * 1.5) if measured else 0.0
    mem = 100.0 - mem_free_pct if mem_free_pct is not None and mem_free_pct >= 0 else 0.0
    busy = max(cpu, mem, load)
    pen = 0.0
    if pressure_lvl is not None and pressure_lvl >= 4:
        busy = max(busy, 100.0)
    elif pressure_lvl is not None and pressure_lvl >= 2:
        pen = 10.0
        busy += pen
    if parts is not None:
        parts.update({"cpu": round(cpu, 1), "mem": round(mem, 1), "load": round(load, 1),
                      "cpu_src": parts.get("cpu_src") or ("measured" if measured else "load1")})
        if pressure_lvl is not None:
            parts["pressure"] = pressure_lvl
        if pen:
            parts["mem_pen"] = pen
    return round(busy, 1), round(max(cpu, load), 1), round(mem, 1)


BUSY_PARTS = {}      # host -> components of its last busy% (cpu, mem, load, pressure, cpu_src), logged as busy_parts


def mini_busy(name, cfg, *, cached_only=False):
    """Return (busy, cpu, mem) from a host probe. Caller telemetry may use a recent cache entry."""
    if cached_only:
        row = _read_probe_cache(probe_cache_file(name, cfg))
        p = row.get("p") if row and time.time() - row.get("_t", 0) < PROBE_STALE_OK_S else None
    else:
        try:
            p = cached_probe(name, cfg, ttl=busy_cfg(cfg)["cache_s"])
        except TypeError:                     # a test stub without ttl
            p = cached_probe(name, cfg)
    if not p or not p.get("load"):
        return None
    n = p.get("ncpu") or cfg["machines"][name].get("cores", 10)
    cb = p.get("cpu_busy")
    cpu = 100.0 * float(cb) / max(int(n or 1), 1) if isinstance(cb, (int, float)) and cb >= 0 else None
    parts = {}
    b = busy_of(p["load"][0], n, p.get("mem_free_pct", -1), cpu_pct=cpu, parts=parts)
    BUSY_PARTS[name] = parts
    return b


_MACH = {}


def _host_cpu_ticks():
    """Cumulative host CPU ticks [user, system, idle, nice] from mach host_statistics(HOST_CPU_LOAD_INFO), or None."""
    if not is_mac():
        return None
    try:
        import ctypes, ctypes.util
        lib = _MACH.get("lib")
        if lib is None:
            lib = ctypes.CDLL(ctypes.util.find_library("System") or "/usr/lib/libSystem.B.dylib")
            lib.mach_host_self.restype = ctypes.c_uint
            lib.host_statistics.argtypes = [ctypes.c_uint, ctypes.c_int, ctypes.POINTER(ctypes.c_uint),
                                            ctypes.POINTER(ctypes.c_uint)]
            lib.host_statistics.restype = ctypes.c_int
            _MACH["lib"] = lib
        host = lib.mach_host_self()
        buf, cnt = (ctypes.c_uint * 4)(), ctypes.c_uint(4)
        kr = lib.host_statistics(host, 3, buf, ctypes.byref(cnt))       # 3 = HOST_CPU_LOAD_INFO, 4 = CPU_STATE_MAX
        try:
            lib.mach_port_deallocate(ctypes.c_uint.in_dll(lib, "mach_task_self_"), host)
        except Exception:
            pass
        if kr != 0 or cnt.value < 4:
            return None
        return [int(x) for x in buf]
    except Exception:
        return None


def _cpu_from_ticks(prev, cur):
    """busy% between two tick samples (32-bit counters may wrap), or None when no time passed."""
    d = [(c - p) % 2 ** 32 for p, c in zip(prev, cur)]
    total = sum(d)
    if total <= 0:
        return None
    return 100.0 * (d[0] + d[1] + d[3]) / total


def _iostat_cpu():
    """busy% over 1s from iostat (100 - idle of the second sample), or None."""
    if not is_mac():
        return None
    try:
        out = subprocess.run(["/usr/sbin/iostat", "-n", "0", "-c", "2", "-w", "1"], capture_output=True,
                             text=True, timeout=6).stdout.strip().splitlines()
        hdr = out[1].split()
        return max(0.0, min(100.0, 100.0 - float(out[-1].split()[hdr.index("id")])))
    except Exception:
        return None


def _pro_pressure_level():
    if not is_mac():
        return None
    try:
        return int(subprocess.run(["/usr/sbin/sysctl", "-n", "kern.memorystatus_vm_pressure_level"],
                                  capture_output=True, text=True, timeout=5).stdout.split()[0])
    except Exception:
        return None


def pro_cpu_pct(prev=None, now=None, ewma_s=30.0):
    """-> (cpu%, state, src): host CPU utilisation smoothed with a ~ewma_s EWMA. prev is the state saved last
    time ({"ticks", "t", "ewma"}). Ticks via ctypes; iostat when that fails; (None, {}, None) when both fail."""
    now = time.time() if now is None else now
    prev = prev if isinstance(prev, dict) else {}
    ticks, inst, src = _host_cpu_ticks(), None, "ticks"
    if ticks is not None:
        pt, dt = prev.get("ticks"), now - float(prev.get("t") or 0)
        if isinstance(pt, list) and len(pt) == 4 and 0.5 < dt <= 120:
            inst = _cpu_from_ticks(pt, ticks)
        if inst is None:                  # first sample: measure over a short window
            time.sleep(0.5)
            t2 = _host_cpu_ticks()
            inst = _cpu_from_ticks(ticks, t2) if t2 else None
            ticks, now = (t2, time.time()) if t2 else (ticks, now)
    if inst is None:
        inst, src, ticks = _iostat_cpu(), "iostat", None
    if inst is None:
        return None, {}, None
    pe, dt = prev.get("ewma"), now - float(prev.get("t") or 0)
    if isinstance(pe, (int, float)) and 0 < dt <= 120:
        a = 1.0 - math.exp(-dt / float(ewma_s))
        inst = pe + a * (inst - pe)
    st = {"t": now, "ewma": round(inst, 2)}
    if ticks is not None:
        st["ticks"] = ticks
    return round(inst, 1), st, src


def pro_busy(cfg):
    """Same measure on the Pro, locally: host CPU utilisation (EWMA ~30s), 100 - kern.memorystatus_level and
    kern.memorystatus_vm_pressure_level, load1 only as a 1.5x-cores guard (cached busy.cache_s). Never raises."""
    f = os.path.join(CACHE, "busy-pro.json")
    j = {}
    try:
        j = json.load(open(f))
        if time.time() - j["_t"] < busy_cfg(cfg)["cache_s"]:
            if j.get("parts"):
                BUSY_PARTS[LOCAL_HOST] = j["parts"]
            return tuple(j["b"])
    except Exception:
        pass
    load1, cores = os.getloadavg()[0], os.cpu_count() or 14
    try:
        _, lvl = pro_mem_avail_gb()
        cpu, st, src = pro_cpu_pct(j.get("cpu") if isinstance(j, dict) else None)
        parts = {"cpu_src": src or "load1"}
        b = busy_of(load1, cores, lvl if lvl is not None else -1, cpu_pct=cpu, pressure_lvl=_pro_pressure_level(),
                    parts=parts)
    except Exception:                     # last resort: the old load1 / cores formula
        st, parts = {}, {"cpu_src": "load1"}
        b = busy_of(load1, cores, -1, parts=parts)
    BUSY_PARTS[LOCAL_HOST] = parts
    try:
        ensure_cache()
        write_json_atomic(f, {"_t": time.time(), "b": list(b), "cpu": st, "parts": parts})
    except Exception:
        pass
    return b


def _picks_file():
    return os.path.join(CACHE, "recent-picks.json")


def recent_picks():
    try:
        return json.load(open(_picks_file()))
    except Exception:
        return []


def record_pick(host, kind, repo, cfg):
    """Burst guard + affinity memory: [t, host, points, repo, kind], kept 6h (max 400)."""
    pts = float((busy_cfg(cfg).get("burst_points") or {}).get(kind, 5))
    try:
        ensure_cache()
        with state_open(_picks_file() + ".lock") as lk:
            fcntl.flock(lk, fcntl.LOCK_EX)
            now = time.time()
            p = [x for x in recent_picks() if now - x[0] < 6 * 3600][-399:]
            p.append([now, host, pts, repo, kind])
            write_json_atomic(_picks_file(), p)
    except Exception:
        pass


def burst_pts(host, cfg, picks=None):
    bc = busy_cfg(cfg)
    now = time.time()
    return sum(x[2] for x in (recent_picks() if picks is None else picks) if x[1] == host and now - x[0] < bc["burst_penalty_s"])


def busy_snapshot(cfg, *, cached_only=False):
    """{host: busy%} for every mini (None = unreachable) and the Pro, plus {host: burst points} where nonzero."""
    picks = recent_picks()
    out, burst = {}, {}
    for h in cfg["machines"]:
        b = mini_busy(h, cfg, cached_only=cached_only)
        out[h] = b[0] if b else None
    out[LOCAL_HOST] = pro_busy(cfg)[0]
    for h in out:
        bp = burst_pts(h, cfg, picks)
        if bp:
            burst[h] = bp
        if out[h] is not None and BUSY_PARTS.get(h):
            BUSY_PARTS[h]["burst"] = bp
    return out, burst


# ====================== host selection ======================
def probe_cache_file(name, cfg):
    m = cfg["machines"][name]
    identity = [m.get("ssh_host", name), m.get("ssh_opts", [])]
    scope, pin = capability_cache_scope(), _GATE_JOB.get("node_pin")
    if scope != "live" or pin:
        identity.extend((scope, pin) if pin else (scope,))
    setting = gate_storage_rule(m)
    if setting:
        identity.append(setting["base_dir"])
    key = hashlib.sha1(json.dumps(identity).encode()).hexdigest()[:8]
    return os.path.join(CACHE, "probe-%s-%s.json" % (name, key))


def cached_swap_pressure(name, cfg, probe):
    try:
        machine = cfg["machines"][name]
        key = hashlib.sha1(json.dumps([machine.get("ssh_host", name), machine.get("ssh_opts", []),
                                       None, None]).encode()).hexdigest()[:12]
        with open(os.path.join(CACHE, "gate-%s-%s.json" % (name, key))) as stream:
            entry = json.load(stream)
        if time.time() - entry.get("_t", 0) > 300 or not entry.get("s", {}).get("known"):
            return False
        return not mini_memory_guard(name, probe, cfg, state=entry["s"])[0]
    except (OSError, ValueError, KeyError, TypeError):
        return False


def last_probe_pressure(name, cfg):
    try:
        with open(probe_cache_file(name, cfg)) as stream:
            cached = json.load(stream)
        if time.time() - cached.get("good_t", cached.get("_t", 0)) > 300:
            return False
        p = cached.get("p") or cached.get("last_good") or {}
        cores = p.get("ncpu") or cfg["machines"][name].get("cores", 10)
        memory = p.get("mem_free_pct", -1)
        return (0 <= memory < MEMORY_GUARD["min_mem_free_pct"] or bool(p.get("load") and p["load"][0] >= cores)
                or cached_swap_pressure(name, cfg, p))
    except (OSError, ValueError, KeyError, TypeError):
        return False


def mark_down(name, cfg):
    ensure_cache()
    path = probe_cache_file(name, cfg)
    try:
        with open(path) as stream:
            previous = json.load(stream)
    except (OSError, ValueError):
        previous = {}
    write_json_atomic(path, {"_t": time.time(), "p": None,
                             "last_good": previous.get("p") or previous.get("last_good"),
                             "gate_verdicts": previous.get("gate_verdicts"),
                             "good_t": previous.get("good_t", previous.get("_t", 0))})


PROBE_FRESH_COLLAPSE_S = gate_admission.PROBE_FRESH_COLLAPSE_S      # a fresh=True request still reuses a probe younger than this
PROBE_STALE_OK_S = 90           # while another client refreshes, a cached probe up to this age is served as is
PROBE_WAIT_FOR_HOLDER_S = 5    # with no usable cache, wait this long for the refreshing client's result


def _read_probe_cache(cf):
    try:
        with open(cf) as stream:
            return json.load(stream)
    except (OSError, ValueError):
        return None


def busy_over_recent_ticks(probe, previous):
    """Use the closest real CPU-tick interval to ten seconds, without adding probe delay."""
    record = probe.get("cpu_tick_sample")
    old = list((previous or {}).get("cpu_tick_history") or ())
    if not isinstance(record, list) or len(record) != 2:
        return
    stamp, ticks = record
    cores = probe.get("ncpu")
    if not isinstance(cores, (int, float)) or cores <= 0 or not isinstance(ticks, list) or len(ticks) != 4:
        return
    history = [(at, sample) for at, sample in old if 0 < stamp - at <= 30 and len(sample) == 4]
    window = min((row for row in history if stamp - row[0] >= 3),
                 key=lambda row: abs(stamp - row[0] - 10), default=None)
    if window:
        at, sample = window
        delta = [(current - before) % (2 ** 32) for current, before in zip(ticks, sample)]
        total = sum(delta)
        if total and total < cores * (stamp - at) * 1000:
            probe["cpu_busy"] = cores * (total - delta[2]) / total
            probe["cpu_at"] = stamp
            probe["cpu_tick_interval_s"] = round(stamp - at, 3)
    # Final admission can probe many times in one second. Keep a time span, not eight consecutive probes.
    if not history or stamp - history[-1][0] >= 1:
        history.append((stamp, ticks))
    probe["cpu_tick_history"] = history[-16:]


def cached_probe(name, cfg, fresh=False, ttl=None):
    """Health check, cached and single-flight. Without it, ~48 waiting clients each
    ran their own ssh probe every poll (5 s TTL, no lock; fresh=True bypassed the cache), ~230 heavy processes and
    load 24 on the 14-core Pro, probes timed out locally and healthy minis showed UNREACHABLE. Now one client per
    host refreshes under a flock (others read the cache, up to PROBE_STALE_OK_S old, or wait for the holder);
    Up results live for probe_cache_s (12 s). The backend retries a failed probe directly. Down results
    live for down_cache_s so a single transport failure can be checked again within seconds."""
    if host_excluded(name, cfg):
        return None
    backend = gate_backend(name, cfg)
    ensure_cache()
    cf = probe_cache_file(name, cfg)
    ttl_up = float(ttl or cfg.get("probe_cache_s", 12))
    ttl_down = float(cfg.get("down_cache_s", 5))

    def usable(j, limit):
        return (j is not None and "_t" in j and time.time() - j["_t"] < limit
                and not (isinstance(backend, SSHBackend) and j.get("p")
                         and j["p"].get("_runner_digest") != backend.runner_digest))

    j = _read_probe_cache(cf)
    limit = (ttl_up if j and j.get("p") else ttl_down)
    if j is not None and not j.get("p") and "retried" not in j:
        limit = 0        # a "down" entry from a pre-retry client (its probe timed out on the loaded Pro) is not trusted
    if fresh:
        limit = min(limit, PROBE_FRESH_COLLAPSE_S)
    if usable(j, limit):
        return j["p"]
    lock = state_open(cf + ".refresh.lock")
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            # another client is probing this host right now
            if j is not None and j.get("p") and usable(j, PROBE_STALE_OK_S):
                return j["p"]
            started = time.time()
            while time.time() - started < PROBE_WAIT_FOR_HOLDER_S:
                time.sleep(0.5)
                k = _read_probe_cache(cf)
                if k is not None and k.get("_t", 0) > (j or {}).get("_t", 0) and usable(k, ttl_up if k.get("p") else ttl_down):
                    return k["p"]
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break                      # holder is gone without writing: probe ourselves
                except BlockingIOError:
                    continue
            else:
                return j["p"] if usable(j, PROBE_STALE_OK_S) else None
        k = _read_probe_cache(cf)             # double-check under the lock
        if k is not None and k.get("_t", 0) > (j or {}).get("_t", 0) and usable(k, ttl_up if k.get("p") else ttl_down):
            return k["p"]
        try:
            p = backend.probe()
        except (OSError, subprocess.SubprocessError, RuntimeError) as error:
            queue_note("ssh placement unavailable host=%s operation=probe error_type=%s; keeping request queued" %
                       (name, type(error).__name__), {})
            p = None
        if isinstance(p, dict):
            p["_probe_t"] = time.time()          # lets the idle gate charge jobs placed after this sample
            if isinstance(backend, SSHBackend):
                p["_runner_digest"] = backend.runner_digest
        try:
            previous = _read_probe_cache(cf) or {}
            if isinstance(p, dict):
                busy_over_recent_ticks(p, previous.get("p") or previous.get("last_good"))
                if "cpu_tick_interval_s" not in p and type(p.get("cpu_now")) in (int, float) and p["cpu_now"] >= 0:
                    p["cpu_busy"] = p["cpu_now"]
            last_good = p or previous.get("p") or previous.get("last_good")
            write_json_atomic(cf, {"_t": time.time(), "p": p, "last_good": last_good,
                                   "gate_verdicts": merge_gate_verdicts(p, previous, p["_probe_t"] if p else time.time()),
                                   "fail_streak": 0 if p else (int(previous.get("fail_streak", 0)) + 1 if not previous.get("p") else 1),
                                   "good_t": time.time() if p else previous.get("good_t", previous.get("_t", 0)),
                                   "by": os.getpid(), "retried": p is None})
        except Exception:
            pass
        return p
    finally:
        try:
            fcntl.flock(lock, fcntl.LOCK_UN)
        except OSError:
            pass
        lock.close()


def admit_on_cpu(name, p, cfg):
    """machines.<x>.admit_on "cpu": admission reads the measured CPU busy (the 1 s
    sample) where it would read load1. On a laptop load1 was 65-82 with 49 % real idle: a land tool kept
    about 16 Python processes runnable at 0 % CPU and mediaanalysisd ran; every job was refused by load1. CI runs at
    nice 10 there, and the memory line and disk floor stay. -> the probe to admit with (a copy; p is not changed)."""
    machine = (cfg.get("machines") or {}).get(name) or {}
    if not p or machine.get("admit_on") != "cpu":
        return p
    busy = p.get("cpu_busy")
    if not isinstance(busy, (int, float)) or isinstance(busy, bool) or not p.get("load"):
        return p
    out = dict(p)
    out["load"] = [float(busy)] + list(p["load"][1:])
    out["load_raw"] = list(p["load"])
    return out


def admission_probe(name, cfg, fresh=False):
    return admit_on_cpu(name, cached_probe(name, cfg, fresh=fresh), cfg)


# ====================== free-disk gate ======================
DISK_DEFAULTS = {"enabled": True, "min_free_gb": 15, "hard_floor_gb": 8, "cache_s": 45}


def disk_cfg(cfg):
    d = dict(DISK_DEFAULTS)
    d.update({k: v for k, v in (cfg.get("disk") or {}).items() if not k.startswith("_")})
    return d


def disk_free_from_df(text, min_inode_free_pct=10.0):
    """-> the lowest free GB in `df -Pk` lines; 0.0 when an `df -Pi` line after INODES has under min_inode_free_pct
    free inodes. None when no line parses."""
    space, inodes = text.split("INODES", 1) if "INODES" in text else (text, "")
    free = []
    for line in space.strip().splitlines():
        parts = line.split()
        if len(parts) >= 4 and parts[3].isdigit():
            free.append(int(parts[3]) / 1048576.0)
    if not free:
        return None
    for line in inodes.strip().splitlines():
        parts = line.split()
        if len(parts) >= 4 and parts[1].isdigit() and parts[3].isdigit() and int(parts[1]) > 0:
            if 100.0 * int(parts[3]) / int(parts[1]) < min_inode_free_pct:
                return 0.0
    return round(min(free), 1)


def mini_free_gb(name, cfg):
    """free GB on the mini's home (data) volume, one ssh df over the mux, cached disk.cache_s; None = unknown (fail open)."""
    f = os.path.join(CACHE, "disk-" + os.path.basename(probe_cache_file(name, cfg)))
    ttl = float(disk_cfg(cfg)["cache_s"])

    def cached():
        try:
            j = json.load(open(f))
            if time.time() - j["_t"] < ttl:
                return True, j["gb"]
        except Exception:
            pass
        return False, None

    ok, gb = cached()
    if ok:
        return gb
    ensure_cache()
    with state_open(f + ".lock") as lock:          # single-flight df per host (waiting clients herded here too)
        fcntl.flock(lock, fcntl.LOCK_EX)
        ok, gb = cached()
        if ok:
            return gb
        gb = None
        try:
            linux = host_platform(name, cfg) == "linux"
            # A Linux host also reports the job-root folder (/var/tmp) and /tmp, by space and by
            # inodes. A /tmp tmpfs once ran out of inodes (83 %) with 2.9 GB used, and a gate failed with ENOSPC.
            # The lowest free space counts; under disk.min_inode_free_pct (10) free inodes on one of them = 0 GB.
            command = ("/bin/df -Pk ~ /var/tmp /tmp | /usr/bin/tail -n +2; echo INODES; /bin/df -Pi /var/tmp /tmp | /usr/bin/tail -n +2"
                       if linux else "/bin/df -Pk ~ | /usr/bin/tail -1")
            backend = backend_for(name, cfg)
            transport = {"lane": "probe"} if name == LEGACY_OWNER else {}
            r = backend._ssh(command, timeout=8, **transport)
            if r.returncode == 0:
                gb = disk_free_from_df(r.stdout, float(disk_cfg(cfg).get("min_inode_free_pct", 10)))
        except Exception:
            gb = None
        try:
            write_json_atomic(f, {"_t": time.time(), "gb": gb})
        except Exception:
            pass
        return gb


# Reserve room for the job copy on the host's internal disk.
GATE_DEFAULTS = {"enabled": True, "cache_s": 30, "err_cache_s": 10, "remote_internal_floor_gb": 25,
                 "local_floor_gb": 100, "min_need_gb": 0.5,
                 "default_need_gb": {"quick": 2, "medium": 5, "heavy": 5, "browser": 5},
                 "history_n": 20, "min_samples": 5, "percentile": 90}
_GATE_JOB = {}      # candidate identity and resource needs; empty = report-only (status)


def gate_cfg(cfg):
    d = dict(GATE_DEFAULTS)
    d["default_need_gb"] = dict(GATE_DEFAULTS["default_need_gb"])
    for k, v in (cfg.get("disk_gate") or {}).items():
        if k.startswith("_"):
            continue
        if k == "default_need_gb" and isinstance(v, dict):
            d[k].update(v)
        else:
            d[k] = v
    return d


def _pctl(vals, p):
    s = sorted(vals)
    i = max(0, min(len(s) - 1, int((float(p) * len(s) + 99) // 100) - 1))
    return s[i]


def need_gb(kind, cfg):
    """p90 disk_gb of the last history_n finished jobs of this kind (jobs-timing.log tail), else the default."""
    gc = gate_cfg(cfg)
    dflt = float(gc["default_need_gb"].get(kind, gc["default_need_gb"].get("medium", 5)))
    vals = []
    try:
        lines = log_rotation.newest(TIMING_LOG, 2 << 20).decode("utf-8", "replace").splitlines()
        for l in reversed(lines):
            if '"disk_gb": ' not in l:
                continue
            try:
                t = json.loads(l)
            except ValueError:
                continue
            if t.get("kind") == kind and isinstance(t.get("disk_gb"), (int, float)):
                vals.append(float(t["disk_gb"]))
                if len(vals) >= int(gc["history_n"]):
                    break
    except OSError:
        pass
    if len(vals) < int(gc["min_samples"]):
        return dflt
    return round(max(float(gc["min_need_gb"]), _pctl(vals, gc["percentile"])), 2)


# The minis' stock sshd is launchd inetd-mode with
# Instances=42; launchd refuses the 43rd concurrent connection and ssh exits 255 with one of these lines BEFORE
# authentication, so the remote command never ran and a retry cannot double-run a job.
_SSH_PREAUTH_RE = re.compile(r"^(?:ssh: )?(?:kex_exchange_identification|ssh_exchange_identification):"
                             r"|^connection (?:reset|closed) by \S+ port \d+\s*$", re.M)
SSH_PREAUTH_BACKOFF_S = (1.0, 3.0, 6.0)      # waits before attempts 2..4 (plus 0-1 s jitter)
COPYBACK_BACKOFF_S = (0, 3, 8, 20)           # copy-back attempts 1..4 (plus 0-1 s jitter before 2..4)
COPYBACK_TRANSPORT_RC = (255, 10, 12, 30, 35)  # ssh 255; rsync socket / protocol / timeout errors
RSYNC_ATTEMPT_TIMEOUT_S = 20 * 60


def copy_in_backoff(job):
    """The copy-in attempts of a job. A timing-sensitive (whole-host) job gets one attempt. Its mini is
    closed to other jobs while it holds it, so a failed copy-in gives the mini back at once: the job goes back to the
    queue (the next pass sends `requeue`) instead of holding the mini through 4 attempts."""
    if (((job or {}).get("peak") or {}).get("timing_sensitive")):
        return COPYBACK_BACKOFF_S[:1]
    return COPYBACK_BACKOFF_S


def fresh_sync_cfg(cfg):
    """The sync settings as they are NOW (routing.json), so a copy-in retry uses a limit an operator raised while
    the job waited; the job's cfg if the config cannot be read."""
    try:
        return (load_cfg().get("sync") or {})
    except Exception:
        return (cfg or {}).get("sync") or {}


def rsync_io_timeout(cfg):
    try:
        return max(1, int(fresh_sync_cfg(cfg).get("rsync_io_timeout_s", 120)))
    except (TypeError, ValueError, AttributeError):
        return 120


def copyin_idle(cfg):
    """The idle limit of a copy-in rsync (sync.copyin_idle_s, default 180; 0 = none), read fresh for every call. Before,
    the git-seed and remote-ref pack shipping of a pack under seeds.slot_free_mb used a fixed 180 s and printed no
    progress, so a slow link ended it as exit 30 (one job lost its copy-ins for 40 min)."""
    try:
        return float(fresh_sync_cfg(cfg).get("copyin_idle_s", 180) or 0) or None
    except (TypeError, ValueError):
        return 180.0


def run_capture(args, timeout=None, input=None, text=False, env=None, kill_group=True, idle_s=None):
    """subprocess.run(capture_output=True) that returns as soon as the direct child exits.

    Every ssh session hands its stdout/stderr fds to the ssh ControlMaster
    (mux) for the life of the remote channel. When the remote side hangs, ssh_transport.py times out and exits,
    but the mux master keeps the pipe ends, so subprocess.run() never sees EOF and heavy sat for hours in
    communicate() holding its copy-in slot (three gate clients held all of one mini's slots for 1.5 h).
    Here the pipes are read with select() while the child is alive; once it has exited the readable rest is
    drained without blocking and the pipes are closed. On timeout the child's process group is killed and
    subprocess.TimeoutExpired is raised, like run()."""
    try:
        return _capture_process(args, timeout, input, text, env, kill_group, idle_s)
    except (KeyboardInterrupt, SystemExit):
        # The remote operation can still be writing after the caller has stopped reading its reply.
        reservation = _GATE_JOB.pop("copy_reservation", None)
        if reservation is not None:
            backend, job_id, _, _ = reservation
            queue_note("storage reservation retained after interrupted transport job=%s host=%s" % (job_id, backend.name), {})
        raise


def _capture_process(args, timeout, input, text, env, kill_group, idle_s):
    if input is not None and text and isinstance(input, str):
        input = input.encode("utf-8", "surrogateescape")
    proc = subprocess.Popen(args, stdin=subprocess.PIPE if input is not None else subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=env, start_new_session=kill_group)
    out, err = bytearray(), bytearray()
    readers = {proc.stdout.fileno(): out, proc.stderr.fileno(): err}
    writer = proc.stdin.fileno() if input is not None else None
    if writer is not None:
        os.set_blocking(writer, False)
    offset = 0
    deadline = None if timeout is None else time.monotonic() + float(timeout)
    timed_out = False
    idle_hit = False
    last_output = time.monotonic()

    def pump(wait):
        # last_output must be nonlocal; otherwise the assignment below made a local and the idle
        # limit measured the time since START, so every copy-in longer than copyin_idle_s ended as exit 30 however
        # much it printed
        nonlocal offset, writer, last_output
        rlist = list(readers)
        wlist = [writer] if writer is not None else []
        try:
            ready_r, ready_w, _ = select.select(rlist, wlist, [], max(0.0, wait))
        except InterruptedError:
            return
        for fd in ready_r:
            try:
                data = os.read(fd, 65536)
            except OSError:
                data = b""
            if data:
                readers[fd].extend(data)
                last_output = time.monotonic()
            else:
                del readers[fd]
        if ready_w:
            try:
                n = os.write(writer, input[offset:offset + 65536])
                offset += n
            except BrokenPipeError:
                offset = len(input)
            except BlockingIOError:
                pass
            if offset >= len(input):
                proc.stdin.close()
                writer = None
    try:
        while True:
            if proc.poll() is not None:
                break
            if deadline is not None and time.monotonic() >= deadline:
                timed_out = True
                break
            if idle_s is not None and time.monotonic() - last_output >= float(idle_s):
                timed_out = idle_hit = True
                break
            if not readers and writer is None:
                try:
                    proc.wait(timeout=None if deadline is None else max(0.1, deadline - time.monotonic()))
                except subprocess.TimeoutExpired:
                    pass
                continue
            pump(0.05 if deadline is None else min(0.05, max(0.0, deadline - time.monotonic())))
        if timed_out:
            try:
                (os.killpg if kill_group else os.kill)(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
        for _ in range(64):                       # drain what is already buffered; never wait for EOF
            if not readers:
                break
            before = (len(out), len(err), len(readers))
            pump(0.0)
            if (len(out), len(err), len(readers)) == before:
                break
    finally:
        for stream in (proc.stdin, proc.stdout, proc.stderr):
            try:
                if stream is not None:
                    stream.close()
            except OSError:
                pass
    out_v = out.decode("utf-8", "replace") if text else bytes(out)
    err_v = err.decode("utf-8", "replace") if text else bytes(err)
    if timed_out:
        error = subprocess.TimeoutExpired(args, timeout, output=out_v, stderr=err_v)
        error.idle = idle_hit
        raise error
    return subprocess.CompletedProcess(args, proc.returncode, out_v, err_v)


class CopyInSourceMissing(RuntimeError):
    """The local copy-in source is gone; retrying another host cannot fix it."""


def missing_copy_source(rc, stderr, root):
    text = str(stderr or "").lower()
    return (rc in (3, 23) and "no such file" in text
            and ("[sender]" in text or not os.path.isdir(root)))


def copyin_retry_pick(pick):
    """Remove lane priority while a failed copy-in re-enters admission."""
    saved = {key: (key in _GATE_JOB, _GATE_JOB.get(key)) for key in ("lane", "preland", "hotfix")}
    try:
        _GATE_JOB.update(lane=False, preland=False, hotfix=False)
        return pick()
    finally:
        for key, (present, value) in saved.items():
            if present:
                _GATE_JOB[key] = value
            else:
                _GATE_JOB.pop(key, None)


def run_rsync_bounded(args, text=False, idle_s=None):
    """Copy-in rsync bounded by wall time and, with idle_s, by output idleness (`--info=progress2` prints ~1 line/s
    while bytes move). Four copy-ins to one mini once sat 8+ min with no rsync receiver on the mini at
    all (their ssh sessions were orphaned on a stopped mux master); rsync --timeout did not fire. An idle copy is
    killed and reported as exit 30 (an I/O timeout: retried, then the job re-queues; never a failure)."""
    try:
        return run_capture(args, timeout=RSYNC_ATTEMPT_TIMEOUT_S, text=text, idle_s=idle_s)
    except subprocess.TimeoutExpired as error:
        why = "rsync attempt timed out" if not getattr(error, "idle", False) else "rsync produced no output for %.0fs" % idle_s
        return subprocess.CompletedProcess(args, 30, "" if text else b"", why if text else why.encode())


retry_stderr = ssh_transport.retry_stderr

def run_copyback_rsync(args, idle_s):
    """Run rsync and stop it when its aggregate byte counter stops advancing."""
    proc = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            start_new_session=True)
    output = bytearray()
    errors = bytearray()
    pipes = [proc.stdout, proc.stderr]
    pending = b""
    progress = 0
    completed = 0
    last_progress = time.monotonic()
    started = last_progress
    timed_out = False
    try:
        while True:
            wait_s = min(1.0, max(0, idle_s - (time.monotonic() - last_progress)),
                         max(0, RSYNC_ATTEMPT_TIMEOUT_S - (time.monotonic() - started)))
            ready = select.select(pipes, [], [], wait_s)[0] if pipes else []
            if not pipes:
                with suppress(subprocess.TimeoutExpired):
                    proc.wait(timeout=wait_s)
            for stream in ready:
                data = os.read(stream.fileno(), 65536)
                if not data:
                    pipes.remove(stream)
                elif stream is proc.stderr:
                    errors.extend(data)
                    if len(errors) > 65536:
                        del errors[:-65536]
                else:
                    output.extend(data)
                    if len(output) > 1048576:
                        del output[:-1048576]
                    pending = (pending + data)[-65536:]
                    parts = re.split(br"[\r\n]", pending)
                    pending = parts.pop()
                    for part in parts:
                        if re.search(br"HEAVY_DONE:[^\r\n]*?f[^\r\n]*?:", part):
                            completed += 1
                        match = re.match(br"^\s*([0-9,]+)\s+\d+%", part)
                        if match:
                            count = int(match.group(1).replace(b",", b""))
                            if count > progress:
                                progress = count
                                last_progress = time.monotonic()
            if proc.poll() is not None:
                # rsync has exited; read what is buffered but never wait for EOF (the ssh mux master
                # keeps the pipe ends while a stuck remote channel lives).
                if pipes and select.select(pipes, [], [], 0)[0]:
                    continue
                break
            if time.monotonic() - last_progress >= idle_s or time.monotonic() - started >= RSYNC_ATTEMPT_TIMEOUT_S:
                timed_out = True
                try:
                    os.killpg(proc.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                break
        rc = proc.wait()
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
        proc.stdout.close()
        proc.stderr.close()
    return ((30 if timed_out else rc), timed_out,
            bytes(output) + b"\nHEAVY_STDERR:" + bytes(errors) + b"\nHEAVY_COUNT:" + str(completed).encode() + b"\n")


def _ssh_preauth_refused(diagnostic):
    error = (diagnostic or "").lower()
    if any(text in error for text in ("permission denied", "host key verification failed", "bad configuration")):
        return False
    return bool(_SSH_PREAUTH_RE.search(error))



COPYBACK_ARTIFACTS = ("*.zip", "*.webm", "*.mp4")


def copyback_phase_matches(be, path):
    state = getattr(be, "_copyback", {})
    if not isinstance(state, dict) or state.get("plain"):
        return not isinstance(state, dict) or state.get("phase", 0) == 0
    large = any(fnmatch.fnmatchcase(os.fsdecode(path), pattern) for pattern in COPYBACK_ARTIFACTS)
    return large == bool(state.get("phase", 0))


@functools.lru_cache(maxsize=8)
def openrsync_client(path):
    try:
        version = subprocess.run([path, "--version"], capture_output=True, timeout=5)
        output = version.stdout
        if isinstance(output, bytes):
            output = output.decode("utf-8", "replace")
        return "openrsync" in output.lower()
    except (OSError, subprocess.SubprocessError):
        return False


def copyback_error(rc, timed, idle, label, output):
    reason = "idle %ss on %s" % (idle, label) if timed or rc == 30 else "rsync exit %s on %s" % (rc, label)
    marker = b"\nHEAVY_STDERR:"
    if marker in output:
        output = output.rsplit(marker, 1)[1].split(b"\nHEAVY_COUNT:", 1)[0]
    lines = output.decode("utf-8", "replace").splitlines()
    errors = [line.strip() for line in lines if line.strip()]
    if errors:
        reason += ": " + "; ".join(errors[-2:])[-500:]
    return reason


def copyback_rsync(be, args, label):
    state = getattr(be, "_copyback", None)
    if not isinstance(state, dict):
        state = dict(phase=0, done=0, total=0, reason=None)
    if state.get("rsync_path"):
        args = ["--rsync-path=" + state["rsync_path"], *args]
    if "copy" in state:
        try:
            staged, live = state["copy"].place(args[-1])
        except (copy_back.Refused, OSError) as error:
            state["reason"] = "copy-back refused: %s" % error
            return 1
        args = args[:-1] + ([] if state.get("plain") else ["--compare-dest=" + live]) + [staged]
    try:
        idle = max(1, int(be.cfg.get("copy_back", {}).get("idle_s", 300)))
    except (TypeError, ValueError, AttributeError):
        idle = 300
    if state.get("plain"):
        if state["phase"]:
            return 0
        # openrsync: no -l, so no link of the job host is made here (it has no --safe-links)
        result = run_rsync_bounded([RSYNC, "-rpt"] + (["--checksum"] if state.get("reconcile") else []) + ["--timeout=" + str(rsync_io_timeout(be.cfg))] + args)
        state["total_known"] = False
        if result.returncode:
            state["reason"] = copyback_error(result.returncode, False, idle, label, result.stderr)
            state["diagnostic"] = (result.returncode, result.stderr)
        return result.returncode
    filters = (["--include=*/"] + ["--exclude=" + pattern for pattern in COPYBACK_ARTIFACTS] if state["phase"] == 0 else
               ["--include=*/"] + ["--include=" + pattern for pattern in COPYBACK_ARTIFACTS] + ["--exclude=*"])
    # --safe-links: a link the job host made is copied only when it stays inside the copied tree (as on the staged path)
    common = [RSYNC, "-rlpt", "--safe-links"] + (["--checksum"] if state.get("reconcile") else []) + ["--timeout=" + str(rsync_io_timeout(be.cfg))] + filters
    listing = common + ["--dry-run", "--stats", "--info=progress2", "--outbuf=N"] + args
    rc, timed, output = run_copyback_rsync(listing, idle)
    if rc:
        state["diagnostic"] = (rc, output.split(b"\nHEAVY_STDERR:", 1)[-1].split(b"\nHEAVY_COUNT:", 1)[0])
        state["reason"] = copyback_error(rc, timed, idle, label, output)
        state["total_known"] = False
        return rc
    total_match = re.search(br"Number of files: [^\n]*?\(reg: ([0-9,]+)", output)
    single_match = re.search(br"Number of files: ([0-9,]+)\s*\n", output)
    total = int(total_match.group(1).replace(b",", b"")) if total_match else (int(single_match.group(1).replace(b",", b"")) if single_match else 0)
    transferred = re.search(br"Number of regular files transferred: ([0-9,]+)", output)
    needed = int(transferred.group(1).replace(b",", b"")) if transferred else total
    state["total"] += total
    state["done"] += max(0, total - needed)
    transfer = common + ["--partial", "--partial-dir=" + state.get("partial_dir", ".heavy-partial"), "--no-whole-file", "--info=progress2",
                         "--outbuf=N", "--out-format=HEAVY_DONE:%i:%b"] + args
    rc, timed, output = run_copyback_rsync(transfer, idle)
    count = re.search(br"HEAVY_COUNT:([0-9]+)\n$", output)
    completed = int(count.group(1)) if count else 0
    state["done"] += needed if rc == 0 else min(needed, completed)
    if rc:
        state["diagnostic"] = (rc, output.split(b"\nHEAVY_STDERR:", 1)[-1].split(b"\nHEAVY_COUNT:", 1)[0])
        state["reason"] = copyback_error(rc, timed, idle, label, output)
    return rc


def copyback_exit(record, command_exit, result, required):
    if command_exit == 0 and required and not result.get("ok"):
        record.update(command_ended=False, proof_reason="copy_back")
        return 75
    return command_exit


def copyback_receipt(test_exit, result):
    status = "OK" if result["ok"] else "FAILED (%s)" % (result.get("reason") or "unknown error")
    return "test exit %d; copy-back %s, %s/%s files" % (test_exit, status, result["done"], result["total"])

def _ssh_banner_timeout(diagnostic):
    error = (diagnostic or "").lower()
    pattern = r"^(?:ssh: )?(?:connection timed out during banner exchange|(?:banner exchange|kex_exchange_identification):.*(?:connection|operation) timed out)"
    return _disk_transient_ssh_error(error) and any(re.match(pattern, line.strip()) for line in error.splitlines())


def _disk_transient_ssh_error(stderr, timed_out=False):
    error = (stderr or "").lower()
    if any(text in error for text in ("permission denied", "authentication failed", "authentication failures",
                                      "host key verification failed", "host identification has changed",
                                      "bad configuration", "bad owner or permissions", "error loading key")):
        return False
    return timed_out or any(text in error for text in ("connection reset by peer", "connection closed by remote host",
                                                      "connection refused", "connection timed out", "operation timed out",
                                                      "no route to host", "network is unreachable", "session open refused by peer"))


def _disk_probe_result(entry, max_good_age):
    s = entry["s"]
    good = entry.get("good")
    if s.get("transient_ssh_error") and good:
        age = time.time() - good["_t"]
        if good["s"].get("known") and good["s"].get("ok") and 0 <= age < max_good_age:
            return dict(good["s"], measured_at=good["_t"], reused=True, age_s=round(age, 1), probe_error=s["why"])
    return dict(s, measured_at=entry.get("_t"))


def local_linux_disk_probe(name, machine, cfg):
    path = machine.get("local_disk_probe_path")
    if (name != AGENT_HOME_HOST or not isinstance(path, str) or not os.path.isabs(path)
            or not sys.platform.startswith("linux") or caller_name(cfg) != name):
        return None
    callers = (cfg.get("callers") or {}).get("hosts") or {}
    hostnames = (callers.get(name) or {}).get("hostnames") or []
    local = socket.gethostname().split(".")[0].lower()
    if local not in {hostname.split(".")[0].lower() for hostname in hostnames} or not os.path.isdir(path):
        return None
    command = 'disk=$(/bin/df -Pk "$1") || exit $?; printf "%s\\n" "$disk" | /usr/bin/tail -1' + LINUX_MEMORY_LINES
    try:
        result = run_capture(["/bin/sh", "-c", command, "disk-probe", path], timeout=5, text=True)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return result if result.returncode == 0 else None


def mini_disk_state(name, cfg, fresh=False):
    """Probe disk and swap state, with short last-good reuse after transient SSH errors."""
    gc = gate_cfg(cfg)
    machine = cfg["machines"][name]
    max_good_age = 60 if name == AGENT_HOME_HOST else 300
    key = hashlib.sha1(json.dumps([machine.get("ssh_host", name), machine.get("ssh_opts", []),
                                  None, None]).encode()).hexdigest()[:12]
    f = os.path.join(CACHE, "gate-%s-%s.json" % (name, key))
    with ExitStack() as stack:
        try:
            ensure_cache()
            lock = stack.enter_context(state_open(f + ".lock"))
            fcntl.flock(lock, fcntl.LOCK_EX)
        except OSError as error:
            why = "disk state cache failed: %s: %s" % (type(error).__name__, error)
            queue_note("disk probe host=%s error_type=%s: %s; no reuse" % (name, type(error).__name__, why), {})
            return {"known": False, "ok": False, "why": why}
        entry = {}
        try:
            with open(f) as cached:
                entry = json.load(cached)
            # disk_gate.cache_s_by_host {"<mini>": seconds}. The swap rates of the memory guard
            # are the average since the probe before, and one result is used for cache_s. A burst of 2 to 5 s (3.6
            # to 6.1 % of the sampler's lines) closed a mini for 30 to 60 s (19 to 25 % of the time). A shorter time
            # on a mini makes the guard follow the burst. Absent: cache_s.
            by_host = gc.get("cache_s_by_host")
            known_ttl = by_host.get(name, gc["cache_s"]) if isinstance(by_host, dict) else gc["cache_s"]
            ttl = min(float(known_ttl), max_good_age) if entry["s"].get("known") else float(gc["err_cache_s"])
            if not fresh and 0 <= time.time() - entry["_t"] < ttl:
                return _disk_probe_result(entry, max_good_age)
        except (OSError, ValueError, KeyError, TypeError):
            entry = {}
        cmd = "/bin/df -Pk ~ | /usr/bin/tail -1"
        if ((cfg.get("machines") or {}).get(name) or {}).get("platform") == "linux":
            cmd += LINUX_MEMORY_LINES      # the same SWAP / PRESSURE / Swapins / Swapouts lines from /proc
        else:
            cmd += '; echo "SWAP $(/usr/sbin/sysctl -n vm.swapusage)"; echo "PRESSURE $(/usr/sbin/sysctl -n kern.memorystatus_vm_pressure_level 2>/dev/null)"; /usr/bin/vm_stat | /usr/bin/egrep "^Swap(ins|outs):"'
        prev = entry.get("s", {})
        if prev.get("transient_ssh_error"):
            prev = (entry.get("good") or {}).get("s", {})
        s = {"known": False, "ok": False, "why": "disk state unknown"}
        try:
            r = local_linux_disk_probe(name, machine, cfg)
            if r is None:
                backend = backend_for(name, cfg)
                transport = {"lane": "probe"} if name in (LEGACY_OWNER, AGENT_HOME_HOST) else {}
                timeout = 30 if name == AGENT_HOME_HOST else (20 if last_probe_pressure(name, cfg) else 10)
                r = backend._ssh(cmd, timeout=timeout, **transport)
            if r.returncode:
                s.update(why="disk state probe failed (ssh exit %d): %s" % (r.returncode, r.stderr),
                         error_type="SSHExit%d" % r.returncode,
                         transient_ssh_error=r.returncode == 255 and _disk_transient_ssh_error(r.stderr))
            else:
                lines = [line for line in r.stdout.splitlines() if line.strip()]
                try:
                    _pressure = [line for line in lines if line.startswith("PRESSURE ")]
                    if _pressure and _pressure[0][9:].strip() in ("1", "2", "4"):
                        s["pressure_level"] = int(_pressure[0][9:].strip())
                    _sw = [line for line in lines if line.startswith("SWAP ")]
                    if _sw:
                        s["swap_used_gb"] = round(float(re.search(r"used = ([0-9.]+)M", _sw[0]).group(1)) / 1024.0, 1)
                        _swf = re.search(r"free = ([0-9.]+)M", _sw[0])   # swap free for the filling check
                        if _swf:
                            s["swap_free_gb"] = round(float(_swf.group(1)) / 1024.0, 2)
                    _ctr = sum(int(line.split(":")[1].strip().rstrip(".")) for line in lines if line.startswith(("Swapins:", "Swapouts:")))
                    s["swap_ctr"], s["swap_t"] = _ctr, time.time()
                    outs = [int(line.split(":")[1].strip().rstrip(".")) for line in lines if line.startswith("Swapouts:")]
                    if outs:
                        s["swapout_ctr"] = outs[0]
                        age = s["swap_t"] - prev.get("swap_t", 0)
                        if prev.get("swapout_ctr") is not None and 5 <= age <= 900:
                            s["swapout_rate"] = round(max(0, outs[0] - prev["swapout_ctr"]) * 60.0 / age)
                        elif age < 5 and prev.get("swapout_rate") is not None:
                            s["swapout_rate"] = prev["swapout_rate"]
                    if prev.get("swap_ctr") is not None and 5 <= time.time() - prev.get("swap_t", 0) <= 900:
                        s["swap_rate"] = round(max(0, _ctr - prev["swap_ctr"]) * 60.0 / (time.time() - prev["swap_t"]))
                    elif prev.get("swap_rate") is not None:
                        s["swap_rate"] = prev["swap_rate"]
                    # Warning-level measured relief requires two complete, recent,
                    # non-reset samples. Unknown or stale rates retain the old gate.
                    _ins = [line for line in lines if line.startswith("Swapins:")]
                    if len(_ins) == 1:
                        s["swapin_ctr"] = int(_ins[0].split(":")[1].strip().rstrip("."))
                    _age = s["swap_t"] - prev.get("swap_t", 0)
                    _counters_ok = (len(_ins) == 1 and len(outs) == 1
                        and isinstance(prev.get("swap_ctr"), (int, float))
                        and isinstance(prev.get("swapout_ctr"), (int, float))
                        and isinstance(prev.get("swapin_ctr"), (int, float))
                        and s["swapin_ctr"] >= prev["swapin_ctr"]
                        and _ctr >= prev["swap_ctr"] and outs[0] >= prev["swapout_ctr"])
                    if _counters_ok and 5 <= _age <= 120:
                        s["swap_rates_measured_t"] = s["swap_t"]
                    elif _counters_ok and 0 <= _age < 5 and prev.get("swap_rates_measured_t") is not None:
                        s["swap_rates_measured_t"] = prev["swap_rates_measured_t"]
                except Exception:
                    pass
                lines = [line for line in lines if not line.startswith(("SWAP ", "PRESSURE ", "Swapins:", "Swapouts:"))]
                s["home_free_gb"] = int(lines[0].split()[3]) / 1048576.0
                s.update(known=True, ok=True, why="internal disk probed")
        except subprocess.TimeoutExpired as error:
            stderr = error.stderr.decode("utf-8", "replace") if isinstance(error.stderr, bytes) else error.stderr
            detail = "TimeoutExpired after %ss; stderr=%r" % (error.timeout, stderr)
            s.update(why="disk state probe failed: " + detail, error_type="TimeoutExpired",
                     transient_ssh_error=_disk_transient_ssh_error(stderr, timed_out=True))
        except Exception as error:
            s.update(why="disk state probe failed: %s: %s" % (type(error).__name__, error),
                     error_type=type(error).__name__)
        updated = {"_t": time.time(), "s": s}
        if s.get("ok"):
            updated["good"] = {"_t": updated["_t"], "s": s}
        elif s.get("transient_ssh_error") and entry.get("good"):
            updated["good"] = entry["good"]
        result = _disk_probe_result(updated, max_good_age)
        try:
            write_json_atomic(f, updated)
        except OSError:
            pass
        if not s.get("ok"):
            reuse = "; reused last good disk state age=%ss" % result["age_s"] if result.get("reused") else "; no reuse"
            queue_note("disk probe host=%s error_type=%s: %s%s" % (name, s.get("error_type", "Unknown"), s["why"], reuse), {})
        return result


def gate_reserved_gb(name, p, cfg):
    """Charge each preparing or running job once, until it finishes."""
    dflt = host_disk_need(name, cfg, float(gate_cfg(cfg)["default_need_gb"].get("medium", 5)))
    probe = p or {}
    completed = probe.get("completed") or {}
    jobs = {}
    for ix, row in enumerate(probe.get("running") or ()):
        if row.get("job") in completed:
            continue
        jobs[row.get("job") or ("remote", ix)] = positive(row.get("disk_need_gb"))
    for fn in os.listdir(LOCAL_RUN) if os.path.isdir(LOCAL_RUN) else []:
        if not fn.endswith(".json"):
            continue
        try:
            with open(os.path.join(LOCAL_RUN, fn)) as stream:
                row = json.load(stream)
            if row.get("host") != name or row.get("pid") == os.getpid() or row.get("state") == "collecting":
                continue
            os.kill(row["pid"], 0)
        except (ValueError, KeyError, TypeError, OSError):
            continue
        job = row.get("job") or fn.removesuffix(".json")
        if job not in completed:
            jobs.setdefault(job, positive(row.get("disk_need_gb")))
    return sum(dflt if charge is None else charge for charge in jobs.values()), len(jobs)


def job_disk_need(cfg, kind=None):
    kind = kind or _GATE_JOB.get("kind") or "medium"
    measured = _GATE_JOB.get("need_gb") if _GATE_JOB.get("kind") == kind else None
    return float(need_gb(kind, cfg) if measured is None else measured)


def host_disk_need(name, cfg, estimated):
    """A budgeted Mac reserves the write allowance that the runner can actually use."""
    if cfg.get("machines", {}).get(name, {}).get("storage_budget"):
        return max(mac_write_allowance_default(cfg), estimated)
    return estimated


def candidate_disk_need(name, cfg, estimated):
    if cfg.get("machines", {}).get(name, {}).get("storage_budget"):
        allowance = _GATE_JOB.get("mac_disk_allowance_gib")
        if allowance is not None:
            return allowance
    return host_disk_need(name, cfg, estimated)


def mac_disk_profile(rows, signature, cfg):
    """Learn a Darwin job's write allowance from its recent matching receipts."""
    if not signature or not signature.get("family"):
        return dict(gib=None, source="unknown", samples=0, copy_in_samples=0)
    family = signature["family"]
    task_shape = signature.get("task_shape") if family.startswith("inline:") else None
    gate = gate_cfg(cfg)
    macs = {host for host, machine in cfg.get("machines", {}).items() if machine.get("storage_budget")}
    fallback = MAC_FAMILY_FALLBACK_GIB
    phase_samples, legacy_samples, preparation_samples = [], [], []
    legacy_risk = False
    for row in reversed(rows):
        if row.get("host") not in macs or row.get("repo") != signature.get("repo") or row.get("class") != signature.get("class"):
            continue
        if task_shape:
            if row.get("signature_task_shape") != task_shape or not str(row.get("signature_family") or "").startswith("inline:"):
                continue
        elif row.get("signature_family") != family:
            continue
        resources = row.get("resources") or {}
        phase = resources.get("mac_disk_phase") or {}
        copy_net = phase.get("copy_in_net_bytes") if phase.get("source") == "statvfs_volume" else None
        execution_net = phase.get("execution_net_bytes")
        measured_phases = all(type(value) in (int, float) and math.isfinite(value)
                              for value in (copy_net, execution_net))
        if measured_phases:
            preparation_samples.append(copy_net / 2**30)
        breach = (resources.get("mac_job_disk_growth") or {}).get("growth_bytes")
        legacy_risk |= positive(breach) is not None
        if row.get("exit") != 0:
            continue
        if measured_phases:
            phase_samples.append(max(0, (copy_net + execution_net) / 2**30))
        elif (use := positive(row.get("disk_gb"))) is not None:
            legacy_samples.append(use)
        if len(phase_samples) + len(legacy_samples) >= int(gate["history_n"]):
            break
    minimum = int(gate["min_samples"])
    # The legacy delta spans the caller's post-job disk probe, including other work on the host.
    # Fall back to it while there are too few like-for-like pre-cleanup phase receipts.
    samples = phase_samples if len(phase_samples) >= minimum else phase_samples + legacy_samples
    counts = dict(samples=len(samples), copy_in_samples=len(preparation_samples))
    # The old receipts combine copy-in and execution. Keep their conservative allowance
    # until the family records enough preparation measurements to distinguish the phases.
    if max(preparation_samples, default=0) >= 0.8 * fallback:
        return dict(gib=fallback, source="copy_in", **counts)
    if len(preparation_samples) < minimum and (legacy_risk or max(samples, default=0) >= 0.8 * fallback):
        return dict(gib=fallback, source="unknown_copy_in", **counts)
    if len(samples) < minimum:
        return dict(gib=None, source="unknown", **counts)
    return dict(gib=math.ceil(max(1, percentile(samples, 0.95)) * 100) / 100, source="p95", **counts)


def internal_disk_floor(name, cfg):
    machine = cfg["machines"].get(name, {})
    gate = gate_cfg(cfg)
    setting = gate_storage_rule(machine)
    if setting:
        return float(setting["min_free_gb"])
    fallback = gate["local_floor_gb"] if name in (LOCAL_HOST, LEGACY_OWNER) else gate["remote_internal_floor_gb"]
    return float(machine.get("disk_floor_gb", fallback))


def disk_gate(name, cfg, p=None, kind=None, need=None, reservations=True, _after_gc=False, allow_gc=False, checks=None, disk_inputs=None):
    """-> (ok, note) for admitting one more job on name (LOCAL_HOST = the caller's own home volume)."""
    gc = gate_cfg(cfg)
    if not gc.get("enabled", True):
        return True, "disk gate off"
    need = (candidate_disk_need(name, cfg, job_disk_need(cfg, kind)) if need is None
            else host_disk_need(name, cfg, float(need)))
    # disk_gate.reservations false = real free space against one floor (with reservations the gate
    # subtracted running jobs' reservations and refused hosts with 32 GB and 199 GB free)
    res, nrun = gate_reserved_gb(name, p, cfg) if reservations and gc.get("reservations", True) is not False else (0, 0)
    check = None
    if name == LOCAL_HOST:
        st = os.statvfs(REAL_HOME)
        free = st.f_bavail * st.f_frsize / 1073741824.0
        fl = float(gc["local_floor_gb"])
        a = free - res - need
        ok = a >= fl
        note = "disk Pro %.0f-%.0f-%.1f=%.0f%s%.0fGB" % (free, res, need, a, ">=" if ok else "<", fl)
    else:
        s = mini_disk_state(name, cfg)
        if not s.get("ok"):
            ok, note = False, "disk gate: " + s.get("why", "?")
            check = ["lt", None, 0, note]
        else:
            ifl = internal_disk_floor(name, cfg)
            if disk_inputs is not None:
                disk_inputs.update(free_gib=s["home_free_gb"], floor_gib=ifl, need_gib=need,
                                   measured_at=s.get("measured_at"),
                                   default_gib=host_disk_need(name, cfg, float(gc["default_need_gb"].get("medium", 5))))
            ia = s["home_free_gb"] - res - need
            ok = ia >= ifl
            note = "disk internal %.0f-%.0f-%.1f=%.0f%s%.0fGB" % (
                s["home_free_gb"], res, need, ia, ">=" if ok else "<", ifl)
            check = ["lt", ia, ifl, note]
            if not ok and not gate_storage_rule(cfg["machines"][name]) and name in (gc.get("floor_observe_hosts") or []):
                return True, note + " (floor observe-only on %s)" % name
    if not ok and allow_gc and name != LOCAL_HOST and s.get("ok"):
        kick_storage_maintenance(name, cfg, gc, max(0, ifl - ia), 0)
    if checks is not None and check is not None:
        checks.append(check)
    return ok, note


def infra_health(cfg):
    settings = cfg.get("infra_health") or {}
    return HealthStore(os.path.join(DATA, "infra-health.json"),
                       drain_s=float(settings.get("drain_s", 60)),
                       window_s=float(settings.get("window_s", 600)),
                       threshold=int(settings.get("failure_threshold", 2)))


def probe_health_reason(probe):
    if not probe:
        return "host probe unavailable"
    if probe.get("disk_slow"):
        return "host disk probe failed: " + disk_slow_note(probe)
    writable = probe.get("jobs_writable")
    if writable is None:
        return "job directory writability probe unavailable"
    if not writable:
        return "job directory is not writable"
    return None


def host_preflight(name, cls, cfg, probe, tools):
    reason = probe_health_reason(probe)
    if reason:
        return False, reason
    absent = [tool for tool in tools if tool not in probe.get("tools", [])]
    if _GATE_JOB.get("needs_docker") and "docker" not in probe.get("tools", []):
        absent.append("docker")
    if absent:
        return False, "required tool unavailable: " + ", ".join(absent)
    required_caps = job_capabilities(_GATE_JOB, probe.get("platform"))
    caps = probe.get("capabilities") or {}
    pending = [cap for cap in required_caps if cap not in caps or (caps.get(cap) or {}).get("error") == "probe pending"]
    if pending:
        return False, "capability probe pending: " + ", ".join(pending)
    reason = job_capability_block(probe, _GATE_JOB)
    if reason:
        return False, reason
    if _GATE_JOB.get("shared_services"):
        ok, reason = services_disk_preflight(name, cfg)
        if not ok:
            return False, reason
    enforced = dict(cfg, disk_gate=dict(cfg.get("disk_gate") or {}, enabled=True, floor_observe_hosts=[]))
    ok, note = disk_gate(name, enforced, probe, allow_gc=not _GATE_JOB.get("dry", False))
    return (True, None) if ok else (False, note)


def services_disk_preflight(name, cfg):
    """Read the Docker volume's current free space before admitting shared services."""
    minimum = int((cfg.get("services_disk") or {}).get("minimum_free_kib", 10 * 1024 * 1024))
    # A Linux host runs Docker CE natively; its data root is on the host's own disk
    linux = host_platform(name, cfg) == "linux"
    command = ("/bin/df -Pk /var/lib/docker 2>/dev/null || /bin/df -Pk /var/lib" if linux else
               "PATH=/opt/homebrew/bin:/usr/bin:/bin:/usr/sbin:/sbin /opt/homebrew/bin/colima ssh -- df -Pk /var/lib/docker")
    try:
        result = backend_for(name, cfg)._ssh(command, timeout=15)
        if result.returncode:
            return False, "services disk preflight unavailable"
        lines = result.stdout.strip().splitlines()
        available = int(lines[-1].split()[3])
        if available < minimum:
            return False, "services disk low: %d KiB available, need %d KiB" % (available, minimum)
        return True, None
    except (OSError, ValueError, IndexError, AttributeError, subprocess.SubprocessError):
        return False, "services disk preflight unavailable"


def kick_storage_maintenance(name, cfg, gc, internal_need, civol_need):
    if not internal_need and not civol_need:
        return
    try:
        os.makedirs(LOCAL_RUN, exist_ok=True)
        stamp = os.path.join(LOCAL_RUN, ".storage-gc-" + hashlib.sha256(name.encode()).hexdigest())
        with open(stamp, "a+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            lock.seek(0)
            previous = float(lock.read() or 0)
            if time.time() - previous < 300:
                return
            lock.seek(0)
            lock.truncate()
            lock.write(str(time.time()))
            lock.flush()
        def maintain():
            try:
                backend_for(name, cfg).storage(None, action="maintain", internal_need_gb=internal_need,
                    civol_need_gb=civol_need, internal_scratch_gb=gc.get("internal_scratch_gb", 40),
                    civol_jobs_gb=gc.get("civol_jobs_gb", 40))
            except Exception:
                pass
        threading.Thread(target=maintain, daemon=True).start()
    except (OSError, ValueError):
        pass


def job_disk_free(host, cfg):
    """Available GiB on the host’s internal disk, or None if unknown."""
    try:
        s = mini_disk_state(host, cfg, fresh=True)
        if s.get("reused"):
            return None
        return s.get("home_free_gb")
    except Exception:
        return None


def peak_job_info(rows, root, cls, resource_kind, cmdstr, task, cfg, env):
    """{repo, signature, cpus, source, samples, tiny} for this job, or {} when anything fails (the live reservation
    is never affected)."""
    settings = peak_admission.SETTINGS
    try:
        repo = job_repo_key(root) if root else None
        sig = peak_admission.signature(repo, cls, cmdstr, task, root, declared=env.get("HEAVY_RESERVE_CPUS"))
        sig = unit_batch_admission.history_signature(cfg, sig, task, env)
        history = peak_admission.PeakHistory(rows, settings)
        cores = min((m.get("cores", 10) for m in (cfg.get("machines") or {}).values() if isinstance(m, dict)), default=10)
        cpus, source, samples = peak_admission.reserve(history, sig, resource_kind, cmdstr, settings,
                                                       declared=env.get("HEAVY_RESERVE_CPUS"),
                                                       slot_cpus=job_cpus(cmdstr, cfg)[0], cores=cores)
        tiny = peak_admission.is_tiny(cmdstr, cpus if source != "class-default" else None, settings)
        if tiny:
            cpus = min(cpus, float((settings.get("tiny") or {}).get("max_cpus", 1.0)))
        return {"repo": repo, "signature": sig, "cpus": cpus, "source": source, "samples": samples, "tiny": tiny,
                "family_p90": history.family_p90(sig),
                "vitest_family_p90s": history.vitest_family_p90s(sig),
                "enforced": peak_admission.class_enforced(settings, cls)}
    except Exception as error:
        try:
            warn("peak reservation unavailable (%s: %s); live reservation only" % (type(error).__name__, str(error)[:120]))
        except Exception:
            pass
        return {}


MEMORY_ASK_DEFAULT_GB = {"compute": 1.0, "browser": 2.5}      # the memory ask with no history
MEMORY_ASK_MIN_SAMPLES = 5


class _MemoryHistory(peak_admission.PeakHistory):
    """The rows and buckets of the CPU ask (PeakHistory), with resources.memory_peak_gb as the value."""

    def add(self, row):
        resources = row.get("resources") or {}
        # memory_peak_gb (the sum of the processes of two samples 5 s apart), not the real footprint
        # (phys_footprint_peak_gb). The sum is higher for a job that replaces its workers (vitest with workerd:
        # 8.3 to 8.6 GB against a footprint of 4.6 to 5.0 GB), and it is the better number for THIS use, which is
        # to predict the memory-guard closures (swap-outs). Measured with the line enforced on one mini:
        # with the sum (about 20 min) the line refused 23 jobs and the mini had 0 closures; with the footprint
        # (about 20 min) it refused 1 of 62 starts and the mini was closed 20 % of the time, and 7 of 8 closures
        # on the enforced minis began after starts that the line had admitted.
        memory = peak_admission.positive(resources.get("memory_peak_gb"))
        if not memory or peak_admission.positive(resources.get("cpu_peak")) is None:     # 0 GB: not measured
            return
        super().add(dict(row, resources={"cpu_peak": memory}))


def memory_ask(history, signature, cls, unknown_gb=None):
    """Return the memory ask, its source and the sample count for the job family.
    For test and script jobs, use p90 and fall back to the audited kind p90.
    """
    default = unknown_gb or MEMORY_ASK_DEFAULT_GB.get(cls, MEMORY_ASK_DEFAULT_GB["compute"])
    try:
        if not signature:
            return default, "class-default", 0
        # The declared-size CPU buckets are for the CPU ask only; the memory ask keeps its old buckets
        signature = {key: value for key, value in signature.items() if key != "size"}
        memory = _MemoryHistory(history or (), dict(peak_admission.SETTINGS, min_samples=MEMORY_ASK_MIN_SAMPLES))
        values, source = memory.lookup(signature)
        if len(values) < MEMORY_ASK_MIN_SAMPLES:
            # A command with some measured runs (fewer than 5) asks at most its highest measured
            # peak + 0.25 GB, not the class default (with the default, 29 % of jobs on a laptop asked > 1.5 x their peak)
            few = memory.few(signature) if hasattr(memory, "few") else []
            if few and unknown_gb:
                return round(max(few) + 0.25, 3), "sparse-family-peak", len(few)
            if few and max(few) + 0.25 < default:
                return round(max(few) + 0.25, 3), "class-default+history-cap", len(few)
            return default, "class-default", len(values)
        return round(peak_admission.percentile(values, 0.90 if unknown_gb else 0.75), 3), source, len(values)
    except Exception:
        return default, "class-default", 0


def memory_footprint_asks(history, signature, minimum=5):
    """The ask that the CIQ memory-asks line adds to a host's measured use: the p90
    of the family's real footprint (resources.phys_footprint_peak_gb) on that host when it has >= minimum runs there,
    else over all hosts ("*"), and never more than the largest footprint of a passed run on that host. The summed RSS
    (memory_ask) counts shared pages once per process: a vitest shard asked 10.9 GB while its footprint
    was p90 6.0 GB on a mini and 7.6 GB on a laptop. -> {host or "*": GB}; {} without history."""
    try:
        if not signature:
            return {}
        fam, repo, cls = signature.get("family"), signature.get("repo"), signature.get("class")
        rows = {}
        for row in history or ():
            if (row.get("signature_family") or row.get("command_family")) != fam or row.get("class") != cls:
                continue
            if repo and peak_admission.row_repo(row) != repo:
                continue
            value = peak_admission.positive(((row.get("resources") or {}).get("phys_footprint_peak_gb")))
            if value is None:
                continue
            host = row.get("host") or "?"
            rows.setdefault(host, []).append((value, row.get("exit") == 0))
            rows.setdefault("*", []).append((value, row.get("exit") == 0))
        out = {}
        for host, items in rows.items():
            if len(items) < minimum:
                continue
            values = [v for v, _ in items[-100:]]
            ask = peak_admission.percentile(values, 0.9)
            passed = [v for v, ok in items[-100:] if ok]
            if passed and host != "*":
                ask = min(ask, max(passed))
            out[host] = round(ask, 3)
        return out
    except Exception:
        return {}


def command_memory_floor(cfg, signature, command):
    """Measured, exact-command memory requirements; unrelated jobs keep history admission."""
    if not isinstance(signature, dict):
        return 0.0
    floor = 0.0
    for rule in cfg.get('memory_ask_floors') or ():
        if (isinstance(rule, dict) and rule.get('repo') == signature.get('repo')
                and rule.get('class') == signature.get('class') and rule.get('command') == command):
            raw = rule.get('gib')
            value = positive(raw) if isinstance(raw, (int, float)) and not isinstance(raw, bool) else None
            if value is not None and 0 < value <= 64:
                floor = max(floor, value)
    return floor


def family_memory_gib(family):
    """The measured Node heap budget of a command family (FAMILY_MEMORY), or None."""
    try:
        with open(FAMILY_MEMORY) as stream:
            return positive(json.load(stream)["families_gib"].get(family))
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None


def history_plan_compute(resource_kind, task, cmdstr, cfg, root, is_git, cls, extra_env, explicit_suite, cpu_ask=None):
    """Resolve resource asks from run history and any configured stage CPU ask."""
    from placement import peak_history_rows

    notes = []
    history_rows = read_history([TIMING_LOG, LOG], cache_path=os.path.join(os.path.dirname(LOG), "placement-history.cache"),
                                write_cache=write_json_atomic)
    history = History(history_rows)
    cost, cost_source = history.estimate(resource_kind, task, cmdstr)
    reservation = reservation_source = reservation_samples = None
    if cpu_ask:
        reservation, reservation_source = float(cpu_ask), "configured-stage"
    elif cfg.get("cpu_reservations", {}).get("enabled"):
        reservation, reservation_source, reservation_samples = history.cpu_reservation(
            resource_kind, task, cmdstr, cfg["cpu_reservations"])
    cpu_mean = dict(zip(("cpu_mean", "cpu_mean_source", "cpu_mean_samples"),
                        history.cpu_mean(resource_kind, task, cmdstr, cfg.get("cpu_reservations") or {})))
    peak_rows = peak_history_rows(history_rows, peak_admission.family_of)
    peak_info = peak_job_info(peak_rows, root if is_git else None, cls, resource_kind, cmdstr, task, cfg,
                              dict(os.environ, **extra_env))
    if cpu_ask and peak_info:
        peak_info.update(cpus=reservation, source=reservation_source, samples=0)
    try:
        mem_signature = (peak_info or {}).get("signature") or peak_admission.signature(
            job_repo_key(root) if root and is_git else None, cls, cmdstr, task, root if is_git else None)
    except Exception:
        mem_signature = None
    unknown_asks = cfg.get("memory_ask_unknown_gib", {}) or {}
    mem_ask_gb, mem_ask_source, mem_ask_samples = memory_ask(
        peak_rows, mem_signature, cls, unknown_asks.get(resource_kind))
    del peak_rows
    mem_fp_by_host = memory_footprint_asks(history_rows, mem_signature)
    host_speeds = history.host_speeds(task, cmdstr, (peak_info or {}).get("repo"))
    cpu_early, cpu_early_by_host, mem_peak_by_host = start_profiles(history_rows, mem_signature, cfg)
    memory_floor_gb = command_memory_floor(cfg, mem_signature, cmdstr) or 0
    if memory_floor_gb:
        if mem_ask_gb < memory_floor_gb:
            mem_ask_gb, mem_ask_source = memory_floor_gb, "configured-command-floor"
        mem_fp_by_host = {host: max(value, memory_floor_gb) for host, value in mem_fp_by_host.items()}
        mem_fp_by_host['*'] = max(mem_fp_by_host.get('*', 0), memory_floor_gb)
        cost = Cost(cost.cpu, max(cost.memory_gb, memory_floor_gb), cost.disk_gb, cost.duration_s)
        notes.append('measured command memory floor %.2f GiB; projected-memory admission enforced' % memory_floor_gb)
    disk_profile = None
    if cfg.get("cleanup", {}).get("mac_job_family_allowance_enabled", False):
        disk_profile = mac_disk_profile(history_rows, mem_signature, cfg)
        if disk_profile["gib"] is None:
            disk_profile["gib"] = MAC_FAMILY_FALLBACK_GIB
    del history_rows
    if peak_info:
        peak_info["short"], short_p90, short_n = peak_admission.short_info(
            history, task, cmdstr, peak_info, peak_admission.SETTINGS,
            unknown_ok=cls != "browser" and not (explicit_suite or suite_command(cmdstr, cfg)))
        if peak_info["short"] and short_p90 is None:
            peak_info["short_kind"] = "unknown"
            notes.append("short job: %d runs of history, none over the limit (short.unknown)" % short_n)
        elif peak_info["short"]:
            peak_info["short_kind"] = "history"
            notes.append("short job: p90 run %.0fs over %d runs" % (short_p90, short_n))
        notes.append(peak_admission.reservation_note(peak_info, reservation))
    return {"cost": [cost.cpu, cost.memory_gb, cost.disk_gb, cost.duration_s], "cost_source": cost_source,
            "reservation": reservation, "reservation_source": reservation_source, "reservation_samples": reservation_samples,
            "cpu_mean": cpu_mean,
            "peak_info": peak_info, "mem_signature": mem_signature, "mac_disk_profile": disk_profile,
            "mem_ask_gb": mem_ask_gb, "mem_ask_source": mem_ask_source,
            "mem_ask_samples": mem_ask_samples, "mem_fp_by_host": mem_fp_by_host, "memory_floor_gb": memory_floor_gb,
            "host_speeds": host_speeds,
            "cpu_early": cpu_early, "cpu_early_by_host": cpu_early_by_host, "mem_peak_by_host": mem_peak_by_host,
            "notes": notes}


def history_plan(*args):
    """history_plan_compute in a forked child: the parent receives a few hundred bytes of JSON and never allocates the
    history. Any failure of the child (no fork, a crash, bad JSON) computes in this process, as
    before. HEAVY_HISTORY_FORK=0 turns the child off."""
    if os.environ.get("HEAVY_HISTORY_FORK") == "0" or not hasattr(os, "fork"):
        return history_plan_compute(*args)
    try:
        reader, writer = os.pipe()
        sys.stdout.flush(); sys.stderr.flush()
        pid = os.fork()
    except OSError:
        return history_plan_compute(*args)
    if pid == 0:
        code = 1
        try:
            os.close(reader)
            data = json.dumps(history_plan_compute(*args)).encode()
            with os.fdopen(writer, "wb") as stream:
                stream.write(data)
            code = 0
        except BaseException:
            pass
        finally:
            os._exit(code)
    os.close(writer)
    chunks = []
    with os.fdopen(reader, "rb") as stream:
        while True:
            chunk = stream.read(65536)
            if not chunk:
                break
            chunks.append(chunk)
    try:
        _, status = os.waitpid(pid, 0)
        if status == 0 and chunks:
            return json.loads(b"".join(chunks))
    except (OSError, ValueError):
        pass
    return history_plan_compute(*args)


def apply_vitest_cpu_peak(peak_info, runner_env, header, rec):
    if not peak_admission.vitest_family(peak_info["signature"]["family"]):
        return
    workers = peak_admission.vitest_workers(runner_env.get("VITEST_MAX_WORKERS"))
    if workers is None:
        return
    rec["vitest_workers"] = workers
    # history_plan serializes its worker-count keys through JSON.
    measured_peak = peak_info["vitest_family_p90s"].get(str(workers))
    if measured_peak is not None:
        rec["cpu_family_p90_pooled"] = peak_info.get("family_p90")
        rec["cpu_family_p90"] = header["cpu_family_p90"] = measured_peak


def registration_owner_matches(row, table):
    """Ignore an ended or replaced local client; retain uncertain identities."""
    pid = row.get("pid")
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    if table is None:
        try:
            os.kill(pid, 0)
            return True
        except PermissionError:
            return True
        except ProcessLookupError:
            return False
    current = table.get(pid)
    if current is None or current[0].startswith("Z"):
        return False
    placed = positive(row.get("placed_at") or row.get("start") or row.get("started_at"))
    if placed is None:
        return True
    return lane_birth_matches({"since": placed}, current[1], placed)


class SlotWaitTimeout(RuntimeError):
    """The job waited sync.slot_wait_s for a copy-in slot. Never a job failure: the
    caller releases the host and puts the job back into the shared queue (it does not count toward
    sync.max_hosts and does not mark the host down)."""


COPY_HISTORY = os.path.join(CACHE, "copy-in-history.jsonl")
COPY_CAP_STATE = os.path.join(CACHE, "copy-in-cap.json")


def adaptive_cfg(sync_cfg):
    a = dict(sync_cfg.get("adaptive_total") or {})
    a.setdefault("enabled", True)
    a.setdefault("min_total", 6)
    a.setdefault("max_total", int(sync_cfg.get("max_concurrent_total", 12) or 12))
    a.setdefault("floor_mb_s", 0.3)
    a.setdefault("window_s", 900)
    a.setdefault("min_mb", 5.0)
    a.setdefault("step", 2)
    a.setdefault("hold_s", 300)
    return a


def record_copy_in(host, seconds, mb, cap):
    """Append one finished copy-in (for the adaptive total cap and for `heavy status`)."""
    try:
        ensure_cache()
        with state_open(COPY_HISTORY) as f:
            f.write(json.dumps({"t": round(time.time(), 1), "host": host, "s": round(seconds, 1), "mb": round(mb, 2), "cap": cap}) + "\n")
        if os.path.getsize(COPY_HISTORY) > 1 << 20:          # keep the newest ~4000 lines
            lines = open(COPY_HISTORY).read().splitlines()[-4000:]
            write_bytes_atomic(COPY_HISTORY, ("\n".join(lines) + "\n").encode())
    except OSError:
        pass


def recent_copy_ins(window_s):
    out = []
    try:
        cutoff = time.time() - window_s
        with open(COPY_HISTORY) as f:
            for line in f.read().splitlines()[-4000:]:
                try:
                    r = json.loads(line)
                except ValueError:
                    continue
                if r.get("t", 0) >= cutoff:
                    out.append(r)
    except OSError:
        pass
    return out


def adaptive_total_cap(sync_cfg, note=True):
    """-> the Pro-wide copy-in cap in force now.

    A fixed total cap of 6 starved every gate while a mini sat idle.
    The cap now moves between min_total and max_total by `step` every `hold_s`, measured against real copy
    throughput: the median per-copy rate (MB/s, copies >= min_mb in the last window_s). Below floor_mb_s the
    Wi-Fi is saturated and each copy risks its rsync I/O timeout, so the cap steps down; above 2 x floor it steps
    up. No recent copies or adaptive disabled -> max_total (= sync.max_concurrent_total)."""
    a = adaptive_cfg(sync_cfg)
    hi = int(a["max_total"] or 0)
    if hi <= 0:
        return 0
    if not a.get("enabled", True):
        return hi
    lo = max(1, min(int(a["min_total"]), hi))
    try:
        state = json.load(open(COPY_CAP_STATE))
    except (OSError, ValueError):
        state = {}
    cap = int(state.get("cap") or hi)
    cap = max(lo, min(hi, cap))
    now = time.time()
    if now - float(state.get("changed", 0)) < float(a["hold_s"]):
        return cap
    rates = sorted(r["mb"] / max(r["s"], 0.1) for r in recent_copy_ins(float(a["window_s"]))
                   if float(r.get("mb") or 0) >= float(a["min_mb"]) and r.get("s"))
    median = rates[len(rates) // 2] if rates else None
    new = cap
    if median is None:
        new = hi
    elif median < float(a["floor_mb_s"]):
        new = max(lo, cap - int(a["step"]))
    elif median > 2 * float(a["floor_mb_s"]):
        new = min(hi, cap + int(a["step"]))
    if new != cap or "cap" not in state:
        try:
            write_json_atomic(COPY_CAP_STATE, {"cap": new, "changed": now, "median_mb_s": median, "samples": len(rates)})
        except OSError:
            pass
        if new != cap and note:
            queue_note("copy-in total cap %d -> %d (median per-copy %s MB/s over %d copies, floor %.2f)" %
                       (cap, new, "n/a" if median is None else "%.2f" % median, len(rates), float(a["floor_mb_s"])), {})
    return new


def copy_stays_on_home(host, cfg):
    return host == AGENT_HOME_HOST and caller_name(cfg) == host


@contextmanager
def sync_slot(host, cfg, max_wait=None):
    """Cap network copy-ins per host and in total. SlotWaitTimeout returns the job to the queue."""
    if copy_stays_on_home(host, cfg):
        yield
        return
    sync_cfg = (cfg or {}).get("sync") or {}
    machine = ((cfg or {}).get("machines") or {}).get(host) or {}
    limit = int(machine.get("max_concurrent_copyins", sync_cfg.get("max_concurrent_per_host", 0)) or 0)
    total_max = int(adaptive_cfg(sync_cfg)["max_total"] or 0)     # rule R003: every copy leaves the Pro over its Wi-Fi
    total = adaptive_total_cap(sync_cfg) if total_max > 0 else 0
    if limit <= 0 and total <= 0:
        yield
        return
    ensure_cache()
    handles = ([state_open(os.path.join(CACHE, "sync-%s-slot-%d.lock" % (host, i))) for i in range(limit)] +
               [state_open(os.path.join(CACHE, "sync-total-slot-%d.lock" % i)) for i in range(total_max)])
    need_host, need_total = limit > 0, total > 0
    held = []
    started = time.time()
    noted = False
    last_cap_check = started
    if max_wait is None:
        max_wait = float(sync_cfg.get("slot_wait_pinned_s", 600) if _GATE_JOB.get("strict_pin") else sync_cfg.get("slot_wait_s", 30))

    def grab(group):
        for h in group:
            try:
                fcntl.flock(h, fcntl.LOCK_EX | fcntl.LOCK_NB)
                return h
            except BlockingIOError:
                continue
        return None
    try:
        host_group = handles[:limit]
        while True:
            total_group = handles[limit:limit + total]
            got_host = grab(host_group) if need_host else True
            got_total = grab(total_group) if (got_host and need_total) else True
            if got_host and got_total:
                held = [h for h in (got_host, got_total) if h is not True]
                break
            if got_host is not True and got_host is not None:
                fcntl.flock(got_host, fcntl.LOCK_UN)      # give the host slot back while we wait for a Pro-wide slot
            if not noted:
                say("waiting for a copy-in slot (%s: %d per host, %d total from the Pro)" % (host, limit, total))
                noted = True
            if time.time() - started > max_wait:      # slots held by stalled copies (Wi-Fi)
                raise SlotWaitTimeout("copy-in slot wait on %s timed out after %.0fs (%d per host, %d total in flight)" % (host, max_wait, limit, total))
            time.sleep(1.0 + random.random())
            if need_total and time.time() - last_cap_check > 30:   # the adaptive cap may have moved while we waited
                last_cap_check = time.time()
                total = adaptive_total_cap(sync_cfg)
        if noted:
            say("copy-in slot on %s after %.0fs" % (host, time.time() - started))
        yield
    finally:
        for h in handles:
            try:
                if h in held:
                    fcntl.flock(h, fcntl.LOCK_UN)
            finally:
                h.close()


def copy_slots_in_use(cfg):
    """-> (held total slots, cap, {host: held}) by test-locking the slot files (for `heavy status`)."""
    sync_cfg = (cfg or {}).get("sync") or {}
    a = adaptive_cfg(sync_cfg)
    cap = adaptive_total_cap(sync_cfg, note=False) if int(a["max_total"] or 0) > 0 else 0
    def held(pattern, n):
        count = 0
        for i in range(n):
            path = os.path.join(CACHE, pattern % i)
            if not os.path.exists(path):
                continue
            with state_open(path) as h:
                try:
                    fcntl.flock(h, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    fcntl.flock(h, fcntl.LOCK_UN)
                except BlockingIOError:
                    count += 1
        return count
    per_host = {}
    for name, m in ((cfg or {}).get("machines") or {}).items():
        limit = int(m.get("max_concurrent_copyins", sync_cfg.get("max_concurrent_per_host", 0)) or 0)
        if limit > 0:
            per_host[name] = (held("sync-%s-slot-%%d.lock" % name, limit), limit)
    return held("sync-total-slot-%d.lock", int(a["max_total"] or 0)), cap, per_host


def start_profiles(history, signature, cfg):
    """Use recent measured startup for the same command family and repository."""
    if not signature:
        return None, {}, {}
    cpu, memory = [], {}
    for row in history:
        if (row.get("class") != signature.get("class") or peak_admission.row_repo(row) != signature.get("repo")
                or (row.get("signature_family") or row.get("command_family")) != signature.get("family")):
            continue
        resources = row.get("resources") or {}
        early = resources.get("cpu_early_cores")
        if type(early) in (int, float) and 0 <= early < float("inf"):
            cpu.append((row.get("host"), early))
        if resources.get("memory_peak_observation_source") == "sampled-upper-bound":
            if (age := positive(resources.get("memory_peak_observed_after_start_s"))) is not None:
                memory.setdefault(row.get("host"), []).append(age)
                memory.setdefault("*", []).append(age)
    recent = cpu[-100:]
    platforms = {host: host_platform(host, cfg) for host in (cfg.get("machines") or {})}
    by_host, by_platform = {}, {}
    for host, early in recent:
        if host in platforms:
            by_host.setdefault(host, []).append(early)
            by_platform.setdefault(platforms[host], []).append(early)
    minimum = max(1, int(peak_admission.SETTINGS["min_samples"]))
    cpu_by_host = {}
    for host, platform in platforms.items():
        local = by_host.get(host, ())
        measurements = local if len(local) >= minimum else by_platform.get(platform, ())
        if len(measurements) >= minimum:
            cpu_by_host[host] = peak_admission.percentile(measurements, 0.50)
    pooled = peak_admission.percentile([early for _, early in recent], 0.50) if recent else None
    return (pooled, cpu_by_host,
            {host: peak_admission.percentile(ages[-100:], 0.50) for host, ages in memory.items()})


def last_good_probe(name, cfg, max_age_s, now=None):
    """The host's last good probe when it is at most max_age_s old and from the current runner, else None."""
    sample = _read_probe_cache(probe_cache_file(name, cfg)) or {}
    p = sample.get("last_good") or {}
    t = positive(sample.get("good_t"))
    now = time.time() if now is None else now
    if t is not None and 0 <= now - t <= max_age_s and p.get("runner") == runner_version():
        return p
    return None


def host_headroom(name, cfg):
    """rule R009/R010: machines.<x>.headroom_pct (0-50, default 0). The host is full that many
    points before a mini of the same size: its load1 target and its CPU room are (100 - headroom) % of a mini's, and
    its memory floors are headroom points higher. A laptop uses 5, so the owner's apps and the agents on it keep
    room; its own load (apps, agents) counts against the room because admission measures the real host."""
    try:
        value = float(((cfg.get("machines") or {}).get(name) or {}).get("headroom_pct") or 0)
    except (TypeError, ValueError):
        return 0.0
    return min(50.0, max(0.0, value)) if math.isfinite(value) else 0.0


# ====================== pre-land priority lane ======================
# Check-type jobs (tsc/eslint/vitest/prettier, npm run check|lint|typecheck|test:unit) and jobs the caller marks
# (COMPUTE_PRIORITY=preland or release, or a PRIORITY_MARKERS variable, in the env or -e) take the gate lane.
PRIORITY_VALUES = ("preland", "release")
PRIORITY_MARKERS = ("LAND_FIRST_PROOF",)
PRIORITY_PATTERNS = (r"(^|[\s/;&|(])(npx |pnpm (exec )?|yarn )?(tsc|eslint|vitest|prettier)(\s|$)",
                     r"\bnpm (run(-script)? )?(check|lint|typecheck|type-check|test:unit)\b",
                     r"node_modules/(\.bin/)?(vitest|eslint|tsc|prettier|typescript/bin/tsc)\b")
NONLANE_REMOTE_NICE = 10     # the nice of a remote job outside the priority lane


def is_release(declared_kind, env):
    """The release lane: a release certification job (--kind release, or
    COMPUTE_PRIORITY=release) rides the pre-land lane: weight 1, borrowable slot, normal jobs yield, mini only."""
    return declared_kind == "release" or str(env.get("COMPUTE_PRIORITY", "")).lower() == "release"


def is_hotfix(declared_kind, env=None):
    """Only a landing explicitly submitted as hotfix gets hotfix priority."""
    return str(declared_kind or "").strip().lower() == "hotfix"


def is_local_agent_ci(cwd, args, dry):
    """Classify only the local agent's placement probe and supported CI runner launches."""
    base = os.path.realpath(site_config.home_path("paths.local_agent"))
    work = os.path.realpath(cwd)
    if work == os.path.join(base, "jobs", "linux", "probe") and args == ["./control.sh", "inspect"]:
        return True
    jobs_dir = os.path.join(base, "jobs", "linux")
    if (len(args) == 2 and args[0] == "./cleanup.sh" and os.path.dirname(work) == jobs_dir
            and os.path.basename(work).startswith("local-job-") and re.fullmatch(r"local-job-[A-Za-z0-9_-]+", args[1])):
        return True     # the local agent's cleanup of its own runner job (was refused, exit 77)
    if not args or args[0] != "./runner.sh":
        return False
    if dry and work == base and len(args) == 1:
        return True
    jobs = os.path.join(base, "jobs")
    if os.path.dirname(work) not in (jobs, os.path.join(jobs, "linux")) or not os.path.basename(work).startswith("local-job-"):
        return False
    return len(args) >= 3 and args[2] in LOCAL_JOB_PROJECTS


def is_project_router_gate(root, job_class):
    """Treat the configured projects' compute work through the trusted mini router as gate work.

    Browser jobs require an explicit gate marker; ad-hoc e2e must not take gate slots.
    """
    if job_class == "browser" or job_repo_key(root) not in GATE_REPO_KEYS:
        return False
    try:
        import shlex
        out = subprocess.run(["ps", "-p", str(os.getppid()), "-o", "args="],
                             capture_output=True, text=True, timeout=2, check=True).stdout
        words = shlex.split(out)
        if len(words) < 2 or not os.path.basename(words[0]).lower().startswith("python"):
            return False
        script = os.path.realpath(words[1])
        base = os.path.realpath(AGENT_SCRATCH)
        return (os.path.basename(script) == "mini_router.py"
                and os.path.commonpath((script, base)) == base)
    except (OSError, ValueError, subprocess.SubprocessError):
        return False


def is_local_agent_maintenance(cwd, args):
    """A trusted placement inspection or cleanup is maintenance, never a landing gate."""
    return (is_local_agent_ci(cwd, args, False) and bool(args)
            and args[0] in ('./control.sh', './cleanup.sh'))


def agent_gate_is_work(worker, requested_lane, kind, task, land_lane, gate_marker, local_agent_ci, *, lane_from_cli=False):
    """An agent's ordinary check cannot make itself a gate through inherited queue priority."""
    return bool(worker and not lane_from_cli and requested_lane in ("", "gate")
                and kind not in ("gate", "preland", "hotfix", "release")
                and not land_lane and not gate_marker and not local_agent_ci
                and not str(task or "").startswith(THIN_TASK_PREFIX))


def agent_batch_is_work(worker, lane, task, root, rr, land_lane, env, cfg):
    """An agent's batch-lane call is a merge batch only with a merge-batch identity, a CI marker or a land tool."""
    return bool(worker and lane == "batch" and not land_lane and not agent_inplace.marker_of(env, ())
                and not gate_repo(env)
                and not fleet_config.merge_batch_identity(cfg.get("merge_batch_rules") or (), "batch", task,
                                                          job_repo_key(root), rr["commit"] if rr else None))


def is_preland(declared_kind, task, env):
    return (declared_kind in ("gate", "preland") or str(env.get("COMPUTE_PRIORITY", "")).strip().lower() in ("preland", "main-tip")
            or bool(re.match("^" + re.escape(THIN_TASK_PREFIX), task or "")) or is_release(declared_kind, env) or is_hotfix(declared_kind, env))


def named_lane_demotes(named, marked, hotfix, release):
    """A caller that names a queue lane below the gate
    lane (`--lane work`, `--lane batch`, or COMPUTE_LANE) gets that lane in heavy's own rules too: an explicit lane
    wins over pre-land marks. Before, the queue ordered such a job in the named lane, and heavy still gave it the
    pre-land rules (weight 1 with the borrowable slot, the gate-lane CPU rule, no nice on the mini) and printed
    "pre-land priority lane", because the caller's runner also set COMPUTE_PRIORITY=preland or --kind preland
    (hundreds of jobs in one day). Release and hotfix jobs are not changed."""
    return str(named or "").strip().lower() in ("work", "batch") and bool(marked) and not hotfix and not release


def lane_job(cmdstr, extra_env=None):
    env = dict(os.environ)
    env.update(extra_env or {})
    if "COMPUTE_PRIORITY" in env:
        return str(env["COMPUTE_PRIORITY"]).lower() in PRIORITY_VALUES
    return any(env.get(k) for k in PRIORITY_MARKERS) or any(re.search(x, cmdstr or "") for x in PRIORITY_PATTERNS)


LANE_DIR = os.path.join(CACHE, "lane-waiting")


def lane_process_table():
    """PID -> (state, process start token), or None when the snapshot is unavailable."""
    if sys.platform == "linux" and os.path.isfile("/proc/self/stat"):
        if (table := headroom_runtime.process_table()) is not None:
            return table
    try:
        result = subprocess.run(["/bin/ps", "-axo", "pid=,stat=,lstart="], capture_output=True, text=True, timeout=3, check=True)
        table = {}
        for line in result.stdout.splitlines():
            parts = line.split(None, 2)
            if len(parts) == 3 and parts[0].isdigit():
                table[int(parts[0])] = (parts[1], " ".join(parts[2].split()))
        return table if table else None
    except (OSError, subprocess.SubprocessError):
        return None


def lane_birth_matches(marker, birth, fallback_time):
    token = marker.get("process_start")
    if token:
        return token == birth
    # Old markers have no token. A replacement process cannot predate the marker.
    try:
        started = time.mktime(datetime.datetime.strptime(birth, "%a %b %d %H:%M:%S %Y").timetuple())
        since = float(marker.get("since") or fallback_time)
        return started <= since + 1.0
    except (ValueError, TypeError, OverflowError):
        return True  # unknown is not proof of death


def lane_mark(on=True, hosts=None):
    """Record the waiting process identity and hosts for pre-land admission."""
    try:
        f = os.path.join(LANE_DIR, str(os.getpid()))
        if on:
            ensure_cache()
            os.makedirs(LANE_DIR, mode=0o700, exist_ok=True)
            table = lane_process_table()
            own = (table or {}).get(os.getpid())
            birth = own[1] if own else None
            try:
                with open(f) as stream:
                    old = json.load(stream)
                since = float(old.get("since")) if (not birth or lane_birth_matches(old, birth, time.time())) else time.time()
            except (OSError, ValueError, TypeError, AttributeError):
                since = time.time()
            write_json_atomic(f, {"hosts": list(hosts) if hosts else None, "since": since, "hotfix": bool(_GATE_JOB.get("hotfix")), "job_class": _GATE_JOB.get("job_class"), "process_start": birth})
        elif os.path.exists(f):
            os.unlink(f)
    except OSError:
        pass


# The memory line heavy measures for the queue and sends to the runner. Heavy's own swap-rate check is off on every
# host; the runner keeps its max_swap_pages_per_min mark.
MEMORY_GUARD = {"min_mem_free_pct": 10, "max_used_pct": 85, "swap_counts_above_pages_min": 600,
                "warning_block_free_pct": 30, "max_swapout_pages_per_min": 3000, "max_swap_pages_per_min": 12000,
                "max_swap_used_gb": None, "min_swap_free_gb": 0.5}


def memory_use_sample(name, p, cfg):
    """Report Mac physical RAM use or Linux memory demand against the memory line."""
    machine = (cfg.get("machines") or {}).get(name) or {}
    limit = machine.get("max_used_pct", MEMORY_GUARD["max_used_pct"])
    used = (p or {}).get("mem_used_pct")
    if not isinstance(limit, (int, float)) or isinstance(limit, bool):
        return None, None, ""
    line = float(limit) - host_headroom(name, cfg)
    parts = (p or {}).get("mem_parts") or {}
    ram, swap_gb, rate = parts.get("ram_pct"), parts.get("swap_gb"), parts.get("swapout_rate")
    if host_platform(name, cfg) == "darwin":
        # Legacy probes can put RAM plus swap in mem_used_pct. Prefer their physical reading.
        if type(ram) in (int, float) and math.isfinite(ram) and ram >= 0:
            used = ram
        if type(used) not in (int, float) or not math.isfinite(used) or used < 0:
            return None, line, ""
        return min(100.0, float(used)), line, ""
    if not isinstance(used, (int, float)) or isinstance(used, bool) or used < 0:
        return None, line, ""
    # Linux retains its swap-demand check. Mac swap activity uses memory_pressure_checks.
    swap_note = ""
    if all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in (ram, swap_gb)):
        swapping = rate is None or (isinstance(rate, (int, float)) and rate > MEMORY_GUARD["swap_counts_above_pages_min"])
        if swapping:
            swap_note = " + swap %.1f GB while swapping" % swap_gb if swap_gb >= 0.1 else ""
        else:
            used = float(ram)
    return used, line, swap_note


def memory_check_refusal(checks):
    """Apply the same facts locally for a legacy caller or a diagnostic."""
    for op, value, limit, reason in checks:
        if type(value) not in (int, float) or not math.isfinite(value):
            return reason
        if ((op == "lt" and value < limit) or (op == "gt" and value > limit)
                or (op == "eq" and value == limit)):
            return reason
    return None


def memory_used_checks(name, p, cfg, used, line, swap_note):
    if line is not None:
        why = ("memory guard: no mem_used_pct reading (max_used_pct %g set); not admitting"
               % (line + host_headroom(name, cfg)) if used is None else
               "memory guard: used %.1f%% (app + wired + compressor%s) > %g%%%s"
               % (used, swap_note, line, memory_holders_text(p)))
        yield ["gt", used, line, why]


def memory_used_block(name, p, cfg):
    used, line, swap_note = memory_use_sample(name, p, cfg)
    why = memory_check_refusal(memory_used_checks(name, p, cfg, used, line, swap_note))
    return None if why and ciq_shadowed(why) else why      # step 7: mem_used takes CIQ's mode


def job_root_block(name, p, cfg):
    """A host whose job roots are on the router's tmpfs (probe job_root.tmpfs) takes no job while
    that tmpfs has less than machines.<x>.job_tmpfs.min_free_gb (default 3) free or less than min_inode_free_pct
    (default 20) free inodes (a /tmp that ran out of inodes made a gate fail with ENOSPC).
    A missing reading on such a host refuses. -> reason or None."""
    root = (p or {}).get("job_root")
    if not isinstance(root, dict) or not root.get("tmpfs"):
        return None
    rule = ((cfg.get("machines") or {}).get(name) or {}).get("job_tmpfs") or {}
    floor_gb, floor_pct = float(rule.get("min_free_gb", 3)), float(rule.get("min_inode_free_pct", 20))
    free, inodes = root.get("free_gb"), root.get("inode_free_pct")
    if not isinstance(free, (int, float)) or not isinstance(inodes, (int, float)):
        return "job tmpfs %s: no space or inode reading; not admitting" % root.get("path")
    if free < floor_gb:
        return "job tmpfs %s: free %.1f GB < %g GB" % (root.get("path"), free, floor_gb)
    if inodes < floor_pct:
        return "job tmpfs %s: free inodes %.0f%% < %g%%" % (root.get("path"), inodes, floor_pct)
    return None


def memory_ask_inputs(name, p, cfg, used, line):
    """Report the effective ask and host memory line, including a command's enforced floor."""
    machine = (cfg.get("machines") or {}).get(name) or {}
    if not _GATE_JOB:
        return None
    floor = positive(_GATE_JOB.get("memory_floor_gb")) or 0.0
    mode = True if floor else machine.get("mem_ask_admission")
    if mode is not True and mode != "shadow":
        return None
    ram = positive(machine.get("mem_gb")) or positive((p or {}).get("mem_gb"))
    if not ram:
        return None
    by_host = _GATE_JOB.get("mem_fp_by_host") or {}
    reserved = positive(by_host.get(name)) or positive(by_host.get("*")) or positive(_GATE_JOB.get("mem_gb")) or 0.0
    ask = max(floor, reserved)
    if isinstance((p or {}).get("job_root"), dict) and p["job_root"].get("tmpfs"):
        ask += float((machine.get("job_tmpfs") or {}).get("ask_gb", 0) or 0)
    return dict(mode=mode, ram_gb=ram, used_pct=used, limit_pct=line, memory_at=probe_memory_timestamp(p),
                ask_gb=ask, reserved_gb=reserved)


def memory_holders_text(p):
    """'; biggest: Colima VM 9.7 GB, node 3.1 GB (x12)' from the probe's mem_top, or ''."""
    rows = [row for row in ((p or {}).get("mem_top") or []) if isinstance(row, dict) and row.get("name")]
    if not rows:
        return ""
    return "; biggest: " + ", ".join("%s %.1f GB%s" % (row["name"], float(row.get("gb") or 0),
                                                       " (x%d)" % row["n"] if int(row.get("n") or 1) > 1 else "")
                                     for row in rows[:3])


def mini_memory_guard(name, p, cfg, state=None):
    why = (memory_check_refusal(memory_guard_floor(name, p, cfg))
           or memory_used_block(name, p, cfg) or job_root_block(name, p, cfg)
           or memory_check_refusal(memory_pressure_checks(name, p, cfg, state)))
    return not why, why or ""


def memory_guard_floor(name, p, cfg):
    memory = p.get("mem_free_pct", -1)
    floor = MEMORY_GUARD["min_mem_free_pct"] + host_headroom(name, cfg)
    if memory >= 0:
        yield ["lt", memory, floor, "memory guard: mem free %s%% < %g%%" % (memory, floor)]


def memory_pressure_checks(name, p, cfg, state=None):
    memory = p.get("mem_free_pct", -1)
    if state is None:
        state = mini_disk_state(name, cfg) or {}
    pressure_level = state.get("pressure_level")
    # macOS keeps the "warning" level long after an episode; two minis sat at level 2
    # with 45-48% free and 0 jobs, refusing every gate. Warning now blocks only below warning_block_free_pct;
    # critical always blocks. The swap-out checks below still apply.
    warn_floor = MEMORY_GUARD["warning_block_free_pct"]
    if pressure_level is not None:
        yield ["eq", pressure_level, 4, "memory guard: macOS memory pressure critical"]
    if pressure_level == 2:
        yield ["lt", memory, warn_floor, "memory guard: macOS memory pressure warning (mem free %s%% < %g%%)"
               % (memory, warn_floor)]
    # On a Linux host the level comes from PSI (some avg10 >= 10 %: tasks stalled on memory), which
    # does not linger like macOS's warning level, so warning always closes it.
    if pressure_level is not None and host_platform(name, cfg) == "linux":
        yield ["eq", pressure_level, 2, "memory guard: Linux memory pressure warning (PSI some avg10 >= 10%)"]
    maximum = MEMORY_GUARD["max_swapout_pages_per_min"]
    value = state.get("swapout_rate") or 0
    yield ["gt", value, float(maximum), "memory guard: swap-outs %s pages/min > %s" % (value, maximum)]
    # Swap nearly exhausted: free below min_swap_free_gb while swap-outs are still happening. macOS adds swap files on
    # demand, so low free with no swap-outs is normal and does not block.
    min_free = MEMORY_GUARD["min_swap_free_gb"]
    if state.get("swap_free_gb") is not None and (state.get("swapout_rate") or 0) > 0:
        yield ["lt", state["swap_free_gb"], float(min_free),
               "memory guard: swap nearly full: free %s GB < %s with swap-outs %s pages/min" % (
                   state["swap_free_gb"], min_free, state.get("swapout_rate"))]


def known_running_cpu(row):
    """A valid process-tree sample is known only after the remote job starts."""
    if row.get("phase") != "run":
        return None
    value = row.get("cpu_measured")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if math.isfinite(value) and value >= 0 else None


RUNNER_RX = re.compile(r"\s*(?:\./)?runner\.sh\b")


def is_runner_launch(job):
    """A local-agent runner container launch (`./runner.sh <label> ...`)."""
    return bool(RUNNER_RX.match(str((job or {}).get("cmd") or "")))


def disk_slow_note(p):
    slow = p.get("disk_slow") or {}
    return ", ".join("%s %s" % (k, v) for k, v in sorted(slow.items())) or "-"


def job_cpus(cmdstr, cfg):
    """-> (wanted, minimum) cpu slots for a command, from routing.json cpu_weights (first match wins)."""
    import re
    for w in cfg.get("cpu_weights", []):
        if re.search(w["match"], cmdstr):
            return w["cpus"], w.get("min", w["cpus"])
    return 2, 1


def required_tools(cmdstr, cfg):
    import re
    return [t for t in cfg.get("tool_requirements", []) if re.search(r"(^|[\s/;&|(])%s(\s|$)" % re.escape(t),
                   capability_command(cmdstr) if t == "docker" else cmdstr)]


_O_CLOEXEC = getattr(os, "O_CLOEXEC", 0)


def write_bytes_atomic(path, data):
    """Write data to path through a new temporary file (O_EXCL, no link followed) and an atomic replace."""
    tmp = "%s.%d.%s.tmp" % (path, os.getpid(), os.urandom(4).hex())      # not *.json, so registry readers skip it
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | _O_CLOEXEC, 0o666)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def write_json_atomic(path, obj):
    write_bytes_atomic(path, json.dumps(obj).encode())


def attempt_receipt(job, host=None, dry=False, remote_base=None, starting_load=None, gate_start=None):
    path = os.environ.get("HEAVY_ATTEMPT_FILE")
    if path and not dry:
        record = dict(schema=1, job=job, host=host, **_CALLER_IDENTITY, **agent_inplace.routed_fields(_INFRA_ATTEMPT))
        if remote_base:
            record["remote_base"] = remote_base
        if starting_load is not None:
            record.update(gate_admission.starting_load_fields(starting_load))
        record.update(gate_start or {})
        if _INFRA_ATTEMPT.get("ssh_retry"):
            record["ssh_retry"] = _INFRA_ATTEMPT["ssh_retry"]
        write_json_atomic(os.path.abspath(path), record)


# Item 9: the facts of one attempt's SSH transport and host load that a caller (a land kit) reads to
# tell an infrastructure end from a product result. The same names go into jobs.log and HEAVY_ATTEMPT_FILE.
TRANSPORT_FIELDS = ("ssh_reconnects", "ssh_unreachable_s", "host_load1", "host_ncpu", "host_load_max",
                    "host_overload")
TERMINAL_FIELDS = ("project", "repo", "pr", "exit", "command_exit", "attempt_class", "attempt_reason", "caller_signal", "retry_blocked",
                   "early_receipt", "copy_in_phases", "routed_reason") + TRANSPORT_FIELDS + gate_admission.GATE_START_FIELDS + command_timing.JOB_TIMING_FIELDS
HOST_OVERLOAD_LOAD_PER_CPU = 2.0


def transport_fields(backend):
    """The TRANSPORT_FIELDS that a backend recorded for its last run ({} for a backend with none)."""
    facts = getattr(backend, "transport_facts", None)
    if not isinstance(facts, dict):
        return {}
    return {key: facts[key] for key in TRANSPORT_FIELDS if facts.get(key) is not None}


def host_overloaded(load1, ncpu, cfg=None):
    """True when the host's 1-minute load is over remote_overload_load_per_cpu (2.0) for each CPU."""
    try:
        limit = float(((cfg or {}).get("remote_overload_load_per_cpu")) or HOST_OVERLOAD_LOAD_PER_CPU)
        return bool(load1 is not None and ncpu and float(load1) / float(ncpu) > limit)
    except (TypeError, ValueError, ZeroDivisionError):
        return False


def attempt_terminal(job, host, rec):
    """Add the terminal facts of an attempt to HEAVY_ATTEMPT_FILE (atomic). The schema 1 keys stay."""
    path = os.environ.get("HEAVY_ATTEMPT_FILE")
    if not path:
        return
    path = os.path.abspath(path)
    try:
        with open(path) as stream:
            record = json.load(stream)
        if not isinstance(record, dict) or record.get("job") != job:
            record = {}
    except (OSError, ValueError):
        record = {}
    record.setdefault("schema", 1)
    record.update(job=job, terminal=True, host=host if host is not None else record.get("host"), **_CALLER_IDENTITY)
    if _INFRA_ATTEMPT.get("ssh_retry"):
        record["ssh_retry"] = _INFRA_ATTEMPT["ssh_retry"]
    record.update({key: rec[key] for key in TERMINAL_FIELDS if rec.get(key) is not None})
    resources = rec.get(lk("resources"))
    if isinstance(resources, dict) and resources:
        record["outside_resources"] = resources
    # The App land kit reads these names (gate-N-attempt.json): reconnects (int), hostLoad.overloaded (bool)
    # (this attempt plus the attempt that heavy's own SSH failover left, in ssh_retry)
    prior = record.get("ssh_retry") if isinstance(record.get("ssh_retry"), dict) else {}
    record["reconnects"] = int(record.get("ssh_reconnects") or 0) + int(prior.get("ssh_reconnects") or 0)
    record["hostLoad"] = {"overloaded": bool(record.get("host_overload") or prior.get("host_overload")),
                          "load1": record.get("host_load1"),
                          "loadMax": record.get("host_load_max"), "ncpu": record.get("host_ncpu")}
    try:
        write_json_atomic(path, record)
    except OSError:
        pass


def caller_end_receipt(rec, signum, facts, cfg=None):
    """Rule of item 9: a caller signal (SIGTERM, SIGINT, SIGHUP) during a remote run writes the terminal receipt
    at once, before any more network work. A caller such as agent-heavy.py sends SIGKILL 2 s after SIGTERM; a
    receipt written only at the end of the run was lost (four gate callers at once).
    The attempt is infra when it had SSH reconnects or the host was unreachable."""
    try:
        name = signal.Signals(signum).name
    except (ValueError, TypeError):
        name = str(signum)
    out = dict(rec or {}, **_CALLER_IDENTITY)
    out.update({key: facts.get(key) for key in TRANSPORT_FIELDS if facts.get(key) is not None})
    reconnects = int(facts.get("ssh_reconnects") or 0)
    unreachable = bool(facts.get("unreachable_now"))
    infra = reconnects > 0 or unreachable
    why = []
    if reconnects:
        why.append("%d SSH reconnects" % reconnects)
    if unreachable:
        why.append("host unreachable at the signal")
    out.update(ts=now_iso(), exit=128 + int(signum), command_exit=None, command_ended=False,
               caller_signal=name, early_receipt=True, terminal=True,
               attempt_class="infra" if infra else "cancelled",
               attempt_reason="caller signal %s%s" % (name, (" after " + ", ".join(why)) if why else ""))
    out.pop("retrying", None)
    try:
        os.makedirs(DATA, mode=0o700, exist_ok=True)
        with open(LOG, "a") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            stream.write(json.dumps(out) + "\n")
            stream.flush()
            fcntl.flock(stream, fcntl.LOCK_UN)
    except (OSError, TypeError, ValueError):
        pass
    attempt_terminal(out.get("job") or out.get("job_id"), out.get("host"), out)
    return out


LONG_JOB_EXIT = long_job.LONG_JOB_EXIT
LONG_JOBS_LOG = os.path.join(DATA, "long-jobs.jsonl")


def long_job_rule(cfg, job=None):
    """rule R020 (agents in development should not run CI jobs over 10 minutes except in extreme cases):
    routing.json lanes.<lane>.max_run_s and mode ("warn" | "enforce" | "off"). -> {"max_run_s",
    "mode", "lane"} for this job's queue lane, or None (no rule, mode off, or no limit)."""
    ready_rule = land_dry_policy.execution_rule(_GATE_JOB if job is None else job, cfg)
    if ready_rule:
        return ready_rule
    lane = job_queue_lane(_GATE_JOB if job is None else job)
    raw = ((cfg.get("lanes") or {}).get(lane) or {}) if isinstance(cfg.get("lanes"), dict) else {}
    record = _GATE_JOB if job is None else job
    if raw.get("repos"):
        root = record.get("worktree") or record.get("root")
        repo = record.get("repo") or record.get("repo_key") or (job_repo_key(root) if root else None)
        if repo not in raw["repos"]:
            return None
    if raw.get("match_any") and not any(re.search(pattern, str(record.get("cmd") or "")) for pattern in raw["match_any"]):
        return None
    try:
        limit = float(raw.get("max_run_s") or 0)
    except (TypeError, ValueError):
        limit = 0.0
    mode = str(raw.get("mode") or "warn").lower()
    if limit <= 0 or mode not in ("warn", "enforce"):
        return None
    rule = {"max_run_s": limit, "mode": mode, "lane": lane}
    if raw.get("allow_long") is False:
        rule["allow_long"] = False
    return rule


def long_job_watch(cfg, rec, job_id, host, cancel=None):
    rule = long_job_rule(cfg, rec)
    return long_job.Watch(rule, rec, job_id, host, LONG_JOBS_LOG, now_iso,
                          getattr(ciq_client, "event", None), cancel)


def cmd_long_report(args, cfg=None):
    return long_job.long_report(args, LONG_JOBS_LOG)


def worker_identity(env):
    """Use the same labels as timing records, then a session or agent task."""
    worker = str(env.get(AGENT_ENV["worker_id"]) or "").strip()
    task = str(env.get(AGENT_ENV["task_id"]) or "").strip()
    if worker:
        return "worker:" + worker
    for key in ("CODEX_THREAD_ID", "CLAUDE_CODE_SESSION_ID", AGENT_ENV["session_id"]):
        value = str(env.get(key) or "").strip()
        if value:
            return "session:" + value
    if task:
        return "task:" + task
    # A caller with no agent worker, agent session or
    # task id is a service (launchd: the batcher's batches, the local agent) or a person's shell, not one agent. The
    # limit is for agents, so such a job has no identity and is not counted. Before, the id was the caller's Unix
    # session: each batcher job is its own session today (never limited), but that hung on how its runner starts.
    return None


def write_job_state(state, host=None):
    directory = os.path.join(DATA, "queue-state")
    os.makedirs(directory, exist_ok=True)
    path = os.path.join(directory, "%d.json" % os.getpid())
    if state == "queued":
        queued_at = float(os.environ.get("HEAVY_REEXEC_QUEUED_AT") or time.time())
        record = {"pid": os.getpid(), "queued_at": queued_at}
        if host:
            record["host"] = host
    else:
        with open(path) as stream:
            record = json.load(stream)
        record.update(started_at=time.time(), host=host)
    write_json_atomic(path, dict(record, state=state))


def log_queue_identity(job, preland, hotfix):
    """Record a stable queue identity and lane for censored wait measurements."""
    try:
        path = os.path.join(DATA, "queue-state", "%d.json" % os.getpid())
        with open(path) as stream:
            queued_at = float(json.load(stream)["queued_at"])
        msg = f"admission identity job={job} preland={bool(preland):d} hotfix={bool(hotfix):d} queued_at={queued_at:.6f}"
        with open(os.path.join(DATA, "queue.log"), "a") as stream:
            stream.write(json.dumps({"ts": now_iso(), "pid": os.getpid(), "msg": msg, **_CALLER_IDENTITY, **agent_inplace.routed_fields(_INFRA_ATTEMPT)}) + "\n")
    except (OSError, KeyError, TypeError, ValueError):
        pass


def publish_queue_identity(rec):
    """Publish selected caller labels beside queue state, without changing admission."""
    path = os.path.join(DATA, "queue-state", "%d.json" % os.getpid())
    try:
        with open(path) as stream:
            state = json.load(stream)
        if state.get("pid") != os.getpid():
            return
        state.update({key: rec.get(key) for key in ("job", "project", "repo", "task", "worker", "pr")})
        state["caller_job"] = rec.get("job_id")
        state.update(_CALLER_IDENTITY)
        write_json_atomic(path, state)
    except (OSError, TypeError, ValueError):
        pass


SUITE_PATTERNS = [
    r"^npm(?:\s+(?:--prefix|--workspace|-w|-C)\s+\S+)*\s+(?:test|t|tst|run(?:-script)?\s+test[\w:-]*)(?=\s|$)",
    r"^(?:pnpm|yarn)(?:\s+(?:--filter|-C)\s+\S+)*\s+(?:run\s+)?test[\w:-]*(?=\s|$)",
    r"^(?:npx\s+(?:--no-install\s+|--yes\s+|-y\s+)?|npm\s+exec\s+)?(?:vitest\s+run|jest)(?=\s|$)",
    r"^node\s+(?:\S*/)?node_modules/(?:vitest/\S+\s+run|(?:jest|jest-cli|mocha)/\S+)(?=\s|$)",
    r"^(?:python[23]?(?:\.\d+)?\s+-m\s+)?pytest(?=\s|$)",
    r"^python[23]?(?:\.\d+)?\s+-m\s+unittest\s+discover(?=\s|$)",
    r"^node\s+--test(?=\s|$)",
]
SUITE_VALUE_FLAGS = {
    "-c", "--config", "--root", "--dir", "--project", "--reporter", "--outputFile", "--coverageDirectory",
    "--maxWorkers", "--minWorkers", "--max-workers", "--workers", "--pool", "--environment", "--testTimeout",
    "--testNamePattern", "-t", "--shard", "--timeout", "--test-concurrency", "--test-reporter",
    "--test-name-pattern", "--test-reporter-destination", "-n", "--numprocesses", "-k", "-m",
    "--junitxml", "--cov", "--cov-report", "--start-directory", "-p", "--pattern", "--top-level-directory",
}


def suite_command(command, cfg):
    """Recognize suite commands before command-log truncation. Positional targets are focused runs."""
    try:
        lexer = shlex.shlex(command, posix=True, punctuation_chars=";&|<>()")
        lexer.whitespace_split = True
        lexer.commenters = ""
        words = list(lexer)
    except ValueError:
        return False
    segments, segment = [], []
    redirect_target = False
    for word in words + [";"]:
        if redirect_target:
            redirect_target = False
            continue
        if re.fullmatch(r"(?:[<>]+&?|&>>?|>\|)", word):
            if segment and segment[-1].isdigit():
                segment.pop()
            redirect_target = True
            continue
        if re.fullmatch(r"[;&|<>()]+", word):
            if segment:
                segments.append(segment)
            segment = []
        else:
            segment.append(word)
    patterns = SUITE_PATTERNS
    for segment in segments:
        while segment:
            if re.match(r"^[A-Za-z_][A-Za-z0-9_]*=", segment[0]):
                segment.pop(0)
                continue
            program = os.path.basename(segment[0])
            if program in ("env", "time"):
                segment.pop(0)
                while segment and segment[0] in ("--", "-i", "-p"):
                    segment.pop(0)
                continue
            if program == "nice":
                segment.pop(0)
                if segment[:1] == ["-n"]:
                    segment = segment[2:]
                continue
            if program in ("sh", "bash", "zsh") and len(segment) > 2 and re.fullmatch(r"-[a-z]*c[a-z]*", segment[1]):
                if suite_command(segment[2], cfg):
                    return True
            segment[0] = program
            break
        text = " ".join(segment)
        for pattern in patterns:
            try:
                match = re.match(pattern, text)
            except (re.error, TypeError):
                continue
            if not match:
                continue
            tail, offset = [], 0
            for word in segment:
                if offset >= match.end():
                    tail.append(word)
                elif offset + len(word) > match.end():
                    tail.append(word[match.end() - offset:])
                offset += len(word) + 1
            focused = False
            while tail:
                word = tail.pop(0)
                if word in ("--help", "-h", "--version", "--watch", "--ui", "--list", "--listTests", "--collect-only"):
                    focused = True
                    break
                if word == "--":
                    continue
                if word.startswith("-"):
                    if ("=" not in word and tail
                            and (word in SUITE_VALUE_FLAGS or (word == "-s" and "unittest discover" in text))):
                        tail.pop(0)
                else:
                    focused = True
                    break
            if not focused:
                return True
    return False


def part_cap_limit(name, cfg, task=None, lane=None):
    """The part_caps rule of this job's task prefix and lane: (rule, per-host cap), or (None, 0)."""
    task = str(_GATE_JOB.get("task") or "") if task is None else task
    lane = str(os.environ.get("COMPUTE_LANE") or "").strip() if lane is None else lane
    rule = fleet_config.part_cap_rule(fleet_config.part_cap_matches(cfg, task), lane)
    return (rule, fleet_config.part_cap_value(rule, name)) if rule else (None, 0)


def part_cap_gate(name, probe, cfg):
    """Rule R027: at most part_caps[].per_host jobs of one task prefix run at once on a host. Without it, batch
    parts submitted in the same second all took the same host; the count is of this
    caller's registrations (under running/.lock in the final check) and the host's running rows."""
    rule, cap = part_cap_limit(name, cfg)
    if not rule or not cap:
        return True, ""
    prefix = str(rule["task_prefix"])
    jobs = {}
    for index, row in enumerate((probe or {}).get("running", []) or []):
        if str(row.get("task") or "").startswith(prefix):
            jobs[row.get("job", "remote-%d" % index)] = row
    for row in headroom_runtime.registrations(LOCAL_RUN):
        if (row.get("host") == name and row.get("pid") != os.getpid() and row.get("state") != "queued"
                and str(row.get("task") or "").startswith(prefix)):
            jobs[row.get("job", "local-%s" % row["pid"])] = row
    running = sum(1 for row in jobs.values() if row.get("state") != "collecting")
    note = "part cap %s %s* %d/%d" % (name, prefix, running, cap)
    return running < cap, note


def mac_overflow_lane(job):
    named = str(job.get("named_lane") or os.environ.get("COMPUTE_LANE") or "").strip().lower()
    if named in QUEUE_LANES:
        return named
    lane = job_queue_lane(job)
    return "batch" if lane == "work" and job.get("suite") else lane


def suite_gate(name, probe, cfg):
    """Standing suite requirements. CIQ decides which waiting lane goes first."""
    return part_cap_gate(name, probe, cfg)


def unit_batch_plan(name, probe, cfg):
    return unit_batch_admission.plan(cfg, _GATE_JOB, name, probe, time.time())


def mini_start_slot_block(name, probe, cfg):
    allowed, reason = suite_gate(name, probe, cfg)
    return None if allowed else "suite gate: %s" % (reason or "blocked")


def try_reserve(name, cfg, lr, info, start_record=None):
    # Recompute against the final fresh probe. The wrapper commits only a successful reservation.
    checked_probe = _GATE_JOB.get("ciq_checked_probes", {}).get(name)
    if _GATE_JOB.get("healthy_host") or gate_admission.gate_wait_reached(_GATE_JOB):
        probe, eligible = gate_admission.gate_reservation_probe(_GATE_JOB, name, cfg, checked_probe, cached_probe, admit_on_cpu)
        if not eligible:
            return False
    elif checked_probe is not None:
        probe = checked_probe
    else:
        probe = admission_probe(name, cfg, fresh=True)
        if not probe and ciq_shadowed("host probe unavailable"):
            probe = last_good_probe(name, cfg, PROBE_SHADOW_MAX_AGE_S)     # step 7: probe_missing in shadow
    selected = unit_batch_plan(name, probe, cfg) or _GATE_JOB.get("unit_batch_admission")
    with unit_batch_admission.provisional(_GATE_JOB, selected):
        ok = _try_reserve(name, cfg, lr, unit_batch_admission.registration(info, selected), probe, start_record)
    if ok:
        unit_batch_admission.commit(_GATE_JOB, selected)
    return ok


def take_placement_turn(name):
    if name not in _GATE_JOB.get("ciq_placement_turns", ()):
        return True
    try:
        return ciq_client.take_turn(name) is True
    except (OSError, ValueError):
        return False
    except Exception as error:
        ciq_client_failed(error)
        return False


CIQ_HEAL_TRIES = 3        # re-imports of the client module before the job stops asking for starts
CIQ_HEAL_PAUSE_S = 60


def ciq_client_failed(error):
    """The client module could not make a start that the queue offered: an old module that a heavy process imported
    before a CIQ rollback and roll-forward has no take_turn (11-24: 60 clients lost every offered start for 60-97 min).
    Re-import the module of the current release; the next pass says hello again with the job's first queue time, so
    the job keeps its place. After CIQ_HEAL_TRIES failed heals the job stays queued, asks for no start for
    CIQ_HEAL_PAUSE_S at a time and alerts once (rule R147: never exit for this). Waiting for room never comes here."""
    global ciq_client
    heal = _GATE_JOB.setdefault("ciq_heal", {"fails": 0})
    heal["fails"] += 1
    heal["cause"] = "%s: %s" % (type(error).__name__, str(error)[:160])
    if heal["fails"] <= CIQ_HEAL_TRIES:
        import importlib
        old = ciq_client
        try:
            old._drop(failed=False)        # leave the queue now; the next hello takes the place back
        except Exception:
            pass
        sys.modules.pop("ciq_client", None)
        importlib.invalidate_caches()
        try:
            ciq_client = importlib.import_module("ciq_client")
            say("CIQ client could not take a start (%s); re-imported it, the job keeps its place" % heal["cause"])
            return
        except Exception as again:
            ciq_client = old
            heal["cause"] += "; re-import failed: %s: %s" % (type(again).__name__, str(again)[:160])
    heal["pause_until"] = time.time() + CIQ_HEAL_PAUSE_S
    if not heal.get("alerted"):
        heal["alerted"] = True
        heal["alert"] = ("heavy job %s pid %d on %s: the CIQ client cannot take offered starts (%s) after %d re-imports; "
                         "the job stays queued and asks for a start every %d s" % (
                             _GATE_JOB.get("job"), os.getpid(), socket.gethostname().split(".")[0], heal["cause"], CIQ_HEAL_TRIES,
                             CIQ_HEAL_PAUSE_S))


def _try_reserve(name, cfg, lr, info, probe, start_record=None):
    """Register a measured placement under the shared admission lock."""
    refusals = _GATE_JOB.setdefault("reservation_refusals", {})
    refusals.pop(name, None)
    def reject(reason):
        refusals[name] = reason
        return False
    p = probe      # final probe, also used to size the bounded worker count
    info = dict(info)
    if "disk_need_gb" in info:
        info["disk_need_gb"] = candidate_disk_need(name, cfg, info["disk_need_gb"])
    os.makedirs(LOCAL_RUN, exist_ok=True)
    with open(os.path.join(LOCAL_RUN, ".lock"), "a") as lk:
        fcntl.flock(lk, fcntl.LOCK_EX)
        if host_excluded(name, cfg):
            return reject("host excluded during admission")
        checked_turn = name in _GATE_JOB.get("ciq_memory_turns", ())
        checked_disk = name in _GATE_JOB.get("ciq_checked_probes", {})
        if blocked := mini_hard_block(name, p, cfg, checked_turn=checked_turn, checked_disk=checked_disk):
            return reject(blocked)
        if (blocked := mini_start_slot_block(name, p, cfg)) and not ciq_shadowed(blocked):
            return reject(blocked)
        if not take_placement_turn(name):
            return reject("CIQ placement turn expired or could not be confirmed")
        if start_record is not None:
            record_whole_host_start(name, start_record, *whole_host_probe(name, p))
        by_host = _GATE_JOB.get("mem_fp_by_host") or {}
        write_json_atomic(lr, dict(info, host=name, placed_at=time.time(), mem_ask_gb=_GATE_JOB.get("mem_gb"),
                                   mem_fp_gb=by_host.get(name) or by_host.get("*"),
                                   mem_peak_s=host_memory_peak_age(_GATE_JOB, name)))
        return True


def queue_note(msg, state, quiet=False, **fields):
    """Record a queue event; quiet events do not reach the caller."""
    if time.time() - state.get("t", 0) < 60:
        return
    state["t"] = time.time()
    if not quiet:
        say(msg)
    try:
        with open(os.path.join(DATA, "queue.log"), "a") as f:
            f.write(json.dumps(dict(ts=now_iso(), pid=os.getpid(), msg=msg, **fields)) + "\n")
    except OSError:
        pass


def record_outside_start(rec, plug, machine):
    """The start of an outside run in the queue log (event lease_start: the name that its readers know)."""
    queue_note("%s accepted job=%s machine=%s" % (plug, rec["job"], machine), {})
    queue_note("%s outside start" % plug, {}, quiet=True, event="lease_start", job=rec["job"], provider=plug,
               machine=machine, started_at=now_iso())


# ====================== Pro admission ======================
# Jobs come in four kinds: quick (one-file lint/format/tsc/vitest/node --test), medium, heavy (suites, builds,
# project-wide tsc) and browser. Quick jobs start on the Pro right away; medium/heavy may spill to the Pro only
# when the minis are full and they've waited long enough (pro.pro_bias_s).
# Every Pro start must pass the reserve: >= pro.min_avail_gb_after GB still available after the job's static
# memory guess (pro.mem_gb), no swap-ins/outs in the last minute (vm_stat deltas, not swap used), load1 <
# pro.max_load1, and per-kind / overflow concurrency caps. Pressure only blocks new admissions; running jobs finish.
LOCAL_OVERFLOW_TOOLS = ["eslint", "prettier", "vitest run", "vitest related", "tsc", "node --test"]   # only with explicit files
OVERFLOW_FILE_RX = re.compile(r"\.([cm]?[jt]sx?|vue|svelte|css|scss|json|md|mdx|ya?ml|html)$")
OVERFLOW_VAL_FLAGS = {"-c", "--config", "--max-warnings", "-t", "--testNamePattern", "--project", "--reporter",
                      "-f", "--format", "--ignore-path", "--ext", "--rule", "--parser", "--plugin",
                      "--maxWorkers", "--minWorkers", "--pool", "--environment", "--testTimeout", "--outputFile",
                      "--root", "--dir", "-r", "--cache-location", "--target", "--module", "--jsx", "--lib",
                      "--moduleResolution", "--types", "--test-reporter", "--test-name-pattern", "--test-concurrency"}
NODE_TOOL_RX = [(re.compile(r"(^|/)vitest(\.mjs)?$"), "vitest"), (re.compile(r"(^|/)eslint(\.c?js)?$"), "eslint"),
                (re.compile(r"(^|/)tsc$"), "tsc"), (re.compile(r"(^|/)prettier(\.c?js)?$"), "prettier")]
PIPE_FILTERS = {"tail", "head", "grep", "egrep", "tee", "cat", "sed", "awk", "sort", "uniq", "wc", "cut", "tr"}
PRO_DEFAULTS = {
    "enabled": True, "min_avail_gb_after": 8, "max_load1": 10, "max_swap_pages_per_min": 0,
    "mem_gb": {"quick": 0.5, "medium": 2, "heavy": 4, "browser": 3},
    "max_jobs": {"quick": 6, "medium": 2, "heavy": 2, "browser": 0}, "max_overflow_total": 2,
    "est_run_s": {"quick": 30, "medium": 120, "heavy": 600, "browser": 300},
    "pro_bias_s": {"quick": 0, "medium": 120, "heavy": 180, "browser": None}, "mini_copy_s": 2,
    "forced_fallback_after_s": 300, "forced_quick_pro_after_s": 20, "nice": 10, "safety_cap_s": 1800, "mem_settle_s": 30,
    "browser_patterns": ["playwright", "chrom", "puppeteer", "storybook", "headless", "webkit"] + BROWSER_WORDS + ["parity",
                         "e2e", "browser", "test:storybook"],
    "heavy_patterns": [r"\bnpm (test|t|run(-script)? (test|build|typecheck|type-check|check|coverage)\S*)\b",
                       r"\bnpm --prefix \S+ (test|t|run (test|build|typecheck)\S*)\b", r"\b(vite|next) build\b",
                       r"\bwebpack\b", r"\bturbo\b", r"\btsc\b", r"\bvitest\b", r"\bjest\b", r"coverage",
                       r"\bcargo (test|build|clippy)\b", r"\bgo test\b", r"\bmake\b", r"\bdocker\b"],
}


def pro_cfg(cfg):
    d = dict(PRO_DEFAULTS)
    d.update({k: v for k, v in (cfg.get("local_lane") or {}).items() if not k.startswith("_")})
    return d


PRO_KIND_CPUS = {"quick": 1, "medium": 2, "heavy": 3, "browser": 2}


def pro_job_cpus(kind, want=None):
    """CPUs a Pro job counts against pro.max_cpus: the job's min cpus (what a Pro copy caps vitest to), else by kind."""
    if want and int(want[0]) > 0:
        return max(1, int(want[0]))
    return PRO_KIND_CPUS.get(kind, 2)


def pro_refused(cfg, extra_env):
    value = extra_env.get("COMPUTE_PRO_OK", os.environ.get("COMPUTE_PRO_OK"))
    return pro_cfg(cfg).get("require_opt_in") is True and value != "1"


def pro_opt_out(extra_env):
    """True when the caller set COMPUTE_PRO_OK=0 (env or -e): the job never runs on the Pro."""
    value = extra_env.get("COMPUTE_PRO_OK", os.environ.get("COMPUTE_PRO_OK"))
    return value is not None and str(value).strip() == "0"


def pro_browser_refusal(command, cfg):
    if int(pro_cfg(cfg).get("max_jobs", {}).get("browser", 0)) <= 0:
        return "browser jobs disabled on the Pro"
    if not pro_copies_cfg(cfg).get("enabled"):
        return "browser jobs require Pro copies"
    if re.search(r"(?i)/Applications/Google\s*Chrome|--channel(?:[=\s]+)[\"']?chrome|--headed|--ui(?:[=\s]|$)", command):
        return "Pro browser jobs require bundled headless Chromium"
    if not re.search(r"(^|[\s/;&|(])(node|npx|npm|pnpm|yarn)\s", command):
        return "Pro browser jobs require a Node Playwright command"
    return next(("refuse pattern %s" % p for p in pro_cfg(cfg).get("refuse_patterns", [])
                 if re.search(p, command)), None)


def _tool_argv(a, cfg):
    """Return (tool, files) for a quick tool run. ESLint also accepts directory targets."""
    a = list(a)
    while a and re.match(r"^[A-Za-z_][A-Za-z0-9_]*=", a[0]):     # FOO=1 npx ...
        a.pop(0)
    if a and os.path.basename(a[0]) in ("npx", "bunx"):
        a = a[1:]
    elif a[:2] in (["npm", "exec"], ["pnpm", "exec"], ["yarn", "exec"]):
        a = a[2:]
    while a and a[0].startswith("-"):
        a.pop(0)
    if not a:
        return None
    if os.path.basename(a[0]) == "node" and len(a) > 1 and not a[1].startswith("-"):
        for rx, name in NODE_TOOL_RX:                          # node node_modules/vitest/vitest.mjs run f.test.ts
            if rx.search(a[1]):
                a = [name] + a[2:]
                break
    a[0] = os.path.basename(a[0])
    tools = cfg.get("local_overflow_tools") or pro_cfg(cfg).get("quick_tools") or LOCAL_OVERFLOW_TOOLS
    for t in tools:
        tt = t.split()
        if a[:len(tt)] != tt:
            continue
        files, skip = 0, False
        for x in a[len(tt):]:
            if skip:
                skip = False
            elif x in ("-w", "--watch", "--ui") or x.startswith(("--coverage", "--browser")) or \
                    (tt[0] == "tsc" and (x in ("-p", "--project", "-b", "--build") or x.startswith("--project="))):
                return None                            # watch / coverage / browser mode / project-wide tsc
            elif x == "--":
                continue
            elif x.startswith("-"):
                skip = x in OVERFLOW_VAL_FLAGS
            elif OVERFLOW_FILE_RX.search(x):
                files += 1
            elif tt[0] != "eslint":
                return None                            # a directory / whole-project target
        return (t, files) if files > 0 or tt[0] == "eslint" else None
    return None


def small_local_job(argv, shell, cfg):
    """Tool name for quick explicit-file checks or ESLint directory checks, else None.
    Project-wide tsc, watch, and browser runs are excluded. Shell strings are accepted when they are only `cd DIR &&` steps, that
    one command, output redirects and pipes into tail/head/grep/tee/..; no $, backticks, globs, subshells."""
    if not shell:
        r = _tool_argv(argv, cfg)
        return r[0] if r else None
    s = argv[0]
    if any(c in s for c in "$`*?(){}<\n\\"):
        return None
    s = re.sub(r"(^|\s)\d?>>?(&\d|\s*[^\s&|;]+)", " ", s)        # 2>&1, >out.log, >> x
    parts = re.split(r"\s*(&&|\|\||;|\|)\s*", s.strip())
    found, sep = None, None
    for i, seg in enumerate(parts):
        if i % 2:
            sep = seg
            continue
        if "&" in seg or not seg:
            return None
        try:
            a = shlex.split(seg)
        except ValueError:
            return None
        if not a:
            return None
        if sep == "|":
            if os.path.basename(a[0]) not in PIPE_FILTERS:
                return None
            continue
        if a[0] == "cd" and len(a) == 2:
            continue
        if found:
            return None                                # two tool runs: not "one quick job"
        r = _tool_argv(a, cfg)
        if not r:
            return None
        found = r[0]
    return found


def job_kind(argv, shell, cmdstr, cls, cfg, forced_class=None):
    """quick / medium / heavy / browser (static classes; memory guesses per kind in routing.json pro.mem_gb)."""
    pc = pro_cfg(cfg)
    low = cmdstr.lower()
    if forced_class == "browser":
        return "browser"
    browserish = forced_class != "compute" and any(p in low for p in pc["browser_patterns"])
    t = small_local_job(argv, shell, cfg)
    if t and (t.split()[0] in ("eslint", "prettier", "tsc") or not browserish):
        return "quick"                                 # lint/format/typecheck of files never starts a browser
    if browserish or cls == "browser":
        return "browser"
    if any(re.search(p, cmdstr) for p in pc["heavy_patterns"]):
        return "heavy"
    return "medium"


def _vm_swaps():
    if not is_mac():
        return None
    try:
        out = subprocess.run(["/usr/bin/vm_stat"], capture_output=True, text=True, timeout=5).stdout
        si = int(re.search(r"Swapins:\s+(\d+)", out).group(1))
        so = int(re.search(r"Swapouts:\s+(\d+)", out).group(1))
        return si + so
    except Exception:
        return None


def pro_swap_rate():
    """-> (swap-ins+outs per minute over the last ~minute, window_s), or (None, 0) if unknown. Samples are shared
    by all heavy processes in CACHE/swap-samples.json; with no sample >= 5s old it measures over 2s."""
    ensure_cache()
    f = os.path.join(CACHE, "swap-samples.json")
    now = time.time()
    cur = _vm_swaps()
    if cur is None:
        return None, 0
    try:
        samples = [x for x in json.load(open(f)) if now - x[0] <= 240]
    except Exception:
        samples = []
    old = [x for x in samples if 50 <= now - x[0] <= 180] or [x for x in samples if now - x[0] >= 5]
    if not samples or now - samples[-1][0] >= 5:
        samples.append([now, cur])
        try:
            write_json_atomic(f, samples)
        except Exception:
            pass
    if old:
        t0, v0 = min(old, key=lambda x: abs((now - x[0]) - 60))
    else:
        time.sleep(2)
        t0, v0, now, cur = now, cur, time.time(), _vm_swaps()
        if cur is None:
            return None, 0
    dt = max(now - t0, 1.0)
    return max(cur - v0, 0) * 60.0 / dt, int(dt)


def pro_mem_avail_gb():
    """GB the Pro has available: kern.memorystatus_level (memory_pressure's 'free percentage') x hw.memsize."""
    if not is_mac():
        return None, None
    try:
        out = subprocess.run(["/usr/sbin/sysctl", "-n", "kern.memorystatus_level", "hw.memsize"],
                             capture_output=True, text=True, timeout=5).stdout.split()
        return int(out[0]) / 100.0 * int(out[1]) / 2 ** 30, int(out[0])
    except Exception:
        return None, None


def pro_running():
    return [row for row in headroom_runtime.registrations(LOCAL_RUN) if row.get("host") == LOCAL_HOST]


def pro_admit(kind, cfg, tools=(), lr=None, info=None):
    """-> (ok, why). With lr, an admitted job is registered atomically (running/.lock) as host LOCAL_HOST."""
    pc = pro_cfg(cfg)
    if not pc.get("enabled", True):
        return False, "Pro routing disabled (pro.enabled)"
    spec = _GATE_JOB.get("node_requirement")
    if spec and (reason := node_requirement_block(spec, node_need.inventory(PRO_BASE))):
        return False, reason
    if lr is not None and _GATE_JOB:
        missing = [tool for tool in tools if not shutil.which(tool)]
        enforced = dict(cfg, disk_gate=dict(cfg.get("disk_gate") or {}, enabled=True, floor_observe_hosts=[]))
        disk_ok, disk_reason = disk_gate(LOCAL_HOST, enforced)
        reason = ("required tool unavailable: " + ", ".join(missing) if missing else
                  "job directory is not writable" if not os.access(PRO_BASE if os.path.isdir(PRO_BASE) else DATA, os.W_OK) else
                  disk_reason if not disk_ok else None)
        if reason:
            return False, reason
    cap = int((pc.get("max_jobs") or {}).get(kind, 0))
    if kind == "browser":
        cap = min(cap, 1)
    if reason := local_placement_block(kind, cap, cfg, _GATE_JOB):
        return False, reason
    if lr is not None:
        pro_gc_before_placement(cfg)
    missing = [t for t in tools if not shutil.which(t)]
    if missing:
        return False, "Pro lacks %s" % ",".join(missing)
    load1 = os.getloadavg()[0]
    sw, win = pro_swap_rate()
    if sw is None:
        return False, "Pro swap activity unknown (vm_stat)"
    if sw > pc["max_swap_pages_per_min"]:
        return False, "Pro swapping (%.0f pages/min over %ds)" % (sw, win)
    need = float((pc.get("mem_gb") or {}).get(kind, 2))
    os.makedirs(LOCAL_RUN, exist_ok=True)
    with open(os.path.join(LOCAL_RUN, ".lock"), "a") as lk:
        fcntl.flock(lk, fcntl.LOCK_EX)
        try:
            free = pro_free_gb()
        except OSError:
            return False, "Pro disk free space unknown"
        floor = pro_gc_floor_gb(cfg)
        if free < floor:
            return False, "Pro disk free %.1f GiB below %.1f GiB floor" % (free, floor)
        suite_ok, suite_note = suite_gate(LOCAL_HOST, None, cfg)
        if not suite_ok:
            return False, suite_note
        if measured_pro(cfg) is None:
            return False, "Pro CPU or memory unavailable, or measured limit reached"
        run = pro_running()
        n_kind = sum(1 for j in run if j.get("kind", "quick") == kind)
        n_over = sum(1 for j in run if j.get("kind") in ("medium", "heavy"))
        if n_kind >= cap:
            return False, "Pro already runs %d/%d %s jobs" % (n_kind, cap, kind)
        if kind in ("medium", "heavy") and n_over >= int(pc["max_overflow_total"]):
            return False, "Pro already runs %d/%s overflow jobs" % (n_over, pc["max_overflow_total"])
        avail, lvl = pro_mem_avail_gb()
        if avail is None:
            return False, "Pro memory unknown (sysctl)"
        now = time.time()
        pending = sum(float(j.get("mem_gb", 0)) for j in run if now - j.get("start", 0) < pc["mem_settle_s"])
        after = avail - pending - need
        if after < pc["min_avail_gb_after"]:
            return False, "Pro reserve: %.1f GB avail (%d%%) - %.1f just started - %.1f this job = %.1f < %s GB" % (
                avail, lvl, pending, need, after, pc["min_avail_gb_after"])
        gok, gnote = disk_gate(LOCAL_HOST, cfg, None, kind)
        if not gok:
            return False, "Pro " + gnote
        why = "Pro admits %s: load1 %.1f, mem %.1f GB avail -> %.1f after, swap %.0f/min, Pro jobs %d; %s" % (
            kind, load1, avail, after, sw, len(run), gnote)
        if lr and _GATE_JOB.get("merge_batch_managed") and ciq_note("take", LOCAL_HOST) is False:
            say("CIQ refused the %s start: the merge batch turn moved; waiting again" % LOCAL_HOST)
            return False, "CIQ refused the start: the merge batch turn moved"
        if lr:
            write_json_atomic(lr, dict(info or {}, pid=os.getpid(), host=LOCAL_HOST, cpus=0, kind=kind, mem_gb=need,
                                       start=now, no_kill=True))
        return True, why


def measured_pro(cfg):
    path = os.path.join(CACHE, "measured-pro.json")
    cached = {}
    try:
        with open(path) as stream:
            cached = json.load(stream)
        if time.time() - cached["t"] < 5:
            cpu, mem = cached["cpu_pct"], cached["mem_pct"]
            if cpu is not None and mem is not None:
                return (100 - cpu) / 100 if 0 <= cpu < 100 and 0 <= mem < 90 else None
    except (OSError, ValueError, KeyError, TypeError):
        pass
    cpu, state, _ = pro_cpu_pct(cached.get("cpu_state"), ewma_s=10.0)
    _, free = pro_mem_avail_gb()
    mem = 100 - free if free is not None else None
    try:
        ensure_cache()
        write_json_atomic(path, {"t": time.time(), "cpu_pct": cpu, "mem_pct": mem, "cpu_state": state})
    except OSError:
        pass
    if cpu is None or mem is None or not (0 <= cpu < 100 and 0 <= mem < 90):
        return None
    return (100 - cpu) / 100


def admission_jobs(name, probe):
    """Reconcile remote jobs with live local registrations, keeping confirmed completions out."""
    rows = {}
    completed = (probe or {}).get("completed") or {}
    own_job = (_GATE_JOB or {}).get("job")
    for i, row in enumerate((probe or {}).get("running") or []):
        if isinstance(row, dict):
            # A previous attempt with the same id may still be executing remotely.
            # Never hide a confirmed running process; ignore only its stale preparation row.
            if own_job and row.get("job") == own_job and row.get("phase") != "run":
                continue
            finished = positive(completed.get(row.get("job")))
            started = positive(row.get("start") or row.get("placed_at") or row.get("started_at"))
            if finished is not None and started is not None and finished >= started:
                continue
            rows[row.get("job") or ("remote", i)] = row
    registrations = [row for row in headroom_runtime.registrations(LOCAL_RUN) if row.get("host") == name]
    process_table = lane_process_table() if registrations else None
    for row in registrations:
        if row.get("pid") == os.getpid() or (own_job and row.get("job") == own_job):
            continue
        if not registration_owner_matches(row, process_table):
            # A remote child can outlive its client. Keep its peak metadata while it actually runs.
            if row.get("job") in rows:
                rows[row["job"]] = dict(row, **rows[row["job"]])
            continue
        job = row.get("job")
        if not job:
            job = ("local", row.get("pid"))
        placed = positive(row.get("placed_at"))
        finished = positive(completed.get(job))
        if row.get("state") in ("queued", "collecting") or (finished is not None and placed is not None and finished >= placed):
            rows.pop(job, None)
        else:
            remote = rows.get(job, {})
            rows[job] = dict(remote, **row)
            # The runner knows the effective worker cap. The caller's preparation record has the pooled estimate.
            if positive(remote.get("cpu_family_p90")) is not None:
                rows[job]["cpu_family_p90"] = remote["cpu_family_p90"]
    return list(rows.values())


def measured_mini(name, p, cfg, relax=False, need=0, allow_gc=False, reason=None, need_is_legacy=False, defer_memory=False):
    selected = unit_batch_plan(name, p, cfg)
    with unit_batch_admission.provisional(_GATE_JOB, selected):
        return _measured_mini(name, p, cfg, relax, min(need, selected['cpus']) if selected and need else need,
                              allow_gc, reason, need_is_legacy, defer_memory)


def measured_idle_cores(probe, cores):
    """Measured idle CPU for ranking and status. CIQ decides CPU admission."""
    busy = probe.get("cpu_busy")
    if not isinstance(busy, (int, float)) or isinstance(busy, bool) or not math.isfinite(busy) or busy < 0:
        return None
    return max(0.0, cores - busy)


def _measured_mini(name, p, cfg, relax=False, need=0, allow_gc=False, reason=None, need_is_legacy=False, defer_memory=False):
    blocked = mini_hard_block(name, p, cfg, allow_gc=allow_gc, defer_memory=defer_memory)
    if blocked:
        if reason is not None:
            reason["reason"] = blocked
        return None
    cores = p.get("ncpu") or (cfg.get("machines") or {}).get(name, {}).get("cores") or 10
    return (measured_idle_cores(p, cores) or 0.0) / cores


def memory_free_checks(name, p, cfg):
    mem = p.get("mem_free_pct")
    mem_floor = MEMORY_GUARD["min_mem_free_pct"] + host_headroom(name, cfg)
    if type(mem) not in (int, float) or not 0 <= mem <= 100:
        yield ["lt", None, mem_floor, "memory measurement unavailable"]
    else:
        yield ["lt", mem, mem_floor, "memory free %.1f%% below %.1f%%" % (mem, mem_floor)]


def mini_memory_block(name, p, cfg):
    why = memory_check_refusal(memory_free_checks(name, p, cfg))
    return why or mini_memory_guard(name, p, cfg)[1]


def mini_hard_block(name, p, cfg, allow_gc=False, defer_memory=False, checked_turn=False, checked_disk=False):
    """Check capability and disk. CIQ evaluates the memory facts for an acknowledged turn."""
    if not p:
        return "host probe unavailable"
    if blocked := job_capability_block(p, _GATE_JOB):
        return blocked
    if not (defer_memory or checked_turn):
        if blocked := mini_memory_block(name, p, cfg):
            return blocked
    elif blocked := job_root_block(name, p, cfg):
        return blocked
    if p.get("disk_slow"):
        return "disk slow: " + disk_slow_note(p)
    if checked_disk:
        return None
    disk_ok, disk_reason = disk_gate(name, cfg, p, allow_gc=allow_gc)
    return None if disk_ok else disk_reason


def probe_memory_timestamp(probe):
    return positive(probe.get("memory_at")) or positive(probe.get("_probe_t"))


def host_memory_peak_age(job, host):
    ages = job.get("mem_peak_by_host") or {}
    return ages.get(host) or ages.get("*")


def ciq_host_probe(name, probe, cfg):
    """Supply measured CPU and the memory facts that CIQ uses before granting a turn."""
    report = dict(probe, ncpu=probe.get("ncpu") or (cfg.get("machines") or {}).get(name, {}).get("cores") or 10,
                  cpu_at=positive(probe.get("cpu_at")) or positive(probe.get("_probe_t")))
    if probe.get("load_raw") is not None:
        report["load"] = probe["load_raw"]
    report["cpu_jobs"] = {
        row["job"]: used
        for row in probe.get("running") or ()
        if isinstance(row, dict) and row.get("job") and (used := known_running_cpu(row)) is not None
    }
    report["cpu_grants"] = {
        row["job"]: {"cpus": granted, "started": started}
        for row in probe.get("running") or ()
        if isinstance(row, dict) and row.get("job")
        and (started := positive(row.get("start")) or positive(row.get("started_at")))
        and (granted := positive(row.get("granted_cpus")) or positive(row.get("peak_reservation_cpus"))
                        or positive(row.get("reservation_cpus")) or positive(row.get("cpus")))
    }
    checks = list(memory_free_checks(name, probe, cfg))
    report["memory_guard"] = checks
    if checks[0][1] is not None:
        used, line, swap_note = memory_use_sample(name, probe, cfg)
        checks.extend(memory_guard_floor(name, probe, cfg))
        checks.extend(memory_used_checks(name, probe, cfg, used, line, swap_note))
        checks.extend(memory_pressure_checks(name, probe, cfg))
        if used is not None:
            inputs = memory_ask_inputs(name, probe, cfg, used, line)
            if inputs is not None:
                inputs["starts"] = {
                    row["job"]: {
                        "ask_gb": positive(row.get("mem_fp_gb")) or positive(row.get("mem_ask_gb")),
                        "run_at": positive(row.get("start")) if row.get("phase") == "run" else None,
                        "peak_after_s": positive(row.get("mem_peak_s")),
                        "rss_gb": positive(row.get("rss_measured_gb")),
                    }
                    for row in admission_jobs(name, probe) if row.get("job") and not row.get("grant")
                }
                report["memory_asks"] = inputs
    return report



def overflow_requested(env, cls, forced_host, strict_host):
    """COMPUTE_OVERFLOW=1 (or COMPUTE_<PLUG>_OVERFLOW=1): a browser job, a strictly pinned job or a pre-land gate may
    still go to an outside runner when the queue gives the go."""
    asked = env.get("COMPUTE_OVERFLOW") == "1" or any(
        env.get(outside_job.switch(name, "OVERFLOW")) == "1" for name in outside_names())
    return asked and (cls == "browser" or bool(forced_host and strict_host) or bool(_GATE_JOB.get("preland")))


def job_argv(args, shell):
    return ["/bin/bash", "-c", args[0]] if shell else args


def ciq_required(cfg=None):
    """True when this caller host must not admit a job without the queue's order (fail closed): env
    CIQ_REQUIRED=1, or routing.json ciq_required (the host overlay of a second caller host sets it). CIQ_REQUIRED=0
    turns it off. Off by default: the first caller host keeps failing open."""
    value = os.environ.get("CIQ_REQUIRED", "").strip()
    if value in ("0", "1"):
        return value == "1"
    return (cfg or {}).get("ciq_required") is True


def ciq_no_answer(miss):
    """The words for one pass that had no answer from the queue. The queue did not stop
    (callers read "no queue socket" as an outage and asked whether to resend); the job keeps its place and waits."""
    miss = miss or {}
    why = str(miss.get("why") or "no answer")
    seconds = miss.get("s")
    timing = "%s, %.1f s" % (why, float(seconds)) if seconds else why
    return "queue did not answer this pass (%s); the job keeps waiting, do not resend" % timing


def ciq_closed(candidates, capacity_reasons, why, note=None):
    """Fail closed. No host (mini or Pro) is a candidate in this pass; the job waits for the queue."""
    reason = "queue required (CIQ_REQUIRED): " + why
    for _, name in candidates:
        capacity_reasons[name] = reason
    del candidates[:]
    if _GATE_JOB is not None:
        _GATE_JOB["ciq_closed"] = reason
    queue_note(note or ("ciq required: %s; waiting for the queue" % why), globals().setdefault("_CIQ_CLOSED_NOTE", {}))


def ciq_pass(cls, forced, hard_pin, reserve, started, want, candidates, capacity_reasons, incapable, slotless, probes,
             cfg=None):
    """Tell this pass to the queue. In order mode, keep only the minis where it is this job's turn.
    With ciq_required, a pass without the queue's order keeps no candidate (no fail open). Without the order, the
    configured machines stay only when the routing file sets local_fallback true (one caller, no queue)."""
    current_job = _GATE_JOB or {}
    required = (ciq_required(cfg) or current_job.get("gate_wait_until") is not None
                or bool(current_job.get("quiet_hotfix") or current_job.get("merge_batch_managed")))
    managed_hosts = set((cfg or {}).get("machines") or ())    # the queue orders every machine

    def no_order(why, note=None):
        if required:
            ciq_closed(candidates, capacity_reasons, why, note=note)
        elif not (cfg or {}).get("_queue_optional"):
            for item in [item for item in candidates if item[1] in managed_hosts]:
                candidates.remove(item)
                capacity_reasons[item[1]] = ("ciq required by local_fallback false: start ciq (ciq.py serve; ciq.py "
                                             "mode order) or set local_fallback true for one caller; " + why)

    if _GATE_JOB:
        _GATE_JOB.pop("ciq_closed", None)
        _GATE_JOB.pop("ciq_memory_turns", None)
        _GATE_JOB.pop("ciq_checked_probes", None)
        _GATE_JOB.pop("ciq_placement_turns", None)
    if not ciq_client or not _GATE_JOB:
        if _GATE_JOB:
            no_order("the ciq client is not installed")
        return None
    heal = _GATE_JOB.get("ciq_heal") or {}
    if heal.get("alert"):
        ciq_heal_alert(heal.pop("alert"), cfg)
    if heal.get("pause_until", 0) > time.time():
        for _, name in candidates:          # this pass reports no fit, so the queue gives its turns to other jobs
            capacity_reasons[name] = "CIQ client cannot take a start (%s); asks again in %d s" % (
                heal["cause"], heal["pause_until"] - time.time())
        del candidates[:]
    try:
        queue_probes = dict(probes)
        for _, name in candidates:
            if name != LOCAL_HOST and probes.get(name):
                probe = probes[name]
                report = ciq_host_probe(name, probe, cfg or {})
                if cfg and name in cfg.get("machines", {}):
                    disk = []
                    enforced = dict(cfg, disk_gate=dict(cfg.get("disk_gate") or {}, enabled=True,
                                                       floor_observe_hosts=[]))
                    inputs = {} if cfg["machines"][name].get("storage_budget") else None
                    disk_gate(name, enforced, probe, checks=disk, disk_inputs=inputs)
                    report.update(disk_guard=disk, sample_at=probe_memory_timestamp(probe))
                    if inputs is not None:
                        inputs["budget"] = probe.get("storage_budget")
                        report["disk_inputs"] = inputs
                guards = (_GATE_JOB.get("router_guards") or {}).get(name)
                if guards:
                    report["router_guards"] = [{"why": ciq_client.why_of(text), "msg": str(text)[:160]} for text in guards]
                queue_probes[name] = report
        # take_refusal: a refused take of a local start or an outside start is not started (the queue may then expire
        # offers). overflow_capable: the installed plugs, when heavy's own rules let this job go outside.
        job = dict(_GATE_JOB, overflow_capable=outside_names() if _GATE_JOB.get("outside_ok") else [], funding_protocol=True, take_refusal=True)
        if job.get("merge_batch"):
            job["merge_batch_local"] = any(name == LOCAL_HOST for _, name in candidates)
        reply = ciq_client.report(job, cls, forced, hard_pin, reserve is None, started, want, candidates,
                                  capacity_reasons, incapable, slotless, queue_probes)
        if (required or managed_hosts) and not (reply and reply.get("mode") == "order"):
            if not reply:
                text = ciq_no_answer(getattr(ciq_client, "last_miss", lambda: None)())
                no_order(text, note=text)
            else:
                no_order("queue mode %s" % reply.get("mode"))
            return reply
        # A dry run (`heavy where`) gets the same answer as a real run. The local agent claims a GitHub runner after
        # `where` says yes; a yes that ignored a kept mini, the burst limit or an earlier job cost 17 of 37 claims.
        if reply and reply.get("mode") == "order":
            turn = reply.get("turn") or ()
            if reply.get("placement") is True:
                _GATE_JOB["ciq_placement_turns"] = [name for name in turn if name in managed_hosts]
            checked = reply.get("memory_guard_checked") or ()
            _GATE_JOB["ciq_memory_turns"] = [host for host in turn if host in checked]
            _GATE_JOB["ciq_checked_probes"] = {host: probes[host] for host in reply.get("host_snapshot_checked", ())
                                              if host in turn and host in probes}
            hold = reply.get("merge_batch_hold") if job.get("merge_batch") else None
            for item in candidates[:]:
                name = item[1]
                if hold:                      # the batch waits for its project's turn, on every host
                    candidates.remove(item)
                    capacity_reasons[name] = hold
                elif name in managed_hosts and reply.get("placement") is not True and ciq_proto() >= 3:
                    candidates.remove(item)
                    capacity_reasons[name] = "host requires CIQ CPU placement"
                elif name != LOCAL_HOST and name not in turn:
                    candidates.remove(item)
                    capacity_reasons[name] = ciq_client.deny_reason(name)
            if job.get("merge_batch"):
                _GATE_JOB["merge_batch_managed"] = reply.get("merge_batch_managed") is True
        return reply
    except Exception:
        no_order("queue call failed")
        return None


# ---- STRICT-RULES-ROOT step 7: heavy's own rules take the mode of CIQ's rule registry ----------
# The part cap, the 85 % memory guard and the probe check are heavy's decisions. CIQ's registry (ciq_rules) gives
# each rule a mode, enforce or shadow (policy rules.<id>.mode or a self-demotion). Heavy sends a part-cap refusal to
# CIQ as a router guard of a fitting host; CIQ refuses it as before in enforce. Each reply lists the text patterns
# of the router rules in shadow (router_shadow); heavy skips its own check of a text that one of them matches.
PROBE_SHADOW_MAX_AGE_S = 600     # probe_missing in shadow: the last good sample of the host, at most this old


def ciq_router_shadow(reply=None):
    """The compiled patterns of the router rules in shadow: this reply's router_shadow, or the client's last reply."""
    if reply is None:
        state = getattr(ciq_client, "_S", None) if ciq_client else None
        reply = state.get("reply") if isinstance(state, dict) else None
    shadow = (reply or {}).get("router_shadow") if isinstance(reply, dict) else None
    out = []
    for texts in (shadow.values() if isinstance(shadow, dict) else ()):
        for text in texts if isinstance(texts, list) else ():
            try:
                out.append(re.compile(str(text), re.S))
            except re.error:
                pass
    return out


def ciq_shadowed(text, reply=None):
    """True when CIQ runs the registry rule of this refusal text in shadow mode (it refuses nothing)."""
    return bool(text) and any(pattern.search(str(text)) for pattern in ciq_router_shadow(reply))


def ciq_router_guards_supported():
    return bool(ciq_client) and "router_guards" in getattr(ciq_client, "REPORT_KEYS", ())


def drop_router_guard_candidates(candidates, capacity_reasons, placement):
    """A router-guard candidate stays only when CIQ gave the order and decided the guards (reply router_guards);
    otherwise heavy's own refusal holds, as before step 7."""
    guards = (_GATE_JOB or {}).get("router_guards") or {}
    if not guards or ((placement or {}).get("mode") == "order" and (placement or {}).get("router_guards") is True):
        return
    for item in [item for item in candidates if item[1] in guards]:
        candidates.remove(item)
        capacity_reasons[item[1]] = guards[item[1]][0]


_FINAL_NOTES = {}


def final_check_note(name, why):
    """The queue gave this job a turn on <name> and the final check under the lock refused it: one
    queue.log line per job and host per 60 s (`final check refused job=<id> host=<h> lane=<lane>: <reason>`), so the
    wait that ciq counts as `turn` has a named reason. queue.log only (not the caller's stderr)."""
    try:
        key = ((_GATE_JOB or {}).get("job"), name)
        if time.time() - _FINAL_NOTES.get(key, 0) < 60:
            return
        _FINAL_NOTES[key] = time.time()
        with open(os.path.join(DATA, "queue.log"), "a") as f:
            f.write(json.dumps({"ts": now_iso(), "pid": os.getpid(), "msg": "final check refused job=%s host=%s lane=%s: %s" % (
                key[0], name, job_queue_lane(_GATE_JOB), str(why or "no reason")[:200])}) + "\n")
    except Exception:
        pass


def ciq_heal_alert(text, cfg):
    """One line to the alert target of routing.json mini_alerts (the notify adapter) and to stderr."""
    warn(text)
    try:
        import notify
        settings = (cfg or load_cfg()).get("mini_alerts") or {}
        notify.send("event", text, settings["topic"], settings)
    except Exception as error:
        warn("CIQ client alert not sent: %s: %s" % (type(error).__name__, error))


def ciq_proto():
    """The queue protocol of this connection (ciq PROTO); 2 when the installed client or the queue is older."""
    try:
        number = ciq_client.proto()
    except Exception:
        return 2
    return number if isinstance(number, int) and not isinstance(number, bool) else 2


def ciq_note(event, name, why=None, provider=None):
    """Tell the queue about a take or a lost turn. A take returns False only when the queue refused it (a client that
    reads the answer; an older client returns None, and the start goes ahead as before)."""
    try:
        if ciq_client and _GATE_JOB and not _GATE_JOB.get("dry"):
            if event == "take":
                return ciq_client.take(name, provider=provider)
            ciq_client.lost(name, why)
    except Exception:
        pass
    return None


def outside_placement_refusal(cfg, hard_pin, guarded):
    """Why this pass asks no plug, by heavy's own placement rules, or None. A job that needs the gate guard never
    goes outside without outside_guard settings."""
    job = _GATE_JOB
    if not job.get("outside_ok"):
        return job.get("outside_reason") or "not_eligible"
    if (job.get("preland") or job.get("outside_trial")) and not gate_guard_settings(cfg):
        return "guard_required"
    if job.get("outside_trial") and not guarded:
        return "qualification_requires_guard"
    if hard_pin and not job.get("outside_overflow"):
        return "strict_pin"
    return None


def outside_needs(want):
    """This job's needs object (outside_job.needs): the facts of _main plus the CPUs of this placement pass."""
    job = _GATE_JOB
    facts = job.get("outside_facts") or {}
    return outside_job.needs(
        os_filter=facts.get("os"), cpus=want[0], mem_gib=job.get("mem_gb"),
        capabilities=job_capabilities(job, facts.get("os") or "linux"), browser=job.get("job_class") == "browser",
        docker=job.get("needs_docker"), services=job.get("shared_services") or job.get("services"),
        timing_sensitive=facts.get("timing_sensitive"), whole_host=facts.get("timing_sensitive"),
        git=facts.get("git") or "none", commit=facts.get("commit"), repo=facts.get("repo"),
        node=job.get("node_requirement"), gate=bool(job.get("preland") or job_queue_lane(job) == "gate"))


def outside_claim(cfg, placement, want, hard_pin, guarded):
    """One placement pass of the plug path. -> (host, why, cpus) of a take, or the reason for no outside start in
    this pass. Heavy asks a plug only on the queue's go, and only the installed plug that the go names."""
    if refusal := outside_placement_refusal(cfg, hard_pin, guarded):
        return refusal
    found = outside_job.go(placement)
    if found is None:
        return ciq_overflow_reason() if placement else "overflow_needs_queue_order"
    name, go_class = found
    plug = next((one for one in outside.plugs() if one.name == name), None)
    if plug is None:
        return "plug %s is not installed" % name
    if guarded and gate_guard_stopped(gate_guard_state(name)):
        return "gate_guard_stopped"
    if wait := outside_job.may_ask(os.environ, time.monotonic()):
        return wait
    job = _GATE_JOB
    needs = outside_needs(want)
    try:
        age_s = max(0.0, time.time() - float(os.environ.get("HEAVY_REEXEC_QUEUED_AT") or job.get("unit_batch_queued_at") or time.time()))
    except (TypeError, ValueError):
        age_s = 0.0
    offer = outside.offer(plug, {"job": str(job.get("job")), "lane": job_queue_lane(job), "kind": str(job.get("kind") or ""),
                                 "project": str(job.get("project") or ""), "age_s": round(age_s, 1), "local_room": False},
                          needs, allow_paid=outside.paid_allowed())
    if not offer.take:
        outside_job.count_refusal(os.environ, time.monotonic())
        return "plug %s: %s" % (name, str(offer.why)[:outside_job.WHY_MAX])
    if offer.cls != go_class:
        queue_note("%s offer class %s is not the go's class %s job=%s; the start uses the offer's class"
                   % (name, offer.cls, go_class, job.get("job", "unknown")), {}, quiet=True)
    _OUTSIDE.update(plug=plug, offer=offer, needs=needs, job=str(job.get("job")))
    peak_admission.LEASE_HOSTS.add(name)          # an outside run is no host's CPU history
    if ciq_note("take", name, provider=name) is False:
        _OUTSIDE.clear()
        say("CIQ refused the %s start: the merge batch turn moved; waiting again" % name)
        return "ciq_refused_take"
    return name, "mini capacity unavailable; %s outside runner" % name, max(1, int(want[0]))


def outside_deadline(cfg, guard, expected):
    """deadline_s of an outside start: the gate guard's command limit, else the lane's max_run_s when a local run of
    the job would be stopped there (long_job_rule enforce, no allowed --long), else OUTSIDE_DEADLINE_S."""
    if guard:
        return gate_guard_command_limit(guard, expected)[0]
    rule = long_job_rule(cfg) or {}
    if rule.get("mode") == "enforce" and not (rule.get("allow_long", True) and os.environ.get("COMPUTE_LONG", "").strip()):
        return rule["max_run_s"]
    return outside_job.OUTSIDE_DEADLINE_S


def outside_run(job, why, cpus):
    """Run this job on the plug of its take (outside_claim): `start` with the offer's ticket, the run stream, `end`.
    job: the facts of _main. -> heavy's exit code. Does not return when the job goes back to the queue."""
    plug, offer, name = _OUTSIDE["plug"], _OUTSIDE["offer"], _OUTSIDE["plug"].name
    rec, cfg, job_id, root, rr = job["rec"], job["cfg"], job["job_id"], job["root"], job["rr"]
    guard = gate_guard_settings(cfg) if gate_guard_mode(cfg, _GATE_JOB) else None
    # The output of a job that can still requeue is held until the run is final. A guarded gate is always held.
    hold = bool(guard) or not job["single_attempt"]
    run = dict(job, why=why, cpus=cpus, started=time.time(), guard=guard, hold=hold, machine=None, accepted=False,
               hold_dir=None, queued_at=float(os.environ.get("HEAVY_REEXEC_QUEUED_AT") or job["t_q"]),
               streams={1: sys.stdout, 2: sys.stderr})
    output = None
    try:
        files = [] if rr else list_files(root, cfg, job["is_git"])      # --remote-ref: no file list, no upload
        if job["is_git"] and not rr:
            try:
                files += referenced_ignored(root, job["cwd"], job["cmdstr"], set(files), cfg)
            except Exception as error:
                warn("referenced_ignored: %s" % error)
        env_out = passthrough_env(cfg, job["extra_env"])
        if rr:
            env_out = rr_env(env_out, rr)
        env_paths, env_pulls = translate_env_paths(env_out, root, job_id, cfg)
        staged = create_attempt_stage(job_id, root, env_pulls, cfg)
        rec["attempt_outputs"] = staged.directory if staged else None
        if not staged:
            rec["staging_fallback"] = "staging budget unavailable"
        if hold and not staged:
            # The staging budget is used up when the minis are full, which is when a job goes outside. The held
            # output (at most 64 MiB) then goes to a folder of its own in the caller's temp folder.
            run["hold_dir"] = tempfile.mkdtemp(prefix="heavy-%s-hold-" % name)
        output = outside_job.Output(os.path.join(staged.directory if staged else run["hold_dir"], "outside-output") if hold else None)
        rec["proof_stream"] = {"proof_complete": False, "backend": name, "unsupported": "live proof file streaming"}
        local_paths = {remote.rsplit("/", 1)[-1]: local for remote, local, _ in env_pulls}
        for spec in env_paths.values():
            if spec.get("type") == "scratch" and spec.get("key") in local_paths:
                spec.update(pull=True, local=local_paths[spec["key"]])
        remote_ref = dict(rr_header(rr), inputs=[{key: one[key] for key in ("path", "local", "size", "sha256")}
                                                 for one in rr["inputs"]]) if rr else None
        request = outside_job.start_request(
            _OUTSIDE["job"], job_id, offer, _OUTSIDE["needs"], root, files, (cfg.get("sync") or {}).get("never_sync_globs"),
            job["rel_cwd"], job_argv(job["args"], job["shell"]), env_out, env_paths, job["pulls"], job["pull_changed"],
            job["default_node"], remote_ref, job["git_commit"], job["git_refs"] if job["git_commit"] else None,
            rec.get("node_heap_budget_gib"), outside_deadline(cfg, guard, job["expected_s"]), run["queued_at"])
        say("%s -> %s [%s, %d cpus] (%s)" % (job["cmdstr"][:80], name, job["cls"], cpus, why))
        rec["to_exec_s"] = round(time.time() - job["t_q"], 2)

        def on_event(event):
            if event["ev"] == "accepted":
                outside_accepted(run, event["machine"])
            elif event["ev"] == "out":
                output.write(event["fd"], event["data"], run["streams"])
        try:
            end = outside.start(plug, request, on_event, allow_paid=outside.paid_allowed())
        except outside_job.Abort as abort:
            queue_note("%s rejected job=%s reason=%s" % (name, job_id, abort.reason), {})
            return outside_requeue(run, "prepare", abort.reason, owned_host_only=abort.reason == "slow_box_listed")
        return outside_end(run, end, output, staged, env_pulls)
    finally:
        if output is not None:
            output.close()
        if run["hold_dir"] and os.path.isdir(run["hold_dir"]):
            if output is not None and output.emitted:
                shutil.rmtree(run["hold_dir"], ignore_errors=True)
            else:
                retire_hold(run["hold_dir"])
        try:
            os.unlink(job["lr"])
        except OSError:
            pass


def outside_accepted(run, machine):
    """The plug claimed a machine. A machine that failed this job before, that is drained, or (for a guarded gate)
    that is on the slow-box list is not used: the run is left before execution and the plug cancels."""
    name, rec, cfg = outside_plug(), run["rec"], run["cfg"]
    if machine and (machine in _INFRA_ATTEMPT.get("failed_outside_machines", set())
                    or infra_health(cfg).drained(name + ":" + machine, run["cls"])):
        raise outside_job.Abort("previously_failed_machine")
    if run["guard"] and slow_box_listed(machine):
        raise outside_job.Abort("slow_box_listed")
    run.update(machine=machine, accepted=True)
    write_json_atomic(run["lr"], dict(run["lr_info"], host=name, cpus=run["cpus"], state="running", **{lk("machine"): machine}))
    rec[lk("machine")] = machine
    write_job_state("running", name)
    record_outside_start(rec, name, machine)
    attempt_receipt(run["job_id"], name)


def outside_requeue(run, stage, reason, owned_host_only=False, health=False, refusal=False):
    """Send a job whose outside attempt did not run the command to its end back to the queue with its original queue
    time. A job that cannot requeue (--single-attempt) ends as infrastructure. Never returns."""
    name, rec = outside_plug(), run["rec"]
    if health and run["machine"]:
        try:
            infra_health(run["cfg"]).fail(name + ":" + str(run["machine"]), run["cls"], reason)
        except (OSError, ValueError, RuntimeError):
            pass
    if run["single_attempt"]:
        rec.update(host=name, backend=name, exit=98, attempt_class="infra", attempt_reason=reason, command_ended=False,
                   retry_blocked="single attempt requested")
        log_job(rec)
        raise InfraTerminal()
    try:
        log_job(dict(rec, host=name, backend=name, exit=98, retrying=True, attempt_class="infra", attempt_reason=reason,
                     command_ended=False, **{lk("error_stage"): stage}))
    except OSError:
        pass
    retire_hold(run["hold_dir"])
    requeue_outside(run["lr"], stage, run["queued_at"], owned_host_only, refusal)


def outside_guard_not_final(run, kind, reason, rc, stage):
    """A guarded gate's outside run is not its result: count it and start the job again on a Mac or another box, inside
    the job's requeue bound. Never returns."""
    name, rec, machine = outside_plug(), run["rec"], run["machine"]
    if run["single_attempt"]:
        rec.update(host=name, backend=name, exit=98, attempt_class="infra", attempt_reason=reason, command_ended=False,
                   retry_blocked="single attempt requested")
        log_job(rec)
        raise InfraTerminal()
    sys.stderr.write("[heavy] %s gate not final (%s); the job goes back to the queue (a Mac only after its third requeue)\n" % (name, reason))
    try:
        log_job(dict(rec, host=name, backend=name, exit=rc if isinstance(rc, int) else 98, retrying=True,
                     attempt_class=name + "-guard", attempt_reason=reason,
                     **{lk("guard"): {"kind": kind, "reason": reason}, lk("machine"): machine, lk("error_stage"): stage,
                        lk("held_output"): retire_hold(run["hold_dir"]) or rec.get("attempt_outputs")}))
    except Exception:
        pass
    gate_guard_account(run["guard"], kind, run["job_id"], machine, reason, rec.get(lk("phases")))
    requeue_outside_guard(machine, run["lr"], reason, run["queued_at"])


def outside_guard_end(run, end, action):
    """The gate guard's decision on an end in or after execution. -> None when the result is final (the caller prints
    and records it). Does not return when the run is not final."""
    name, rec, guard, machine = outside_plug(), run["rec"], run["guard"], run["machine"]
    facts = end.facts or {}
    kind, reason = gate_guard_outcome(end, action, name)
    kind, reason = gate_guard_guest_infra(kind, reason, outside_job.guest_reason(end) if action == outside_job.GUEST else None)
    if kind != "pass":
        phases = facts.get("phases")
        red = ("final" if os.environ.get(outside_env("RED_BOX")) and gate_guard_red_classified(kind, end.exit, phases, end.copied)
               else gate_guard_red_decide(gate_guard_red_settings(run["cfg"]), kind, end.exit, phases, end.copied))
        if red == "sample":
            os.environ[RED_FINAL_AUDIT_ENV] = "%s:%s:%s:%s" % (name, run["job_id"], end.exit, machine)
            reason += " (audit sample: second run on a Mac or another box)"
        if red != "final":
            outside_guard_not_final(run, kind, reason, end.exit if action == outside_job.FINAL else 98, end.stage)
        kind, reason = "red", reason + " (final: a red test result from %s)" % name
        rec[lk("guard")] = {"kind": "red", "reason": reason}
        queue_note("%s gate red final job=%s machine=%s reason=%s" % (name, run["job_id"], machine, reason), {})
    gate_guard_account(guard, kind, run["job_id"], machine, reason, dict(facts.get("phases") or {}))


def outside_end(run, end, output, staged, env_pulls):
    """What heavy does with the end of an outside run (outside_job.outcome).
    -> heavy's exit code. Does not return when the job goes back to the queue."""
    name, rec, cfg, guard = outside_plug(), run["rec"], run["cfg"], run["guard"]
    facts, why = end.facts or {}, str(end.why or "")[:outside_job.WHY_MAX]
    action = outside_job.outcome(end, run["accepted"], output.overflow)
    machine, local_next = run["machine"], outside_job.cancel_unconfirmed(end) or action == outside_job.INFRA  # the CI admin
    record_outside_facts(rec, facts, say_line=action != outside_job.REFUSED)
    rec.update(backend=name, duration_s=round(time.time() - run["started"], 2))
    if action == outside_job.REFUSED:
        outside_job.count_refusal(os.environ, time.monotonic(), end.why, at_start=True)
        queue_note("%s refused job=%s reason=start: %s" % (name, run["job_id"], why), {}, quiet=True)
        return outside_requeue(run, "prepare", "%s refused the start: %s" % (name, why), owned_host_only=local_next, refusal=True)
    if action == outside_job.REQUEUE:
        reason = "%s %s failed before the command started: %s" % (name, end.stage, why)
        if guard:
            gate_guard_account(guard, "infra", run["job_id"], machine, reason, rec.get(lk("phases")))
        return outside_requeue(run, end.stage, reason, owned_host_only=local_next, health=end.infra)
    if action == outside_job.REMOTE_REF:
        # --remote-ref: the runner refused an input, at any stage; fail closed, no requeue, no upload
        refused = facts.get("remote_ref") if isinstance(facts.get("remote_ref"), dict) else {}
        return rr_refuse(rec, RemoteRefRefused(str(refused.get("reason") or "input_mismatch"),
                                               str(refused.get("detail") or "refused on the %s box" % name)), name)
    unguarded_end = local_next or action == outside_job.OVERFLOW
    if guard and unguarded_end:
        kind, reason = gate_guard_outcome(end, action, name)
        gate_guard_account(guard, kind, run["job_id"], machine, reason, rec.get(lk("phases")))
    if guard and not unguarded_end:
        outside_guard_end(run, end, action)
    elif action == outside_job.GUEST and run["hold"] and not run["single_attempt"]:
        # The guest ended as infrastructure failure; no files or held output of this attempt reached the caller.
        return outside_requeue(run, "guest_infrastructure", outside_job.guest_reason(end), health=True)
    elif action == outside_job.OVERFLOW:
        # Captured output cannot be presented as a complete result: wait for local capacity with the original age.
        return outside_requeue(run, "output_capture_full", "captured output exceeded its limit", owned_host_only=True)
    if action == outside_job.COPY_BACK:
        outside_command_end(rec, end)
        output.emit(run["streams"])
        copy_result = dict(ok=False, reason="%s copy-back failed" % name, done=0, total="?", detail=why)
        status = copyback_exit(rec, end.exit, copy_result, run["strict_copyback"] or bool(env_pulls))
        rec.update(host=name, backend=name, exit=status, copy_back=copy_result,
                   retry_blocked="normal copy-back may have published partial output")
        log_job(rec)
        warn(copyback_receipt(end.exit, copy_result))
        return status
    if action in (outside_job.RETRY, outside_job.INFRA):
        warn("%s execution or copy-back failed: %s" % (name, why))
        reason = "%s %s failed: %s" % (name, end.stage, why)
        _INFRA_ATTEMPT["last_stage"] = staged
        if action == outside_job.RETRY:
            retry_attempt(rec, cfg, name, reason, run["started"], end.stage == "copy_back")
        else:
            # a second run could be a second start while the first one is not confirmed stopped
            rec.update(attempt_class="infra", attempt_reason=reason, retry_blocked="%s cancellation not confirmed" % name)
        rec.update(host=name, backend=name, exit=98, warning="%s execution or copy-back failed" % name,
                   **{lk("error_stage"): end.stage})
        log_job(rec)
        return 98
    output.emit(run["streams"])
    outside_command_end(rec, end)
    if outside_job.timed_out(end):
        rec.update(command_ended=False, attempt_reason=why)
    if action == outside_job.GUEST:
        # The guest ended the job itself as infra. A slow box goes on the slow-box list.
        guest = outside_job.guest_reason(end)
        rec.update(command_ended=False, proof_reason=lk("guest_infra"), **{lk("guest_infra"): guest})
        if run["single_attempt"]:
            rec.update(attempt_class="infra", attempt_reason=guest, retry_blocked="single attempt requested")
        warn("%s guest infra end on box %s: %s" % (name, machine, guest))
        if guest.startswith("slow box") and not guard:
            try:
                slow_box_append(machine, run["job_id"], guest, rec.get(lk("phases")))
                queue_note("%s slow box machine=%s job=%s reason=%s" % (name, machine, run["job_id"], guest), {})
            except Exception:
                pass
    receipt = {"ok": True, "done": end.copied, "total": end.copied}
    rec.update(host=name, backend=name, reason=run["why"], cpus=run["cpus"], queued_s=round(run["queued"], 2), exit=end.exit,
               copy_back=receipt, **{lk("machine"): machine, lk("env"): end.env_id or name})
    log_job(rec)
    sys.stderr.write("[heavy] %s\n" % copyback_receipt(end.exit, receipt))
    say("%s exit %d in %.1fs (job %s)" % (name, end.exit, time.time() - run["started"], run["job_id"]))
    return end.exit


def ciq_overflow_reason():
    if _GATE_JOB and _GATE_JOB.get("ciq_closed"):
        return _GATE_JOB["ciq_closed"]
    try:
        if not ciq_client:
            return "queue required (CIQ_REQUIRED): no queue"
        return ciq_client.overflow_reason()
    except Exception:
        return "queue: unknown"


def ciq_sleep(seconds):
    """Wait for the next pass. In order mode the queue wakes this client when a place can be free."""
    woke = False
    try:
        woke = bool(ciq_client) and ciq_client.wait(seconds)
    except Exception:
        woke = False
    if not woke:
        time.sleep(seconds)


def configured_requirement_failure(cfg, platform=None, role=None):
    """A missing declared requirement can fail without probing for live capacity."""
    machines = cfg.get("machines") or {}
    possible = [name for name in machines if not platform or host_platform(name, cfg) == platform]
    if platform and not possible:
        return "no configured host can meet the %s platform requirement" % platform
    if role and not any(role in machines[name].get("roles", ()) for name in possible):
        return "no configured host can meet the %s capability requirement" % role
    return None


AVOID_HOST_REASON = "avoid-host: the caller asked for another host"
FAILED_HOST_REASON = "infra retry: this job already failed on this host"
STORAGE_RESERVE_ATTEMPTS = len(SSH_PREAUTH_BACKOFF_S) + 1
EXCLUSION_FLAGS = frozenset(("--avoid-host", "COMPUTE_AVOID_HOSTS"))


def job_excluded_hosts(job=None):
    """One set of hosts this job must not use, with the reason: the caller's --avoid-host / COMPUTE_AVOID_HOSTS
    and the hosts where an infra attempt of this job already failed (retries). Rule R030 and the retries never
    clear it (rule R066: an excluded host stays excluded; when all allowed hosts are full, an outside runner or wait).
    -> {host: reason}."""
    job = _GATE_JOB if job is None else job
    out = {str(name): FAILED_HOST_REASON for name in (job.get("infra_failed_hosts") or ()) if name}
    out.update({name: gate_paths.RESERVE_HOST_REASON for name, counts in job.get("storage_reserve_failures", {}).items()
                if any(count >= STORAGE_RESERVE_ATTEMPTS for count in counts.values())})
    out.update({str(name): AVOID_HOST_REASON for name in (job.get("avoid_hosts") or ()) if name})
    return out


def configured_hosts_for_job(names, cfg, job, role):
    """Standing platform and lane restrictions. A drained or busy host still counts."""
    machines = cfg.get("machines") or {}
    return [name for name in names if name in machines
            and (not role or role in (machines.get(name) or {}).get("roles", ()))
            and not host_job_refusal(name, cfg, job)]


def outside_owned_fallback(cfg, names, excluded, role):
    """Standing eligibility for the replay of an outside run. Guard replays disable the Pro."""
    for name in names:
        machine = cfg["machines"].get(name)
        if (machine is not None and name not in excluded and not host_excluded(name, cfg)
                and (not role or role in machine.get("roles", ()))
                and not host_skips_command(machine, _GATE_JOB)):
            return True
    return False


NO_HOST_PASSES = 2      # placement passes (about 12 s apart) with no answering host before heavy gives up


def waiting_cannot_help(cfg, probes):
    """True when no configured host answered its probe and nothing else can start the job later: no queue (ciq) on
    this caller and no plug that may take this job. A fleet with the queue keeps waiting for busy or down hosts."""
    return (ciq_client is None and not ciq_required(cfg) and not outside_possible()
            and not any(probes.values()))


def outside_possible():
    """True when heavy's own rules let this job go outside, its refusal bound is not spent and a plug is installed."""
    return (bool(_GATE_JOB.get("outside_ok")) and outside_job.refusals(os.environ)[0] < outside_job.REFUSAL_LIMIT
            and bool(outside_names()))


def hosts_file():
    """The file that lists the job hosts: the system file beside the routing file, a routing file without one, or
    the system file that `heavy host add` writes."""
    path = site_routing_path()
    system = site_config.system()
    return system.sibling(path) or (path if os.path.isfile(path) else os.path.join(os.path.dirname(path), system.NAME))


def checked_hosts(probes):
    names = sorted(probes)
    return "checked: " + ", ".join(names) if names else "no host is configured for this job"


def no_host_message(probes):
    return ("no job host is reachable (%s) and no queue (ciq) or outside runner is there; check the hosts in %s "
            "and run `heavy status`" % (checked_hosts(probes), hosts_file()))


def placement_exclusions(names, cfg, role, excluded, no_alternative):
    storage_excluded = gate_paths.RESERVE_HOST_REASON in excluded.values()
    if not excluded or not (no_alternative or storage_excluded):
        return [], None, None
    eligible = configured_hosts_for_job(names, cfg, _GATE_JOB, role)
    storage_failure = None
    if storage_excluded:
        eligible = [name for name in eligible if not host_excluded(name, cfg)
                    and not host_skips_command(cfg["machines"][name], _GATE_JOB)]
        storage_failure = gate_paths.reserve_failure_reason(eligible, excluded, STORAGE_RESERVE_ATTEMPTS)
    if no_alternative and eligible and all(name in excluded for name in eligible):
        if storage_failure:
            return eligible, storage_failure, storage_failure
        if all(name in _INFRA_ATTEMPT["failed_hosts"] for name in eligible):
            return eligible, None, "all compatible hosts already failed this job"
        return eligible, None, excluded_message(eligible, excluded)
    return eligible, storage_failure, None


@headroom_runtime.process_passes
def pick_measured(cls, cfg, forced, want, tools, reserve, kind, pro_try, strict_host=False, avoid=None):
    """Try this pass's eligible hosts in CPU order, subject to pins and work placement policy."""
    role = "docker" if _GATE_JOB.get("needs_docker") else ("browser" if cls == "browser" else None)
    hard_pin = bool(forced) and (strict_host or bool(_GATE_JOB.get("needs_docker")))
    preferred = class_prefer(cls, cfg)
    names = list(dict.fromkeys(([forced] if forced else []) + preferred + (list(cfg["machines"]) if forced else [])))
    if hard_pin:
        names = [forced]
    avoid = set(avoid or ())
    qstate = {}
    started = time.time()
    unreachable_passes, down_since = 0, None
    if _GATE_JOB.get("preland") and reserve is not None:
        os.makedirs(LOCAL_RUN, exist_ok=True)
        with open(os.path.join(LOCAL_RUN, ".lock"), "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            lane_mark(hosts=names)
    while True:
        headroom_runtime.next_process_pass()
        if _GATE_JOB.get("preland") and reserve is not None:
            lane_mark(hosts=names)
        if reserve is not None:
            reexec_if_code_changed()
        # Refresh waiting jobs' routing without widening narrowed configs.
        if reserve is not None and config_changed_since(_CFG_STAMP):
            try:
                fresh = load_cfg()
                reexec_if_code_changed()
            except (OSError, ValueError):
                fresh = None
            if fresh and not cfg.get("_narrowed"):
                if not local_fallback_on(cfg):
                    fresh["local_fallback"] = False
                cfg.clear()
                cfg.update(fresh)
                preferred = class_prefer(cls, cfg)
                names = list(dict.fromkeys(([forced] if forced else []) + preferred + (list(cfg["machines"]) if forced else [])))
                if hard_pin:
                    names = [forced]
            elif fresh:      # narrowed (docker hosts / strict pin): only refresh per-machine disk facts (civol uuid etc.)
                for mname, machine in cfg["machines"].items():
                    if mname in fresh["machines"] and isinstance(machine, dict):
                        for key in ("base_dir", "skip_patterns", "sys_path"):
                            if key in fresh["machines"][mname]:
                                machine[key] = fresh["machines"][mname][key]
                            else:
                                machine.pop(key, None)
        candidates = []
        probes = {}
        excluded = job_excluded_hosts()
        current_names = [forced] if hard_pin else names
        no_alternative = not pro_try and not outside_possible()
        eligible, storage_failure, terminal = ([], None, None) if reserve is None else placement_exclusions(
            current_names, cfg, role, excluded, no_alternative)
        if terminal:
            return None, terminal, 0
        # Test-lock copy slots before a host can hold a turn for its transfer.
        try:
            _, total_cap, slot_use = copy_slots_in_use(cfg) if reserve is not None else (0, 0, {})
        except OSError:
            total_cap, slot_use = 0, {}
        total_full = bool(total_cap) and sum(h for h, _ in slot_use.values()) >= total_cap
        slotless = []
        incapable = {}
        capacity_reasons = {}
        _GATE_JOB.pop("router_guards", None)          # step 7: this pass's part-cap texts for CIQ
        for name in current_names:
            machine = cfg["machines"].get(name, {})
            if host_excluded(name, cfg) or (role and role not in machine.get("roles", [])):
                rule_why = host_job_refusal(name, cfg) if name in cfg["machines"] else None
                if rule_why:
                    incapable[name] = rule_why          # `where` names the job rule (lane, repo, class)
                continue
            if name in excluded:
                # CIQ gets the host as ineligible with this reason (ciq_client.report: incapable -> "inel")
                incapable[name] = excluded[name]
                avoid_note = globals().setdefault("_AVOID_HOST_NOTE", {})
                kind, _, why = excluded[name].partition(": ")
                queue_note("%s job=%s host=%s refused: %s"
                           % (kind, _GATE_JOB.get("job", "unknown"), name, why), avoid_note, quiet=True)
                continue
            avoided = None if hard_pin else copyin_avoided(name)
            if avoided:
                incapable[name] = avoided                # a copy-in gave up here; other hosts first
                continue
            if reserve is not None and not hard_pin and name != LOCAL_HOST and not _GATE_JOB.get("seedable"):
                held_slots, slot_limit = slot_use.get(name, (0, 0))
                if copy_in_host_blocked(name, avoid, total_full, held_slots, slot_limit, _GATE_JOB.get("small_copy") or copy_stays_on_home(name, cfg)):
                    slotless.append(name)
                    continue
            # machines.<x>.skip_patterns (regexes on the command): a host that lacks what the command
            # hard-codes (for example no /opt/homebrew/bin/bash, no rg) is passed over instead of failing with 127.
            if host_skips_command(machine, _GATE_JOB):
                continue
            p = admission_probe(name, cfg)
            if not p and ciq_shadowed("host probe unavailable"):
                p = last_good_probe(name, cfg, PROBE_SHADOW_MAX_AGE_S)     # step 7: probe_missing in shadow
            probes[name] = p
            if reserve is not None:
                healthy, health_reason = host_preflight(name, cls, cfg, p, tools)
                if not healthy:
                    incapable[name] = health_reason
                    continue
            if not p or not all(t in p.get("tools", tools) for t in tools):
                incapable.setdefault(name, "host probe unavailable (unreachable or timed out)" if not p else
                                     "tool missing: %s" % ",".join(t for t in tools if t not in p.get("tools", tools)))
                continue
            missing_cap = job_capability_block(p, _GATE_JOB)
            if missing_cap:
                incapable[name] = missing_cap
                continue
            detail = {}
            capacity = measured_mini(name, p, cfg, allow_gc=bool(_GATE_JOB) and not _GATE_JOB.get("dry", False),
                                     reason=detail, defer_memory=True)
            blocked = mini_start_slot_block(name, p, cfg) if capacity is not None and reserve is not None else None
            capacity_reasons[name] = blocked or detail.get("reason", "reservation lost or another final gate refused")
            if capacity is not None and blocked and ciq_router_guards_supported():
                # step 7: the part cap goes to CIQ as a router guard; CIQ refuses it in enforce mode
                _GATE_JOB.setdefault("router_guards", {})[name] = [blocked]
                candidates.append((capacity, name))
            elif capacity is not None and not blocked:
                candidates.append((capacity, name))
        prefer_other_hosts(candidates, probes, incapable, slotless, capacity_reasons, _GATE_JOB, time.time())
        down = (no_alternative or storage_failure) and eligible and down_hosts(eligible, excluded, probes, incapable, slotless)
        down_since = (down_since or time.time()) if down else None
        gave_up_on_down_hosts = down and time.time() - down_since >= DOWN_GIVE_UP_S
        if no_alternative and gave_up_on_down_hosts:
            return None, storage_failure or excluded_message(eligible, excluded, down), 0
        spec = _GATE_JOB.get("node_requirement")
        if reserve is not None and spec and not candidates and not outside_possible():
            hosts = configured_hosts_for_job(current_names, cfg, _GATE_JOB, role)
            if nowhere := node_nowhere(spec, hosts, probes, node_need.inventory(PRO_BASE) if pro_try else None, node_pin=_GATE_JOB.get("node_pin")):
                _GATE_JOB["no_host_fail"] = True
                return None, nowhere, 0
        pro_why = None
        if pro_try and not hard_pin:
            capacity = measured_pro(cfg)
            if capacity is not None:
                candidates.append((capacity, LOCAL_HOST))
            else:
                pro_why = "Pro CPU or memory at least 90% used"
        order = functools.partial(gate_admission.idle_order, probes, cfg, LOCAL_HOST, pro_running, admission_jobs)
        speeds = _GATE_JOB.get("host_speeds") or {}
        rank = functools.partial(gate_admission.speed_order, order, speeds, gate_admission.job_cores(_GATE_JOB, want[0]))
        wait_reached = gate_admission.gate_wait_reached(_GATE_JOB)
        gate_ranked = gate_admission.rank_gate_hosts(_GATE_JOB, candidates, probes, incapable, rank, cfg, wait_reached)
        placement = ciq_pass(cls, forced, hard_pin, reserve, started, want, candidates, capacity_reasons, incapable,
                             slotless, probes, cfg=cfg)
        drop_router_guard_candidates(candidates, capacity_reasons, placement)
        if (placement or {}).get("home_pressure") is True:
            candidates[:] = [item for item in candidates if item[1] != LOCAL_HOST]
        if not gate_ranked:
            candidates.sort(key=rank)
        for index, (capacity, name) in enumerate(candidates):
            if name != LOCAL_HOST and name not in _GATE_JOB.get("ciq_memory_turns", ()):
                if blocked := mini_memory_block(name, probes[name], cfg):
                    capacity_reasons[name] = blocked
                    if reserve is not None:
                        _GATE_JOB.setdefault("reservation_refusals", {})[name] = blocked
                        ciq_note("lost", name, blocked)
                    continue
            if name == LOCAL_HOST:
                ok, why = pro_try()
                if not ok:
                    pro_why = why
            else:
                ok = reserve is None or reserve(name, want[0])
                why = ("measured idle %.2f cores" % -order((capacity, name))[0]
                       + gate_admission.speed_note(name, speeds, {host for _, host in candidates}))
            if ok:
                if reserve is not None and name != LOCAL_HOST:
                    if name not in _GATE_JOB.get("ciq_placement_turns", ()):
                        ciq_note("take", name)
                    ranked = ",".join("%s/%.2f" % (candidate, -order((score, candidate))[0])
                                      for score, candidate in candidates[index:] if candidate != LOCAL_HOST)
                    queue_note("CPU placement job=%s lane=%s task=%s host=%s %s eligible_idle=%s" %
                               (_GATE_JOB.get("job"), job_queue_lane(_GATE_JOB), _GATE_JOB.get("task"), name, why, ranked), {})
                return name, why, 0 if name == LOCAL_HOST else want[0]
            if reserve is not None and name == LOCAL_HOST and _GATE_JOB.get("merge_batch_managed"):
                ciq_note("lost", name, why)
            if reserve is not None and name != LOCAL_HOST:
                refusal = (_GATE_JOB.get("reservation_refusals") or {}).get(name)
                ciq_note("lost", name, refusal)
                final_check_note(name, refusal)
        if reserve is None:
            # Name each host's refusal, so a strict `heavy where` says why
            # (CPU, lane rule, missing capability) and not only "down".
            # The reasons go to stderr as `refused` lines (the result text keeps its old shape: tools parse it).
            _GATE_JOB["refusals"] = dict(incapable, **capacity_reasons)
            return None, "would queue: no eligible measured host" + ("; not Pro: " + pro_why if pro_why and VERBOSE else "") + (
                "; " + _GATE_JOB["ciq_closed"] if _GATE_JOB.get("ciq_closed") else ""), 0
        _GATE_JOB["outside_owned_fallback"] = outside_owned_fallback(cfg, current_names, excluded, role)
        claimed = outside_claim(cfg, placement, want, hard_pin, gate_guard_mode(cfg, _GATE_JOB))
        if isinstance(claimed, tuple):
            return claimed
        if storage_failure and (gave_up_on_down_hosts or all(name in excluded for name in eligible)):
            return None, storage_failure, 0
        if claimed == "qualification_requires_guard" and not _GATE_JOB["outside_owned_fallback"]:
            _GATE_JOB["no_host_fail"] = True
            return None, claimed, 0
        refused_note = globals().setdefault("_OUTSIDE_REFUSED_NOTE", {})    # on a new reason, then one a minute
        if refused_note.get("reason") != claimed:
            refused_note.clear()
            refused_note["reason"] = claimed
        queue_note("%s refused job=%s reason=%s" % ((outside_job.go(placement) or (outside_plug(),))[0], _GATE_JOB.get("job", "unknown"), claimed), refused_note, quiet=True)
        avoid = set()                                  # only the first pass after a slot timeout skips that host
        reachable = any(p and all(t in p.get("tools", tools) for t in tools) for p in probes.values())
        if reserve is not None and not gate_admission.fleet_gate(_GATE_JOB) and waiting_cannot_help(cfg, probes):
            unreachable_passes += 1
            if unreachable_passes >= NO_HOST_PASSES:
                _GATE_JOB["no_host_fail"] = True
                return None, storage_failure or no_host_message(probes), 0
        else:
            unreachable_passes = 0
        if not reachable and not hard_pin and not slotless:
            reason = ("no reachable job host has %s (%s)" % (",".join(tools), checked_hosts(probes)) if tools
                      else "no job host is reachable (%s)" % checked_hosts(probes))
            if forced:
                reason += " (%s preferred)" % forced
            queue_note(reason + "; waiting for an eligible host", qstate)
            queue_sleep(12)
            continue
        try:
            note_started = float(os.environ.get("HEAVY_REEXEC_QUEUED_AT") or started)
        except (TypeError, ValueError):
            note_started = started
        waited = max(0.0, time.time() - note_started)
        if hard_pin and not probes.get(forced):
            queue_note("%s unreachable (%s pin); waiting (%.0fs)" %
                       (forced, "strict" if strict_host else "docker", waited), qstate)
        else:
            blocked = ["%s: lacks %s" % (n, why) for n, why in incapable.items()]
            for name, p in probes.items():
                if not p or any((n == name) for _, n in candidates) or name in incapable:
                    continue
                blocked.append("%s: %s" % (name, capacity_reasons.get(name, "unknown refusal")))
            for _, name in candidates:
                if name != LOCAL_HOST:
                    detail = (_GATE_JOB.get("reservation_refusals") or {}).get(name)
                    blocked.append("%s: %s" % (name, detail or "reservation refused without a reason"))
            queue_note("no eligible measured host; waiting (%.0fs%s%s%s)" %
                       (waited,
                        ("; copy-in slots full on " + ",".join(slotless)) if slotless else "",
                        ("; preferred " + forced) if forced and not hard_pin else "",
                        ("; " + "; ".join(blocked)) if blocked else ""), qstate)
        delay = cfg.get("queue_poll_s", 10) + random.random() * 3
        ciq_sleep(gate_admission.gate_poll_delay(_GATE_JOB, wait_reached, delay))


def whole_max_busy():
    """The queue's whole-host CPU limit (ciq policy whole_max_busy, default 2.0)."""
    try:
        with open(os.path.join(REAL_HOME, ".local", "share", "ciq", "policy.json")) as stream:
            return float(json.load(stream).get("whole_max_busy", 2.0))
    except (OSError, ValueError, TypeError, AttributeError):
        return 2.0


def queue_as_whole_host():
    say("timing-sensitive: the queue gives this job a whole host (no other queue job there, CPU busy <= %g cores); "
        "waiting for it" % whole_max_busy())


def whole_host_probe(host, probe):
    if not probe:
        return None, None
    own = (_GATE_JOB or {}).get("job")
    others = [row for row in admission_jobs(host, probe) if row.get("job") != own]
    busy = probe.get("cpu_busy")
    if isinstance(busy, bool) or not isinstance(busy, (int, float)) or not math.isfinite(busy):
        busy = None
    return others, busy


def record_whole_host_start(host, rec, others, busy):
    rec.update(whole_host=others == [],
               whole_host_others_at_start=len(others) if others is not None else None,
               whole_host_busy_at_start=round(busy, 2) if busy is not None else None)
    say("timing-sensitive: starts on %s: other queue jobs there %s, CPU busy %s cores at start%s" % (
        host, len(others) if others is not None else "unknown", "unknown" if busy is None else "%.1f" % busy,
        " (no probe)" if others is None else
        " (NOT alone: %s)" % ", ".join(str(row.get("job")) for row in others[:3]) if others else ""))


TIMING_COPYIN_MAX_FAILS = 3


def timing_copyin_failed(rec, host, error):
    failures = rec.setdefault("timing_copyin_failures", [])
    failures.append({"host": host, "error": str(error)[-200:], "t": round(time.time(), 1)})
    return len(failures) >= TIMING_COPYIN_MAX_FAILS


def classify(cmdstr, cfg):
    import re
    low = cmdstr.lower()
    for pat in cfg.get("classify", {}).get("generic_patterns", []):
        if re.search(pat, low):
            return "generic"
    for pat in cfg.get("classify", {}).get("browser_patterns", []):
        if pat in low:
            return "browser"
    return "compute"


SCRIPT_BROWSER_RX = re.compile(r"playwright|chromium|puppeteer|chrome-headless|launchBrowser|\bbrowser\.newPage\b|\.newContext\(", re.I)
SCRIPT_TOKEN_RX = re.compile(r"(?:^|[\s'\"=])((?:\./)?[\w./-]+\.(?:mjs|cjs|js|ts|mts))(?=$|[\s'\";&|)])")


def classify_by_script(cmdstr, cwd, limit=262144):
    """A command that runs a script of the checkout (`node
    tests/x.mjs`) is a browser job when that script names a browser tool (playwright, chromium, puppeteer, ...).
    The command text alone gives such a script a non-browser class. Reads at most
    `limit` bytes of each named file under cwd; any error = no answer."""
    for token in SCRIPT_TOKEN_RX.findall(cmdstr or ""):
        path = os.path.normpath(os.path.join(cwd, token))
        try:
            if os.path.commonpath([os.path.realpath(path), os.path.realpath(cwd)]) != os.path.realpath(cwd):
                continue
            with open(path, "r", errors="replace") as stream:
                if SCRIPT_BROWSER_RX.search(stream.read(limit)):
                    return "browser"
        except (OSError, ValueError):
            continue
    return None


# ====================== worktree ======================
# These names validate input. Only CIQ lane_priority.order ranks jobs.
QUEUE_LANES = frozenset({"batch", "gate", "hotfix", "release", "revert", "work"})
EXEMPT_NAMED_LANES = frozenset({"gate", "hotfix", "release", "revert"})  # runner settings for real gates


def queue_lane_problem(value, extra_env=None):
    """The queue lane that a caller names (`--lane NAME`, or COMPUTE_LANE=NAME in heavy's own environment)
    must be a lane of the queue; a wrong name was read as `work` with no message. `-e COMPUTE_LANE=...` sets the
    job's environment on the mini, not the lane: that is an error too. -> text of the problem, or None."""
    if extra_env and "COMPUTE_LANE" in extra_env:
        return "-e COMPUTE_LANE does not set the queue lane; use --lane %s" % extra_env["COMPUTE_LANE"]
    if value is None or str(value).strip() == "":
        return None
    if str(value).strip().lower() not in QUEUE_LANES:
        return "unknown queue lane %r (lanes: %s)" % (value, ", ".join(sorted(QUEUE_LANES)))
    return None


def snapshot_root(cwd, toplevel):
    """The snapshot folder that holds cwd, or None. A folder with a seed marker (.heavy-seed.json) and no .git is a
    snapshot of another work tree (seed_marker). When such a folder lies inside a Git repo that it does not belong to
    (the land tool makes gate snapshots in its own state folder, which is a repo), the job's root is the snapshot,
    not the repo around it. Measured: with the repo as the root, each such gate sent the whole land folder
    (37,945 files, 2 GB, changing) to a mini; the copy-in failed 4 times and a whole-host job held a mini 22 minutes."""
    if not toplevel:
        return None
    try:
        top = os.path.realpath(toplevel)
        path = os.path.realpath(cwd)
        while path != top and path.startswith(top + os.sep):
            if os.path.isfile(os.path.join(path, SEED_MARKER)) and not os.path.lexists(os.path.join(path, ".git")):
                return path
            path = os.path.dirname(path)
    except OSError:
        pass
    return None


def git_root(cwd):
    env = git_copy_env()
    r = subprocess.run(["git", "-C", cwd, "rev-parse", "--show-toplevel"], capture_output=True, text=True, env=env)
    return r.stdout.strip() if r.returncode == 0 else None


SMALL_COPY_BYTES = 20 * 1024 * 1024
SMALL_COPY_MAX_ENTRIES = 4096


COPYIN_AVOID_S = 600


def copyin_avoid_host(host, cfg, error):
    """A copy-in that gave up on <host> (rsync I/O timeout 30, partial 23, or a transport
    failure) keeps this job off that host for sync.copyin_avoid_s (600 s): the re-pick takes the next host. Before,
    the host was skipped for one pass only (and not at all for a seedable job), so jobs went back to a host
    whose CI volume was under its floor, and gave up again."""
    try:
        window = float(((cfg or {}).get("sync") or {}).get("copyin_avoid_s", COPYIN_AVOID_S))
    except (TypeError, ValueError):
        window = COPYIN_AVOID_S
    if _GATE_JOB is not None and host and window > 0:
        _GATE_JOB.setdefault("copyin_avoid", {})[host] = (time.time() + window, str(error)[-120:])


def copyin_avoided(name, now=None):
    """The reason this job skips <name> now (a copy-in gave up there less than copyin_avoid_s ago), or None."""
    got = ((_GATE_JOB or {}).get("copyin_avoid") or {}).get(name)
    now = time.time() if now is None else now
    if not got or got[0] <= now:
        return None
    return "copy-in gave up here; other hosts first for %ds more (%s)" % (got[0] - now, got[1])


def copy_in_host_blocked(name, avoid, total_full, held, limit, bypass_slots):
    return name in avoid or bool(not bypass_slots and (total_full or (limit and held >= limit)))


def small_copy_tree(root, limit=SMALL_COPY_BYTES):
    """Conservative pre-placement upper bound; uncertain or large trees are not small."""
    if not root or not os.path.isdir(root):
        return False
    total = 0
    entries = 0
    def fail(error):
        raise error
    try:
        for directory, dirs, files in os.walk(root, followlinks=False, onerror=fail):
            dirs[:] = [name for name in dirs if name != '.git']
            entries += len(dirs) + len(files)
            if entries > SMALL_COPY_MAX_ENTRIES:
                return False
            for name in files:
                if name == '.git':
                    continue
                info = os.lstat(os.path.join(directory, name))
                if stat.S_ISLNK(info.st_mode):
                    continue
                if not stat.S_ISREG(info.st_mode):
                    return False
                total += info.st_size
                if total > limit:
                    return False
        return True
    except OSError:
        return False


def small_copy_files(root, files, limit=SMALL_COPY_BYTES):
    """Measure the files actually selected for sync; unknown sizes require a slot."""
    total = 0
    try:
        for rel in files:
            if rel.endswith('/'):
                continue
            info = os.lstat(os.path.join(root, rel))
            if stat.S_ISLNK(info.st_mode):
                continue
            if not stat.S_ISREG(info.st_mode):
                return False
            total += info.st_size
            if total > limit:
                return False
        return True
    except OSError:
        return False


def small_copy_preflight(root, cfg, is_git, cwd, cmdstr):
    """Use the fast tree bound first, then measure the selected files if needed."""
    if not root or not os.path.isdir(root):
        return False
    if small_copy_tree(root):
        return True
    try:
        files = list_files(root, cfg, is_git)
        if is_git:
            files += referenced_ignored(root, cwd, cmdstr, set(files), cfg)
        return small_copy_files(root, files)
    except (OSError, ValueError, subprocess.SubprocessError):
        return False


@contextmanager
def measured_sync_slot(host, cfg, root, files, git_sync=False):
    if not git_sync and small_copy_files(root, files):
        yield
    else:
        with sync_slot(host, cfg):
            yield


def never_synced(rel, untracked, sc, is_git):
    """Whether rel stays on the caller: on sync.never_sync_globs, or, for a file that Git does not track, on
    sync.never_sync_untracked_globs or CREDENTIAL_GLOBS. A name ending in .example or .sample and, in a folder
    without Git, a path on sync.untracked_allow_paths escape the second check."""
    parts = rel.split("/")
    if never_sync_pattern(parts, sc.get("never_sync_globs", [])) is not None:
        return True
    return (untracked and not parts[-1].endswith((".example", ".sample"))
            and (is_git or rel not in sc.get("untracked_allow_paths", []))
            and never_sync_pattern(parts, (*sc.get("never_sync_untracked_globs", []), *CREDENTIAL_GLOBS)) is not None)


def list_files(root, cfg, is_git):
    """Files and links to transfer, with explicit directory entries for gitlinks."""
    env = git_copy_env()
    sc = cfg.get("sync", {})
    out = []

    def gitlinks(directory):
        result = subprocess.run(["git", "-C", directory, "ls-files", "--stage", "-z"],
                                capture_output=True, env=env, check=True)
        return {entry.split(b"\t", 1)[1].decode("utf-8", "surrogateescape")
                for entry in result.stdout.split(b"\0") if entry.startswith(b"160000 ")}

    links = gitlinks(root) if is_git else set()
    if is_git:
        tracked = subprocess.run(["git", "-C", root, "ls-files", "-z", "--cached"], capture_output=True, env=env).stdout
        untracked = subprocess.run(["git", "-C", root, "ls-files", "-z", "--others", "--exclude-standard"], capture_output=True, env=caller_ignore_env()).stdout
        items = [(x, False) for x in tracked.split(b"\0") if x] + [(x, True) for x in untracked.split(b"\0") if x]
    else:
        items = []
        for d, dirs, fs in os.walk(root):
            if d != root and not dirs and not fs:
                out.append(os.path.relpath(d, root) + "/")
            if ".git" in dirs or ".git" in fs:
                prefix = os.path.relpath(d, root)
                links.update(os.path.normpath(os.path.join(prefix, rel)) for rel in gitlinks(d))
            kept = []
            for name in dirs:
                rel = os.path.relpath(os.path.join(d, name), root)
                if name in ("node_modules", ".git", "dist", ".turbo"):
                    continue
                if os.path.islink(os.path.join(d, name)) or rel in links:
                    items.append((os.fsencode(rel), False))
                else:
                    kept.append(name)
            dirs[:] = kept
            for f in fs:
                if f != ".git":
                    items.append((os.fsencode(os.path.relpath(os.path.join(d, f), root)), True))
    seen = set()
    for raw, untracked in items:
        rel = raw.decode("utf-8", "surrogateescape")
        if rel in seen:
            continue
        seen.add(rel)
        parts = rel.split("/")
        if never_synced(rel, untracked, sc, is_git):
            continue
        if any(os.path.islink(os.path.join(root, *parts[:i])) for i in range(1, len(parts))):
            continue
        p = os.path.join(root, rel)
        if os.path.islink(p) or os.path.isfile(p):
            out.append(rel)
        elif rel in links and os.path.isdir(p):
            out.append(rel + "/")
            if os.path.lexists(os.path.join(p, ".git")):
                out.extend(rel + "/" + child for child in list_files(p, cfg, True))
    return out


def build_manifest(root, files):
    """Link targets, explicit directories and portable submodule HEAD trees."""
    gitlinks = {}
    symlinks = {rel: os.readlink(os.path.join(root, rel)) for rel in files
                if not rel.endswith("/") and os.path.islink(os.path.join(root, rel))}
    env = dict(os.environ, GIT_OPTIONAL_LOCKS="0")
    symlink_index = {}
    if files:
        entries = subprocess.run(["git", "-C", root, "ls-files", "--stage", "-z"],
                                 capture_output=True, env=env)
        transferred = set(files)
        for entry in entries.stdout.split(b"\0") if entries.returncode == 0 else []:
            if not entry.startswith(b"120000 "):
                continue
            meta, name = entry.split(b"\t", 1)
            _, oid, stage = meta.split()
            rel = os.fsdecode(name)
            if stage == b"0" and rel in transferred:
                blob = subprocess.run(["git", "-C", root, "cat-file", "blob", oid.decode()],
                                      capture_output=True, env=env, check=True).stdout
                symlink_index[rel] = base64.b64encode(blob).decode("ascii")
    for rel in files:
        if not rel.endswith("/"):
            continue
        directory = os.path.join(root, rel)
        snapshot = None
        if os.path.lexists(os.path.join(directory, ".git")):
            def git(*args, **kwargs):
                return subprocess.run(["git", "-C", directory] + list(args),
                                      capture_output=True, env=env, check=True, **kwargs).stdout
            head = git("rev-parse", "HEAD").decode().strip()
            objects = {head.encode(), git("rev-parse", "HEAD^{tree}").strip()}
            transferred = {child[len(rel):] for child in files if child.startswith(rel)}
            for entry in git("ls-tree", "-r", "-t", "-z", head).split(b"\0"):
                if not entry:
                    continue
                meta, name = entry.split(b"\t", 1)
                _, kind, oid = meta.split()
                if kind == b"tree" or (kind == b"blob" and os.fsdecode(name) in transferred):
                    objects.add(oid)
            pack = git("pack-objects", "--stdout", input=b"\n".join(sorted(objects)) + b"\n")
            snapshot = {"head": head, "pack": base64.b64encode(pack).decode("ascii")}
        gitlinks[rel.rstrip("/")] = snapshot
    return json.dumps({"files": files, "gitlinks": gitlinks, "symlinks": symlinks,
                       "symlink_index": symlink_index}, ensure_ascii=True).encode("utf-8")


def referenced_ignored(root, cwd, cmdstr, have, cfg, max_files=200, max_bytes=20 << 20):
    """Gitignored files the command names explicitly (e.g. `bash .outputs/nuc/run.sh`), plus the
    rest of that file's ignored directory, so scripts agents park in ignored dirs exist on the mini.
    Without this, jobs exited 127 because .outputs/ is in .gitignore."""
    try:
        toks = shlex.split(cmdstr, posix=True)
    except ValueError:
        toks = cmdstr.split()
    sc = cfg.get("sync", {})
    bases, extra, total = [cwd], [], 0
    rroot = os.path.realpath(root)
    for i, t in enumerate(toks):
        if i and toks[i - 1] == "cd" and not t.startswith("-"):
            bases.append(os.path.normpath(os.path.join(bases[-1], t)))
            continue
        if "/" not in t and not t.endswith((".sh", ".mjs", ".cjs", ".js", ".py", ".ts", ".json")):
            continue
        for b in bases:
            fp = os.path.realpath(os.path.join(b, t))
            if not fp.startswith(rroot + "/") or not os.path.isfile(fp):
                continue
            rel = os.path.relpath(fp, rroot)
            if rel in have:
                break
            d = os.path.dirname(fp)
            cands = [fp]
            if d != rroot:
                for dd, _, fs in os.walk(d):
                    cands += [os.path.join(dd, f) for f in fs]
            for c in cands:
                r = os.path.relpath(c, rroot)
                if r in have or r in extra or os.path.islink(c) or not os.path.isfile(c):
                    continue
                if never_synced(r, True, sc, True):
                    continue
                sz = os.path.getsize(c)
                if len(extra) >= max_files or total + sz > max_bytes:
                    break
                extra.append(r); total += sz
            break
    return extra


def wt_name_for(root):
    """The job-host copy name of a work tree: <folder name>-<hash of the path>. Characters outside [A-Za-z0-9._-]
    become "_", so the name is safe in a remote shell; names of plain folders are unchanged (warm copies stay)."""
    name = re.sub(r"[^A-Za-z0-9._-]", "_", os.path.basename(root.rstrip("/")) or "root")
    return "%s-%s" % (name, hashlib.sha1(root.encode()).hexdigest()[:10])


_REMOTE_PATH_SAFE = re.compile(r"[A-Za-z0-9._/+=@,~-]+")


def remote_spec(host, path):
    """host:path for an rsync remote argument. rsync before 3.2.4 passes the path through the job host's shell, so
    only plain path characters are accepted; anything else raises ValueError."""
    if not _REMOTE_PATH_SAFE.fullmatch(path):
        raise ValueError("remote path %r has characters outside [A-Za-z0-9._/+=@,~-]" % path)
    return "%s:%s" % (host, path)


def release_copy_reservation():
    reservation = _GATE_JOB.pop("copy_reservation", None)
    if reservation is None:
        return
    backend, job_id, wt_name, root = reservation
    try:
        backend.storage(job_id, action="cancel-reserve", wt_name=wt_name, worktree=root)
    except (OSError, subprocess.SubprocessError, RuntimeError, ValueError):
        queue_note("storage reservation release unavailable job=%s host=%s" % (job_id, backend.name), {})


def storage_ready(select_host, cfg, root, job_id, lr, info, dry=False):
    failures = _GATE_JOB.setdefault("storage_reserve_failures", {})
    while True:
        host, why, cpus = select_host()
        if dry or host is None or host == LOCAL_HOST or outside_host(host):
            _GATE_JOB["overlay"] = None
            return host, why, cpus, None
        counts = failures.setdefault(host, Counter())
        try:
            backend = gate_backend(host, cfg)
            if backend.copy_policy.get("mode") == "enforce" and not backend.probe():
                raise StorageReserveError("copy_policy_preflight_failed", "current copy policy could not be installed before reservation")
            busy_copies = set()
            _GATE_JOB["overlay"] = overlay = overlay_copy_rule(cfg, host, root)
            per_job_copy = overlay or cfg["machines"][host].get("cleanup_job_copies") or _GATE_JOB.get("git_bases")
            while True:
                registered = dict(info, cpus=cpus, disk_need_gb=candidate_disk_need(host, cfg, job_disk_need(cfg)))
                wt_name = claim_wt(root, host, lr, registered, avoid=busy_copies,
                                   fixed=overlay_wt_name(job_id) if per_job_copy else None)
                previous = _GATE_JOB.get("copy_reservation")
                if previous and (previous[0].name, previous[0].base, previous[2]) != (backend.name, backend.base, wt_name):
                    release_copy_reservation()
                _GATE_JOB["copy_reservation"] = (backend, job_id, wt_name, root)
                try:
                    backend.storage(job_id, action="reserve", wt_name=wt_name, worktree=root,
                                    copy_policy_protocol=1, git_source_known=_GATE_JOB.get("git_source_known"),
                                    copy_busy=cfg.get("copy_busy"))   # end ended jobs' holders; else a sibling
                    break
                except RuntimeError as error:
                    fingerprint = gate_paths.reserve_fingerprint(error)
                    if (not str(error).startswith("HEAVY_COPY_BUSY:") or per_job_copy
                            or len(busy_copies) + 1 >= STORAGE_RESERVE_ATTEMPTS
                            or counts[fingerprint] + 1 >= STORAGE_RESERVE_ATTEMPTS):
                        raise
                    counts[fingerprint] += 1
                    release_copy_reservation()
                    busy_copies.add(wt_name)
                    queue_note("copy name busy host=%s; choosing a sibling before sync" % host, {})
        except (OSError, subprocess.SubprocessError, RuntimeError) as error:
            failure = str(error).partition(":")[0]
            exhausted = False
            if failure != "HEAVY_GATE_STORAGE_FLOOR":
                fingerprint = gate_paths.reserve_fingerprint(error)
                counts[fingerprint] += 1
                exhausted = counts[fingerprint] >= STORAGE_RESERVE_ATTEMPTS
            write_json_atomic(lr, info)
            release_copy_reservation()
            if requeue := getattr(ciq_client, "requeue", None):
                prefix = {"HEAVY_GATE_STORAGE_FLOOR": "storage reservation disk floor",
                          "HEAVY_COPY_BUSY": "copy-in reservation busy"}.get(failure)
                code = failure if prefix else gate_paths.RESERVATION_FAILED
                if isinstance(error, StorageReserveError):
                    code = error.code
                elif isinstance(error, OSError) and isinstance(error.errno, int):
                    code = "storage_reserve_errno_%d" % error.errno
                requeue(f"{prefix or 'SSH storage reservation unavailable'}: {code}")
            queue_note("ssh placement unavailable host=%s operation=storage-reserve error_type=%s; keeping request queued" %
                       (host, type(error).__name__), {})
            if not exhausted:
                queue_sleep(cfg.get("queue_poll_s", 10))
            continue
        return host, why, cpus, wt_name


def claim_wt(root, host, lr, info, avoid=(), fixed=None):
    base = rr_wt_name(root) if _RR.get("commit") else wt_name_for(root)
    return gate_paths.claim_wt(base, LOCAL_RUN, host, lr, info, write_json_atomic, avoid=avoid, fixed=fixed)


def e2e_profile(root, rel_cwd, args, cfg):
    """A repo e2e suite whose global-setup starts its own Postgres/Redis (e.g. Workshop apps/e2e): run those per job
    on the services mini instead. Only for real suite runs (`playwright test`, `npm test`/`npm run test*`), not --list."""
    cmd = " ".join(args)
    for p in cfg.get("e2e_profiles", []):
        if not os.path.isfile(os.path.join(root, p["detect"])):
            continue
        here = rel_cwd == p["rel_prefix"] or rel_cwd.startswith(p["rel_prefix"] + "/") or (p["rel_prefix"] + " ") in cmd + " " \
            or (p["rel_prefix"] + "/") in cmd
        if not here or "--list" in args or "--help" in args:
            continue
        if re.search(r"playwright test|\bnpm (test|t|run test\S*)\b|npm --prefix \S+ (test|run test)", cmd):
            return p
    return None


# A Linux host's memory lines in the macOS format of the disk state probe: swap from /proc/meminfo (MiB),
# pressure from PSI (some avg10 >= 10 warn = 2, >= 30 critical = 4, as the runner's linux_memory), pages swapped in and
# out since boot from /proc/vmstat (4 KiB pages; the minis count 16 KiB pages, so the same page limits are stricter).
LINUX_MEMORY_LINES = ("; /usr/bin/awk '/^SwapTotal:/{t=$2} /^SwapFree:/{f=$2} END{printf \"SWAP total = %.2fM  used = %.2fM  free = %.2fM\\n\", t/1024, (t-f)/1024, f/1024}' /proc/meminfo"
                      "; /usr/bin/awk '/^some/{split($2,a,\"=\"); v=a[2]+0; print \"PRESSURE \" (v>=30?4:(v>=10?2:1))}' /proc/pressure/memory"
                      "; /usr/bin/awk '/^pswpin /{print \"Swapins: \" $2 \".\"} /^pswpout /{print \"Swapouts: \" $2 \".\"}' /proc/vmstat")


def host_excluded(name, cfg):
    never = cfg.get("never_use_hosts", [])
    return (name == LOCAL_HOST or cfg["machines"].get(name, {}).get("ssh_host", name) == LOCAL_HOST or name in never
            or cfg["machines"].get(name, {}).get("ssh_host", name) in never or host_job_refusal(name, cfg) is not None)


def host_skips_command(machine, job):
    return any(re.search(pattern, job.get("cmd") or "") for pattern in machine.get("skip_patterns") or ())


HOST_PLATFORMS = ("darwin", "linux")


def host_platform(name, cfg):
    """machines.<x>.platform; a machine without the key is a Mac (darwin)."""
    return str(((cfg.get("machines") or {}).get(name) or {}).get("platform") or "darwin").lower()


HOST_SECRET_ENV = r"(TOKEN|SECRET|PASSWORD|PASSWD|API_?KEY|PRIVATE_?KEY|CREDENTIAL|AUTH)"


PIN_RULE_EXIT = 77
DOCKER_KINDS = ("docker", "services", "docker/services")


def strict_pin_rule_refusal(host, cfg):
    """The standing rule (config, not load) of machines.<host> that refuses the job being placed when the
    caller pins it with --strict-host, or None. Every host_job_refusal reason is such a rule: it changes only with
    routing.json (enabled, platform/--os, jobs.heavy, repos, deny_any, lane_off, ...)."""
    if not host or host not in (cfg.get("machines") or {}):
        return None
    try:
        return host_job_refusal(host, cfg, dict(_GATE_JOB, strict_pin=True))
    except Exception:
        return None


def pin_rule_hint(reason):
    text = str(reason or "")
    if "only runner containers and --os linux" in text:
        return "declare --os linux (COMPUTE_OS=linux) or drop the pin"
    if "job wants --os" in text:
        return "drop --os or pin a host of that platform"
    return "drop the pin (heavy places the job) or change the job"


def host_job_refusal(name, cfg, job=None):
    """Why host `name` may not take the job being placed (_GATE_JOB), or None.
    machines.<x>.enabled false: the host takes no job (the off switch; status still lists it).
    machines.<x>.jobs (for example a Linux host): the host takes only jobs that pass every line of the rule:
      repos [mirror keys] (empty = any), classes [job classes] (empty = any), match_any [regex on the command]
      (empty = any), never deny_any [regex], never a requirement outside requirements_ok, never docker or shared
      services unless "docker" is in requirements_ok, never an -e key that looks like a secret (secret_env regex).
    With no job (status, where without a command) only `enabled` applies."""
    machine = (cfg.get("machines") or {}).get(name) or {}
    if machine.get("enabled") is False:
        return "host off (machines.%s.enabled false)" % name
    job = _GATE_JOB if job is None else job
    want_os = (job or {}).get("os")
    if want_os and host_platform(name, cfg) != want_os:
        return "%s: platform %s, job wants --os %s" % (name, host_platform(name, cfg), want_os)
    if "headed-session" in ((job or {}).get("requirements") or ()) and "headed-session" not in machine.get("roles", ()):
        return "%s: headed-session capability not offered" % name
    # machines.<x>.lane_off {repo key or "*": [lanes]} closes lanes on a host WITHOUT the strict job rule of a jobs
    # block (jobs.lane_off alone would make the host refuse every job that the jobs rule does not allow)
    if job and job.get("cmd") and not job.get("local_agent_ci"):
        why = lane_off_refusal(name, machine.get("lane_off"), job)
        if why:
            return why
    rule = machine.get("jobs")
    if not isinstance(rule, dict):
        return None
    if not job or not job.get("cmd"):
        return None
    if job.get("local_agent_ci") and rule.get("local_agent") is True:
        if job_queue_lane(job) in ("release", "revert"):
            return lane_off_refusal(name, rule.get("lane_off"), job)
        return None        # the local agent's runner container (and its probe) may run here
    # jobs.heavy "runners_and_linux_only": the host takes the local agent's runner containers (above) and jobs that
    # declare `--os linux`, no other heavy job in any lane. Results of Mac-targeted suites there under mixed load
    # were not trustworthy (gate timeouts, host-only failures, shards red there and green on a Mac). A refused job
    # takes a Mac, an outside runner or waits.
    if rule.get("heavy") == "runners_and_linux_only" and str((job or {}).get("os") or "").lower() != "linux":
        return "%s: only runner containers and --os linux jobs (jobs.heavy runners_and_linux_only)" % name
    cmd = job.get("cmd") or ""
    allowed = set(rule.get("requirements_ok") or [])
    if (job.get("needs_docker") or job.get("shared_services") or job.get("services")) and "docker" not in allowed:
        return "%s: no docker or services jobs" % name
    missing = sorted(set(job.get("requirements") or []) - allowed - {"node"})   # node: the node@<pin> probe decides
    if missing:
        return "%s: requirement %s not offered" % (name, ",".join(missing))
    classes = rule.get("classes") or []
    if classes and job.get("job_class") not in classes:
        return "%s: class %s not offered" % (name, job.get("job_class"))
    secret = rule.get("secret_env", HOST_SECRET_ENV)
    keys = [key for key in job.get("env_keys") or [] if secret and re.search(secret, key, re.I)]
    if keys:
        return "%s: a secret-like env key (%s)" % (name, ",".join(keys[:3]))
    for pattern in rule.get("deny_any") or []:
        if re.search(pattern, cmd, re.I):
            return "%s: command matches deny %s" % (name, pattern)
    matches = rule.get("match_any") or []
    if matches and not any(re.search(pattern, cmd, re.I) for pattern in matches):
        return "%s: command matches no allowed pattern" % name
    repos = rule.get("repos") or []
    if repos:
        if "repo_key" not in job:
            job["repo_key"] = job_repo_key(job["root"]) if job.get("root") else None
        if job["repo_key"] not in repos:
            return "%s: repo %s not offered" % (name, job["repo_key"])
    # jobs.lane_off {repo key: [lanes]}: this host takes none of that repo's jobs in those lanes (for example a
    # timing-bound test that times out on one host and passes outside and on the Macs; its gate-lane jobs go to the
    # Macs or an outside runner, else wait).
    return lane_off_refusal(name, rule.get("lane_off"), job)


def lane_off_refusal(name, lane_off, job):
    """{repo key or "*": [lanes]}: this host takes none of that repo's jobs in those lanes, or None."""
    if not isinstance(lane_off, dict) or not lane_off:
        return None
    lane = job_queue_lane(job)
    if is_runner_launch(job) and lane not in ("release", "revert"):
        return None
    if "repo_key" not in job:
        job["repo_key"] = job_repo_key(job["root"]) if job.get("root") else None
    # The key "*" is every repo (for example: gate-lane jobs of every repo stay off a host)
    lanes = list(lane_off.get(job.get("repo_key")) or []) + list(lane_off.get("*") or [])
    if lane in lanes:
        return "%s: %s lane of %s not offered" % (name, lane, job.get("repo_key"))
    return None


_NUM = r"(-?[0-9]+(?:\.[0-9]+)?)"
REFUSAL_RULES = (
    # (rule, regex on the reason, {field: group}) - the first match wins; numbers are copied as written
    ("runner_reserve", r"runner reserve: granted CPUs %s \+ %s \+ %s kept for a runner > cap %s" % (_NUM, _NUM, _NUM, _NUM),
     {"granted": 1, "need": 2, "reserve": 3, "cap": 4}),
    ("runner_reserve_mem", r"runner reserve: MemAvailable %s - ask %s - %s kept for a runner < floor %s" % (_NUM, _NUM, _NUM, _NUM),
     {"mem_available": 1, "need_mem": 2, "reserve_mem": 3, "floor": 4}),
    ("granted_cap", r"granted CPUs %s \+ %s > cap %s" % (_NUM, _NUM, _NUM), {"granted": 1, "need": 2, "cap": 3}),
    ("suite_idle", r"suite needs its peak in measured idle CPU: idle %s - start-up charges %s < %s" % (_NUM, _NUM, _NUM),
     {"idle": 1, "pending": 2, "need": 3}),
    ("idle_need", r"job needs its charge in measured idle CPU: idle %s - start-up charges %s(?: - runner reserve %s)? < %s" % (_NUM, _NUM, _NUM, _NUM),
     {"idle": 1, "pending": 2, "reserve": 3, "need": 4}),
    ("cpu_room", r"idle %s%% \(%s cores\) below need %s" % (_NUM, _NUM, _NUM), {"idle_pct": 1, "room": 2, "need": 3}),
    ("cpu_room", r"(?:load1|accounted CPU) %s \+ pending %s \+ reservation %s = %s > target %s" % (_NUM, _NUM, _NUM, _NUM, _NUM),
     {"busy": 1, "pending": 2, "need": 3, "projected": 4, "target": 5}),
    ("cpu_room", r"load1 %s \+ pending %s >= target %s" % (_NUM, _NUM, _NUM), {"busy": 1, "pending": 2, "target": 3}),
    ("cpu_room", r"no real CPU idle", {}),
    ("lane_rule", r"lane of (\S+) not offered", {"repo": 1}),
    ("repo_rule", r"repo (\S+) not offered", {"repo": 1}),
    ("class_rule", r"class (\S+) not offered", {"class": 1}),
    ("job_rule", r"(?:command matches|secret-like env key|not offered|takes no job)", {}),
    ("memory", r"memory|swap", {}),
    ("disk", r"disk", {}),
    ("capability", r"capabilit|probe pending|tool|missing|gui_session", {}),
    ("probe_unknown", r"probe has no load|measurement unavailable|unreachable|probe unavailable|timed out", {}),
    ("queue", r"^queue|kept for|held for|goes first|started on|burst", {}),
)


def refused_line(name, reason):
    """`refused host=<h> rule=<rule> <field>=<number> ... why="<text>"` - one stable line per host."""
    text = str(reason or "")
    rule, fields = "other", {}
    for candidate, pattern, groups in REFUSAL_RULES:
        found = re.search(pattern, text)
        if found:
            rule = candidate
            fields = {key: found.group(index) for key, index in groups.items() if found.group(index) is not None}
            break
    if rule == "cpu_room":
        try:
            if "target" in fields:
                fields["room"] = "%.1f" % (float(fields["target"]) - float(fields["busy"]) - float(fields["pending"]))
            elif not fields:
                fields = {"room": "0.0"}
        except (KeyError, ValueError):
            pass
    parts = ["refused", "host=%s" % name, "rule=%s" % rule] + ["%s=%s" % (k, v) for k, v in fields.items()]
    return " ".join(parts) + " why=" + json.dumps(text[:200])


def where_result(host, cls, kind, cpus, why, refusals=None, strict_pin=None, cfg=None):
    """The end of `heavy where`. STDOUT: exactly one result line, last (tools read the last stdout line as the
    chosen host: a land router and a release kit's mini router). When the job would queue,
    one `refused host=... rule=...` line per refusing host goes to STDERR (the local agent logs it at each claim);
    on stdout they would follow the result line and gates would read "local run refused" as the result."""
    if cfg and (caps := _GATE_JOB.get("capabilities")):
        for name in ([strict_pin] if strict_pin else cfg["machines"]):
            if name in cfg["machines"]:
                p = (_read_probe_cache(probe_cache_file(name, cfg)) or {}).get("p")
                for note in stale_capability_notes(name, p, caps):
                    warn(note)
    if not host:
        refusals = dict(refusals or {})
        lines = [refused_line(name, reason) for name, reason in sorted(refusals.items())]
        if strict_pin and strict_pin not in refusals:
            lines.append(refused_line(strict_pin, "host %s is not a candidate for this job (no probe, tool or role)" % strict_pin))
        try:
            sys.stdout.flush()
            for line in lines:
                sys.stderr.write(line + "\n")
            sys.stderr.flush()
        except BrokenPipeError:
            pass
    print("%s (%s class, %s kind, %s cpus: %s)" % (host or ("queued" if why.startswith("would queue") else "local"), cls, kind, cpus, why))


def ancestor_cmdlines(max_depth=12):
    """-> the command lines of this process's ancestors, nearest first (Linux /proc, else ps). Never raises."""
    out, pid = [], os.getppid()
    for _ in range(max_depth):
        if pid <= 1:
            break
        try:
            if os.path.exists("/proc/%d/stat" % pid):
                with open("/proc/%d/cmdline" % pid, "rb") as stream:
                    cmd = stream.read().replace(b"\0", b" ").decode("utf-8", "replace").strip()
                with open("/proc/%d/stat" % pid) as stream:
                    ppid = int(stream.read().rsplit(")", 1)[1].split()[1])
            else:
                row = subprocess.run(["ps", "-o", "ppid=,args=", "-p", str(pid)], capture_output=True, text=True,
                                     timeout=2).stdout.strip()
                if not row:
                    break
                ppid, _, cmd = row.partition(" ")
                ppid = int(ppid)
        except (OSError, ValueError, IndexError, subprocess.SubprocessError):
            break
        out.append(cmd)
        pid = ppid
    return out


def land_tool_lane(cfg, ancestors=None):
    """routing.json land_tool_lanes {"enabled", "rules": [{"ancestor": regex, "lane": gate|batch}]}: a
    heavy call without a lane whose ancestor process matches a rule (for example a land tool's land.py / land.zsh /
    batcher.zsh) gets that lane; the first rule that matches any ancestor wins. -> (lane, matched ancestor) or None."""
    rule = (cfg or {}).get("land_tool_lanes") or {}
    if not isinstance(rule, dict) or rule.get("enabled") is False or not rule.get("rules"):
        return None
    chain = ancestor_cmdlines(int(rule.get("max_depth", 12))) if ancestors is None else ancestors
    for entry in rule["rules"]:
        try:
            pattern = re.compile(str(entry["ancestor"]))
            lane = str(entry["lane"]).strip().lower()
        except (KeyError, re.error, TypeError):
            continue
        if lane not in ("gate", "batch", "hotfix", "release", "revert"):
            continue
        for cmd in chain:
            m = pattern.search(cmd)
            if m:
                return lane, m.group(0)[-80:]
    return None


def caller_placement_source(cfg, task, land_caller, worker, release):
    """Identify the tools and agents covered by rule R030."""
    if release:
        return None
    if land_dry_policy.builder_matches(task):
        return CALLER_LABELS["author_preflight"] if str(task).startswith("author-preflight-") else "builder preflight"
    if land_dry_policy.matches({"task": task}, cfg):
        return CALLER_LABELS["land_dry"]
    if land_caller:
        return CALLER_LABELS["land_tool_next"] if "/land-next/" in land_caller[1] else CALLER_LABELS["land_tool"]
    return "agent" if worker else None


def log_caller_placement(job, caller, task, project, ignored, kept, dry):
    if not caller or not (ignored or kept):
        return
    try:
        with open(os.path.join(DATA, "queue.log"), "a") as stream:
            for message, flags in (("caller placement ignored", ignored), ("caller placement kept", kept)):
                for flag in sorted(flags):
                    print(json.dumps(dict(ts=now_iso(), msg=message, job=job, caller=caller,
                                          task=task, project=project, flag=flag, dry=dry)), file=stream)
    except OSError:
        pass


def bundle_archive(cfg, cwd, argv):
    """routing.json land_tool_lanes.bundle_archive {"cwd": regex, "command": [program, args...]}: a release bundle
    call of a land tool that copies only its candidate archive. The program matches by base name, the arguments
    exactly, and the regex must match the working directory. Without the key nothing matches."""
    rule = (cfg.get("land_tool_lanes") or {}).get("bundle_archive")
    if not isinstance(rule, dict) or not rule.get("cwd") or not rule.get("command") or not argv:
        return False
    command = [str(word) for word in rule["command"]]
    return bool(os.path.basename(argv[0]) == command[0] and list(argv[1:]) == command[1:]
                and re.search(rule["cwd"], cwd))


def queue_admission_class(job, cfg, environ=None):
    import revert_priority
    env = os.environ if environ is None else environ
    rule = cfg.get('revert_gate_priority') or {}
    lane = job_queue_lane(job)
    if lane == 'revert':
        return 'revert'    # older CIQ clients send gate plus this tag
    task = str(job.get('task') or '')
    if (not rule.get('enabled') or lane != 'gate' or not job.get('root')
            or not (env.get(rule.get('env', REVERT_GATE_ENV)) == '1'
                    or task.startswith(rule.get('task_prefix', 'auto-revert-')))):
        return ''
    return revert_priority.admission_class(job_repo_key(job['root']), task, lane, env, cfg)


def stage_resources(cfg, job):
    """The configured resources of this job's pipeline part: cfg["stage_resources"][<repo key>][<lane>] as
    fleet_config.apply_stages writes it from the enrolled projects, or {}."""
    table = cfg.get("stage_resources")
    if not isinstance(table, dict) or not table:
        return {}
    repo = job.get("repo_key") or (job_repo_key(job["root"]) if job.get("root") else None)
    return dict((table.get(repo) or {}).get(job_queue_lane(job)) or {})


def job_queue_lane(job):
    """The queue lane of a job: hotfix/release/revert/gate for pre-land and gate jobs (a pre-land mark, --kind gate, or a
    named gate lane), else the named lane (work, batch), else work."""
    named = str((job or {}).get("named_lane") or os.environ.get("COMPUTE_LANE") or "").strip().lower()
    if named in ("hotfix", "release", "gate", "batch", "revert"):
        return named
    if (job or {}).get("hotfix"):
        return "hotfix"
    if (job or {}).get("preland") or (job or {}).get("lane") or (job or {}).get("kind") == "gate":
        return "gate"
    return named or "work"


def quiet_hotfix_requested(lane, hotfix, env):
    """A caller can request a quiet Mac for a job in the hotfix lane."""
    return (lane == "hotfix" or (not lane and hotfix)) and env.get("COMPUTE_TIMING_SENSITIVE") == "1"


def machine_docker_start(host, cfg):
    """machines.<x>.docker_start lets the runner bring a dead daemon back for that host (for example: colima
    start); the global docker_start stays empty (another service on the other hosts owns Colima starts)."""
    machine = (cfg.get("machines") or {}).get(host) or {}
    return list(machine.get("docker_start", cfg.get("docker_start", [])) or [])


def docker_machines(cfg):
    return {name: machine for name, machine in cfg["machines"].items()
            if not host_excluded(name, cfg)
            # Roles only. A docker CLI found by the probe would make any host a services
            # host and let ensure_services auto-start Colima there; only hosts given role docker may run it.
            and "docker" in machine.get("roles", [])}


def wait_docker_machines(cfg, dry=False):
    state = {}
    while True:
        machines = docker_machines(cfg)
        if machines:
            return cfg, machines
        excluded = [name for name in cfg["machines"] if host_excluded(name, cfg)]
        why = "no eligible docker host; " + (", ".join(excluded) + " excluded" if excluded else "no host reports docker")
        if dry:
            print(why)
            return cfg, machines
        write_job_state("queued")
        queue_note(why, state)
        queue_sleep(cfg.get("queue_poll_s", 10))
        cfg = load_cfg()


@contextmanager
def service_relay(plan, host, be, cfg, job_id):
    if not plan:
        yield None
        return
    services_host = plan["services_host"]
    fwd_proc = None
    starting_services, startup_signals = True, []
    previous = {s: signal.getsignal(s) for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
    def interrupted(signum, frame):
        if starting_services:
            startup_signals.append(signum)
        else:
            raise SystemExit(128 + signum)
    try:
        for sig in previous:
            signal.signal(sig, interrupted)
        peer = cfg["machines"][host].get("tailscale_ip")
        callers = caller_ips(cfg)                 # the caller hosts, this one first
        started = time.time()
        try:
            up = svc_call(services_host, cfg, "svc-up",
                          {"job": job_id, "bind_ip": cfg["machines"][services_host]["tailscale_ip"],
                           "allow": [x for x in [peer] + callers if x], "docker_start": machine_docker_start(services_host, cfg)})
        finally:
            starting_services = False
            if startup_signals:
                raise SystemExit(128 + startup_signals[0])
        say("e2e services for %s on %s: postgres %s, redis %s (per-job containers, ready in %.1fs; relay admits only %s and this Pro)"
            % (plan["name"], services_host, up["pg"], up["redis"], time.time() - started, host))
        if services_host != host:
            # Mini-to-mini TCP is blocked. A separate SSH session carries loopback ports through this Pro.
            for attempt in range(3):
                ports = random.sample(range(20000, 60001), 2)
                fw = ["-R", "127.0.0.1:%d:%s" % (ports[0], up["pg"]),
                      "-R", "127.0.0.1:%d:%s" % (ports[1], up["redis"])]
                fwd_proc = subprocess.Popen(be.ssh_base(mux=False) + ["-N", "-o", "ExitOnForwardFailure=yes"] + fw + [be.host],
                                            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
                time.sleep(2)
                if fwd_proc.poll() is None:
                    break
                warning = "e2e port forward to %s failed: %s" % (host, fwd_proc.stderr.read().decode()[-200:])
                if attempt < 2:
                    fwd_proc.wait()
                    fwd_proc.stderr.close()
                    fwd_proc = None
                    warn(warning + "; retrying with new ports")
                elif plan.get("env_file"):
                    warn(warning)
                else:
                    raise RuntimeError(warning)
            pg, redis = "127.0.0.1:%d" % ports[0], "127.0.0.1:%d" % ports[1]
        elif services_host == host:
            pg, redis = up["pg_local"], up["redis_local"]
        else:
            pg, redis = up["pg"], up["redis"]
        yield {"pg": pg, "redis": redis,
               "services": "%s (%s, %s)" % (services_host, up["pg"], up["redis"])}
    finally:
        try:
            try:
                if fwd_proc is not None:
                    fwd_proc.terminate()
                    try:
                        fwd_proc.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        fwd_proc.kill()
                        fwd_proc.wait(timeout=5)
            finally:
                down = svc_call(services_host, cfg, "svc-down", {"job": job_id}, timeout=60)
                say("e2e services removed on %s: %s" % (services_host, " ".join(down.get("removed", []))))
        except Exception as error:
            warn("e2e service teardown failed (%s); the cleanup reaper removes them within 6h" % error)
        finally:
            for sig, handler in previous.items():
                if signal.getsignal(sig) is interrupted:
                    signal.signal(sig, handler)


def svc_call(host, cfg, what, req, timeout=180):
    be = backend_for(host, cfg)
    for i in range(3):
        try:
            if be.probe() is not None:     # also pushes the current runner when it changed
                break
        except Exception:
            pass
        time.sleep(2)
    else:
        raise RuntimeError("services host %s unreachable (3 probes)" % host)
    command = be.remote_command(what)
    if what == "svc-up":
        r = be._startup_ssh(command, what, timeout=timeout, input=json.dumps(req))
    else:
        r = be._ssh(command, timeout=timeout, input=json.dumps(req))
    if r.returncode != 0:
        raise RuntimeError("%s on %s failed: %s" % (what, host, (r.stderr or r.stdout).strip()[-300:]))
    return json.loads(r.stdout.strip().splitlines()[-1])


def kick_cleanup(host):
    """After a job: run the mini cleanup for that host in the background (detached, rate-limited in cleanup.py)."""
    try:
        subprocess.Popen(["/usr/bin/python3", os.path.join(DATA, "cleanup.py"), "--host", host, "--after-job"],
                         stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                         start_new_session=True, env=dict(os.environ, COMPUTE_LOCAL="1"))
    except Exception:
        pass


def ack_done(path, record):
    """An acknowledged record moves to collection-acks/done/. The retry pass reads only the
    top-level files; with 117,484 records (459 MB) in one folder each cleanup.py --after-job spent ~7 s of caller CPU
    reading acknowledged ones (about 3,000 CPU-s an hour)."""
    done = os.path.join(os.path.dirname(path), "done")
    os.makedirs(done, exist_ok=True)
    write_json_atomic(path, record)
    os.replace(path, os.path.join(done, os.path.basename(path)))


def retry_saved_collections(host, cfg):
    pending = []
    for path in glob.glob(os.path.join(DATA, "collection-acks", "*.json")):
        try:
            with open(path) as stream:
                record = json.load(stream)
            if record.get("host") == host and record.get("state") == "pending":
                pending.append((record.get("attempted_at", 0), path, record))
        except (OSError, ValueError):
            continue
    if not pending:
        return []
    try:
        results = []
        groups = {}
        for _, _, record in sorted(pending):
            base = record.get("storage_base_dir")
            if base is not None and not gate_paths.allowed(cfg["machines"][host], base):
                raise ValueError("unconfigured collection storage root")
            groups.setdefault(base, []).append(record)
        for base, records in groups.items():
            backend = backend_for(host, cfg)
            if base is not None:
                backend.m = dict(backend.m, base_dir=base)
            reply = backend.storage(None, action="outputs-saved-batch", acknowledgments=records)
            results.extend(reply["acknowledgments"])
        by_job = {row["job"]: row for row in results}
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError):
        by_job = {}
        results = [dict(job=row[2]["job"], action="held", reason="acknowledgment unavailable") for row in sorted(pending)]
    for _, path, record in sorted(pending):
        record["attempted_at"] = time.time()
        if by_job.get(record["job"], {}).get("action") in ("outputs-saved", "already-removed"):
            record["state"] = "acknowledged"
            ack_done(path, record)
        else:
            write_json_atomic(path, record)
    return results


def preserve_copyback_partials(paths):
    """Move each stage of a failed copy-back to the Trash, or git-ignore it where it is; -> where each one is now.
    A stage that holds no file is removed."""
    found = []
    for path in paths:
        if os.path.islink(path) or not os.path.isdir(path):
            continue
        if not any(files for _, _, files in os.walk(path)):
            shutil.rmtree(path, ignore_errors=True)
            continue
        name, directory = os.path.basename(path), os.path.dirname(path)
        trash = os.path.join(REAL_HOME, ".Trash")
        target = os.path.join(trash, name + "-" + hashlib.sha256(os.fsencode(path)).hexdigest()[:12])
        suffix = 0
        while os.path.lexists(target):
            suffix += 1
            target = os.path.join(trash, name + "-" + hashlib.sha256(os.fsencode(path)).hexdigest()[:12] + "-" + str(suffix))
        try:
            os.makedirs(trash, exist_ok=True)
            os.rename(path, target)
            found.append(target)
        except OSError:
            found.append(path)
            try:
                result = subprocess.run(["git", "-C", directory, "rev-parse", "--git-path", "info/exclude"],
                                        capture_output=True, text=True, timeout=5, check=True)
                exclude = result.stdout.strip()
                if not os.path.isabs(exclude):
                    exclude = os.path.join(directory, exclude)
                with open(exclude, "a+") as stream:
                    fcntl.flock(stream, fcntl.LOCK_EX)
                    stream.seek(0)
                    rule = name + "/"
                    if rule not in stream.read().splitlines():
                        stream.write("\n" + rule + "\n")
                    fcntl.flock(stream, fcntl.LOCK_UN)
            except (OSError, subprocess.SubprocessError):
                warn("partial data could not be moved or git-ignored: %s" % path)
    return found


class MiniProofMonitor:
    def __init__(self, backend, job_id, stage):
        self.backend, self.job_id = backend, job_id
        self.stop_event = threading.Event()
        self.error = None
        def call(request):
            if self.stop_event.is_set() and threading.current_thread() is self.thread:
                raise RuntimeError("proof receiver stopping")
            command = backend.remote_command("detached")
            result = backend._ssh(command, timeout=20, mux=True, input=json.dumps(dict(request, job=job_id)))
            if result.returncode:
                raise RuntimeError("proof transport exit %d" % result.returncode)
            return json.loads(result.stdout)
        self.receiver = ProofReceiver(os.path.join(stage.directory, "proof-stream"),
                                      lambda: call({"action": "proof_list"}),
                                      lambda path, version, offset, length: call(dict(action="proof_read", path=path,
                                                                                   version=version, offset=offset, length=length)),
                                      files_dir=stage.root)
        self.thread = threading.Thread(target=self._run, daemon=True)

    def start(self):
        self.thread.start()

    def _run(self):
        while not self.stop_event.is_set():
            try:
                self.receiver.sync()
                self.error = None
            except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
                self.error = type(error).__name__
            self.stop_event.wait(1)

    def finish(self, final=True):
        self.stop_event.set()
        self.thread.join(21)
        if self.thread.is_alive():
            self.error = "proof receiver did not stop"
            return self.receiver.statistics()
        if not final:
            return self.receiver.statistics()
        try:
            if not self.receiver.finish():
                self.error = "proof stream incomplete; using copy-back"
            else:
                self.error = None
        except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
            self.error = type(error).__name__
        result = self.receiver.statistics()
        if self.error:
            result["stream_error"] = self.error
        return result


def collect_outputs(be, job_id, wt_name, root, pulls, env_pulls, pull_changed, owned, save_ack=False, reconcile=False):
    """Copy the job's outputs into a stage, then publish them all into root and the env folders, one copy-back
    into root at a time. A failed or refused copy-back publishes nothing; its stage goes to the Trash."""
    collected = False
    plain = openrsync_client(RSYNC)
    partial_dir = ".heavy-partial-" + job_id
    rsync_path = be.remote_command("pull-rsync " + shlex.quote(job_id) + " " + shlex.quote(wt_name)) if owned else None
    copy = copy_back.CopyBack(job_id, root, env_output_roots(root, be.cfg))
    lock = copy_back.lock(os.path.join(DATA, "copyback-locks"), root)
    try:
        for attempt, wait_s in enumerate(COPYBACK_BACKOFF_S, 1):
            if attempt > 1:
                delay = wait_s + random.uniform(0, 1)
                queue_note("copy-back retry host=%s job=%s attempt=%d/%d backoff=%.1fs exit=%s stderr=%s" %
                           (be.name, job_id, attempt, len(COPYBACK_BACKOFF_S), delay,
                            diagnostic[0], retry_stderr(diagnostic[1])), {})
                time.sleep(delay)
            state = dict(phase=0, done=0, total=0, reason=None, total_known=True,
                         partial_dir=partial_dir, plain=plain, reconcile=reconcile, rsync_path=rsync_path, copy=copy)
            be._copyback = state
            failures = []
            for phase in ((0,) if plain else (0, 1)):
                state["phase"] = phase
                for fn, args in ([(be.pull, (wt_name, p, root)) for p in pulls] +
                                 [(be.pull_abs, (r, l, f)) for r, l, f in env_pulls] +
                                 ([(be.pull_changed, (job_id, wt_name, root))] if pull_changed else [])):
                    state.pop("diagnostic", None)
                    try:
                        rc = fn(*args)
                    except (OSError, subprocess.SubprocessError) as error:
                        rc = 255
                        state["diagnostic"] = ("unavailable", str(error))
                        state["reason"] = str(error)
                    if rc != 0:
                        failures.append(rc)
                        diagnostic = state.get("diagnostic", (rc, b""))
                        if not state["reason"]:
                            state["reason"] = "copy-back exit %s" % rc
            collected = not failures
            if collected or any(rc not in COPYBACK_TRANSPORT_RC for rc in failures):
                break
        if collected:
            try:
                copy.publish()
            except (copy_back.Refused, OSError) as error:
                collected, diagnostic = False, ("publish", str(error).encode())
                state["reason"] = "copy-back %s: %s" % ("refused" if isinstance(error, copy_back.Refused) else "stopped", error)
                if copy.landed:
                    state["reason"] += "; published before it stopped: " + ", ".join(copy.landed)
        if collected:
            for path in copy.staged():
                shutil.rmtree(path, ignore_errors=True)
        else:
            queue_note("copy-back gave up host=%s job=%s exit=%s stderr=%s" %
                       (be.name, job_id, diagnostic[0], retry_stderr(diagnostic[1])), {})
            paths = preserve_copyback_partials(copy.staged())
            if paths:
                state["reason"] = (state["reason"] or "copy-back failed") + "; copied outputs: " + ", ".join(paths)
    finally:
        os.close(lock)
    be.copy_result = dict(ok=collected, reason=state["reason"], done=state["done"],
                          total=state["total"] if state["total_known"] else "?")
    if copy.replaced:
        be.copy_result["replaced"] = copy.replaced
        warn("copy-back kept %d caller entries it replaced: %s" % (len(copy.replaced), ", ".join(copy.replaced[:5])))
    if owned and collected:
        return acknowledge_collection(be, job_id, state["done"], list(pulls) + [p[0] for p in env_pulls], save_ack)
    elif owned:
        warn("copy-back failed; job storage retained for recovery")
    return None


def acknowledge_collection(be, job_id, copied_bytes, pulls, save_ack=True):
    path = os.path.join(DATA, "collection-acks", job_id + ".json") if save_ack else None
    record = dict(job=job_id, host=be.name, state="pending", attempted_at=time.time(),
                  copied_bytes=copied_bytes, pulls=pulls) if path else None
    if path and hasattr(be, "base"):
        record["storage_base_dir"] = be.base
    if path:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        write_json_atomic(path, record)
    for attempt in range(2):
        try:
            result = be.storage(job_id, copied_bytes=copied_bytes, pulls=pulls)
            if path:
                record["state"] = "acknowledged"
                ack_done(path, record)
            return result
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
            warn("job storage retained: %s" % error)
    return None


def install_targets(argv, rel_cwd):
    """Dirs whose node_modules the command needs: cwd plus npm -w/--workspace/--prefix/-C targets."""
    t = [rel_cwd]
    for i, a in enumerate(argv):
        for flag in ("-w", "--workspace", "--prefix", "-C", "--dir"):
            if a == flag and i + 1 < len(argv):
                t.append(os.path.normpath(os.path.join(rel_cwd, argv[i + 1])))
            elif a.startswith(flag + "="):
                t.append(os.path.normpath(os.path.join(rel_cwd, a.split("=", 1)[1])))
    return t


DEPCHECK_PY = r"""
import os, sys, json
os.environ["CR_REMOTE_BASE"] = sys.argv[1]
sys.path.insert(0, os.path.dirname(sys.argv[4]))
import cr_remote
wt = os.path.join(sys.argv[1], "wt", sys.argv[2])
out = []
for d in json.loads(sys.argv[3]):
    try:
        pj = json.load(open(os.path.join(wt, d, "package.json")))
    except Exception:
        continue
    if not any(pj.get(k) for k in ("dependencies", "devDependencies", "optionalDependencies")):
        continue
    nm = os.path.join(wt, d, "node_modules")
    if os.path.islink(nm) and not os.path.exists(nm):
        why = "node_modules is a dangling link"
    elif not os.path.isdir(nm):
        why = "no node_modules"
    elif not [x for x in os.listdir(nm) if x != ".heavy-hash"]:
        why = "node_modules is empty"
    elif os.path.isfile(os.path.join(wt, d, "package-lock.json")):
        why = cr_remote.dependency_tree_problem(os.path.join(wt, d))
        if why is None and not os.path.isfile(os.path.join(nm, ".heavy-hash")):
            why = "node_modules has no verified lock hash"
        if why is None:
            continue
    else:
        continue
    out.append([d, why])
print(json.dumps(out))
"""


def dep_check_dirs(root, argv, rel_cwd, cmdstr, cfg, package_dirs=None):
    """Dirs a reused copy needs node_modules in: root, the job's install targets, apps/X or packages/X named in the
    command (e.g. `cd apps/frontend && ...`), plus install.also; each mapped to its nearest package.json dir.
    package_dirs (--remote-ref): the folders with a package.json in the commit; no work tree file is read."""
    ds = ["."] + install_targets(argv, rel_cwd)
    for m in re.finditer(r"(?<![\w.-])((?:\.\./)*(?:apps|packages)/[\w.@-]+)", cmdstr or ""):
        ds.append(os.path.normpath(os.path.join(rel_cwd, m.group(1))) if m.group(1).startswith("..") else m.group(1))
    # A bare root `make lint|build|test|check` walks the Makefile's APP_DIRS;
    # install.root_make_dirs lists those dirs so the copy gets their node_modules (apps/landing had none).
    cs = cmdstr or ""
    if (os.path.normpath(rel_cwd) == "." and "APP_DIRS=" not in cs and not re.search(r"(?:^|[\s;&|(])cd\s", cs)
            and re.search(r"(?<![\w./-])make(?:\s+-(?!C\b|-directory\b)\S+)*\s+(?:lint|build|test|check)\b", cs)):
        ds += cfg.get("install", {}).get("root_make_dirs", [])
    for rule in cfg.get("install", {}).get("command_targets", []):
        if (job_repo_key(root) in rule.get("repos", []) and
                command_matches_rule(cs, rule)):
            ds.extend(rule.get("dirs", []))
    also = cfg.get("install", {}).get("also", {})
    for d in list(ds):
        ds += also.get(os.path.normpath(d), [])
    has = (lambda d: d in package_dirs) if package_dirs is not None else (lambda d: os.path.isfile(os.path.join(root, d, "package.json")))
    out = []
    for d in ds:
        d = os.path.normpath(d)
        while d not in (".", "") and not d.startswith("..") and not has(d):
            d = os.path.dirname(d) or "."
        if not d.startswith("..") and d not in out and has(d):
            out.append(d)
    return out


def copy_dep_problems(be, wt_name, dirs):
    """Read-only guard: [[dir, why], ...] for missing or uncertified dependencies. [] = copy usable."""
    if not dirs or not hasattr(be, "_ssh"):
        return []
    command = shlex.join(["/usr/bin/python3", "-B", "-c", DEPCHECK_PY, be.base, wt_name,
                          json.dumps(dirs), be.runner_path])
    r = be._ssh(command, timeout=20)
    if r.returncode != 0:
        raise RuntimeError("ssh exit %d: %s" % (r.returncode, r.stderr.strip()[-200:]))
    return json.loads(r.stdout.strip().splitlines()[-1])


def passthrough_env(cfg, extra):
    env = {}
    pats = cfg.get("env_passthrough", [])
    private = {"TMPDIR", "TMP", "TEMP", "HOME", "PWD", "OLDPWD", "PATH"}
    # heavy's own outside marks and each installed plug's variables never reach a job
    hidden = (outside_job.ENV_PREFIX, *(outside_job.plug_env_prefix(name) for name in outside_names()))

    def secret(key):
        return key in private or key.startswith(hidden)
    for k, v in os.environ.items():
        if not secret(k) and any(fnmatch.fnmatch(k, p) for p in pats):
            env[k] = v
    env.update({k: v for k, v in extra.items() if not secret(k)})
    return env


def output_dir():
    """The caller's heavy output folder: an env path below it is copied back after the run (HEAVY_OUTPUT_DIR overrides)."""
    return os.environ.get("HEAVY_OUTPUT_DIR") or os.path.join(DATA, "output")


def private_tmpdir():
    """This process's $TMPDIR when it is a real directory (not a link) of this user that no group or other user can
    write; else None."""
    folder = os.environ.get("TMPDIR")
    if not folder or not os.path.isabs(folder):
        return None
    try:
        st = os.lstat(folder.rstrip("/") or "/")
    except OSError:
        return None
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid() or st.st_mode & 0o022:
        return None
    return folder


def env_output_roots(root, cfg):
    """Folders below which an env path is copied back after the run: the job's work tree, the caller's folder,
    a private $TMPDIR, the heavy output folder and sync.env_output_roots (absolute paths, default none)."""
    roots = [root, _REF_JOB.get("orig_cwd") or os.getcwd(), private_tmpdir(), output_dir()]
    extra = ((cfg or {}).get("sync") or {}).get("env_output_roots", [])
    roots += [path for path in (extra if isinstance(extra, list) else []) if isinstance(path, str) and os.path.isabs(path)]
    return [path for path in roots if path]


BROWSER_EXECUTABLE_ENV = ("CHROME_PATH", "CHROMIUM_PATH", "PUPPETEER_EXECUTABLE_PATH",
                          "PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH")


def translate_env_paths(env, root, job_id, cfg, note=True, *, linux_host=False):
    """Env values that are Pro paths can't be used on a mini. Rewrite them:
    inside the worktree -> same file in the mini's copy; a Playwright browser build -> the mini's browser cache;
    any other dir/file on the Pro -> a per-job scratch dir on the mini (copied back after the run unless it's
    a profile/cache/tmp dir, and only when it is below one of env_output_roots()).
    Returns {NAME: spec} for the runner and the list of (remote_rel, local_path) to pull."""
    import re
    rev = re.compile(r"/((?:chromium|chromium_headless_shell|chrome|webkit|firefox|ffmpeg)-\d+)(/.*)?$")
    nopull = re.compile(cfg.get("env_paths_no_pull", "PROFILE|CACHE|TMP|TEMP|HOME|CONFIG"), re.I)
    specs, pulls = {}, []
    output_roots = env_output_roots(root, cfg)
    for k, v in list(env.items()):
        if k in ("TMPDIR", "TMP", "TEMP"):
            env.pop(k)
            continue
        if "://" in v:
            continue
        if ":" in v:
            # Path lists cannot be used on a different host. URLs are not path lists.
            if any(part.startswith("/") for part in v.split(":")):
                env.pop(k)
            continue
        if not v.startswith("/"):
            continue
        v = os.path.normpath(v)
        if v == root or v.startswith(root + "/"):
            specs[k] = {"type": "wt", "rel": os.path.relpath(v, root)}
        elif linux_host and k in BROWSER_EXECUTABLE_ENV:
            # The Linux runner checks executables on its own filesystem.
            continue
        elif k == "PLAYWRIGHT_BROWSERS_PATH":
            specs[k] = {"type": "pwcache", "suffix": ""}
        elif rev.search(v):
            m = rev.search(v)
            specs[k] = {"type": "pwcache", "suffix": m.group(1) + (m.group(2) or "")}
        else:
            # All other absolute paths belong to the caller, including /run/user
            # and custom mount points. Use host-owned scratch, never the raw path.
            key = "%s-%s" % (hashlib.sha1(v.encode()).hexdigest()[:8],
                             re.sub(r"[^A-Za-z0-9._-]", "_", os.path.basename(v.rstrip("/")) or "x"))
            is_file = os.path.isfile(v)
            specs[k] = {"type": "scratch", "key": key, "is_file": is_file}
            if not nopull.search(k):
                refused = copy_back.refusal(v, output_roots, is_file)
                if refused is None:
                    pulls.append(("jobs/%s/m/%s" % (job_id, key), v, is_file))
                elif note:
                    say("%s=%s gets a scratch folder and nothing is copied back: %s (allowed: the work tree, this "
                        "folder, a private $TMPDIR, %s and sync.env_output_roots)" % (k, v, refused, output_dir()))
        env.pop(k)
    return specs, pulls


def caller_path_failure(rc, detail, values, root):
    """Only a missing path named by the caller environment is infrastructure.

    Keep this narrow: an ordinary missing project file is a command failure.
    Match one diagnostic line so unrelated test output cannot join two clues.
    """
    if not rc:
        return False
    paths = {part.rstrip("/") for value in values for part in value.split(":")
             if part.startswith("/") and part.rstrip("/")
             and not (part == root or part.startswith(root + "/"))}
    missing = re.compile(r"no such file or directory|enoent|does not exist|not a directory", re.I)
    for line in detail.splitlines():
        if missing.search(line) and any(re.search(r"(?<![\w/.-])" + re.escape(path) + r"(?=$|[/\s'\"),:])", line) for path in paths):
            return True
    return False


# ====================== commands ======================
def kill_tree(pid, grace=5):
    """SIGTERM pid and all its descendants, SIGKILL whatever is left after `grace` seconds."""
    try:
        out = subprocess.run(["/bin/ps", "-axo", "pid=,ppid="], capture_output=True, text=True, timeout=10).stdout
    except Exception:
        out = ""
    kids = {}
    for line in out.splitlines():
        try:
            a, b = line.split()
            kids.setdefault(int(b), []).append(int(a))
        except ValueError:
            pass
    tree, st = [], [pid]
    while st:
        q = st.pop()
        tree.append(q)
        st += kids.get(q, [])
    for sig in (signal.SIGTERM, signal.SIGKILL):
        for q in tree:
            try:
                os.kill(q, sig)
            except OSError:
                pass
        if sig == signal.SIGTERM:
            time.sleep(grace)


def group_running(pgid):
    """True while a process of group pgid is not a zombie, or when ps cannot tell."""
    try:
        out = subprocess.run(["/bin/ps", "-axo", "pgid=,stat="], capture_output=True, text=True, timeout=5).stdout
    except (OSError, subprocess.SubprocessError):
        return True
    rows = (line.split() for line in out.splitlines())
    return any(row[0] == str(pgid) and not row[1].startswith("Z") for row in rows if len(row) == 2)


def stop_group(p, grace=1.0):
    """End the process group that p leads: SIGTERM, up to `grace` seconds for the group to exit, SIGKILL, reap p.
    p is reaped last, so the group id cannot pass to another process while the group is signalled."""
    if p.returncode is not None:
        return
    try:
        os.killpg(p.pid, signal.SIGTERM)
        deadline = time.monotonic() + grace
        while time.monotonic() < deadline and group_running(p.pid):
            time.sleep(0.05)
    except OSError:
        pass
    finally:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except OSError:
            pass
        p.wait()


def _raise_nice(target):
    """preexec_fn for run_local: only ever RAISE niceness. A caller already at a higher nice (an agent wrapper sets 19,
    renice_watch 20) cannot lower it without root (EPERM), which used to crash Popen with 'Exception occurred in
    preexec_fn'. Never raises."""
    try:
        if int(target) > os.getpriority(os.PRIO_PROCESS, 0):
            os.setpriority(os.PRIO_PROCESS, 0, int(target))
    except Exception:
        pass


def run_local(argv, shell, reason, rec, nice=20, host="local", cap_s=None, extra_env=None, loud=True):
    (warn if loud else say)("%s -> running LOCALLY on the Pro" % reason)
    t0 = time.time()
    env = dict(os.environ, COMPUTE_LOCAL="1")   # stops the npm/npx shims from re-routing
    env.update(extra_env or {})                 # -e K=V (older releases dropped it on local runs)
    env["PLAYWRIGHT_SKIP_BROWSER_GC"] = "1"
    from remote.cr_remote import job_bun_bin, read_node_spec, resolve_node
    cwd = os.getcwd()
    root = rec.get("worktree") or cwd
    spec = rec.get("node_requirement")
    version = None
    if spec and host == LOCAL_HOST:
        version = host_node_version(spec, node_need.inventory(PRO_BASE))
        if version is None:
            warn("Node %s missing from the Pro runner cache" % spec)
            return 98
    if not version:
        spec = read_node_spec(root, cwd)
        if spec:
            version = resolve_node(spec, os.path.join(PRO_BASE, "node"))
    node_bin = PRO_NODE_BIN
    if version:
        node_bin = os.path.join(PRO_BASE, "node", "v" + version, "bin")
        if not os.access(os.path.join(node_bin, "node"), os.X_OK):
            warn("project Node %s is missing from %s" % (version, node_bin))
            return 98
        rec["node"], env["HEAVY_NODE"], env["HEAVY_NODE_BIN"] = version, version, node_bin
    env["PATH"] = node_bin + os.pathsep + env.get("PATH", PRO_SYS_PATH)
    try:
        bun_bin = job_bun_bin(root, cwd, os.path.join(PRO_BASE, "bun"))
    except (RuntimeError, ValueError) as error:
        warn(str(error))
        return 98
    if bun_bin:
        env["PATH"] = bun_bin + os.pathsep + env["PATH"]
    node_heap.default_node_heap(env, budget_gib=rec.get("node_heap_budget_gib"))
    write_job_state("running", host)
    p = subprocess.Popen(argv[0] if shell else argv, shell=shell, executable="/bin/bash" if shell else None,
                         env=env, preexec_fn=lambda: _raise_nice(nice), start_new_session=True)
    try:
        watcher, writer = ssh_transport.watch_child(p.pid, own_session=True)
    except BaseException:
        stop_group(p)
        raise
    try:
        rc = p.wait(timeout=cap_s)
    except subprocess.TimeoutExpired:
        # generous safety cap only (pro.safety_cap_s, 30 min): Pro-routed jobs are otherwise never killed mid-run
        warn("safety cap: still running after %ds on the Pro; stopping it (pro.safety_cap_s in routing.json)" % cap_s)
        kill_tree(p.pid)
        rc = p.wait()
        rec["capped_s"] = cap_s
    except BaseException:
        stop_group(p)
        raise
    finally:
        ssh_transport.release_watch(watcher, writer)
    rec.update(host=host, duration_s=round(time.time() - t0, 2), exit=rc, warning=reason)
    log_job(rec)
    return rc


def unreachable_detail(name, m, cfg, state):
    """Distinguish SSH failures from an unavailable runner on the host."""
    host = m.get("ssh_host", name)
    base = m.get("base_dir", "compute-router.noindex")
    check = "test -d %s && echo base=ok || echo base=missing" % shlex.quote(base)
    command = ["/usr/bin/ssh", "-F", SSH_CONFIG, "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", "-o", "ControlMaster=no",
               "-o", "ControlPath=none"] + m.get("ssh_opts", []) + [host, check]
    try:
        r = subprocess.run(command, capture_output=True, text=True, timeout=12)
    except (OSError, subprocess.SubprocessError):
        return state + " (SSH down: probe timed out)"
    if r.returncode != 0:
        return state + " (SSH down: exit %d)" % r.returncode
    facts = dict(line.split("=", 1) for line in r.stdout.split() if "=" in line)
    if facts.get("base") == "missing":
        return state + " (SSH ok; router base missing: %s)" % base
    return state + " (SSH ok; runner probe failed)"


def mirror_refresh_refusal(host, cfg, probe):
    """A background seed can allocate a pack without an admitted job."""
    budget = cfg["machines"].get(host, {}).get("storage_budget")
    if not budget:
        return None
    reading = probe.get("storage_budget")
    if not isinstance(reading, dict):
        return "CI storage budget measurement unavailable"
    required_cap = budget["warm_gib"] * 2**30
    used = reading.get("used_bytes")
    at = positive(reading.get("at"))
    if (reading.get("complete") is not True or reading.get("cap_bytes") != required_cap
            or type(used) not in (int, float) or not math.isfinite(used) or used < 0
            or at is None or not 0 <= time.time() - at < 900):
        return "CI storage budget measurement unavailable"
    if used >= required_cap:
        return "CI storage budget %.2f / %.2f GiB" % (used / 2**30, required_cap / 2**30)
    enforced = dict(cfg, disk_gate=dict(cfg.get("disk_gate") or {}, enabled=True, floor_observe_hosts=[]))
    ok, reason = disk_gate(host, enforced, probe, need=0)
    return None if ok else reason


def mirror_refresh(host, cfg, paths=None, quiet=False):
    """Pre-fill host's Git mirrors with the HEAD of each checkout in seeds.periodic_paths (cleanup.py every 15 min,
    `heavy mirrors`). -> list of (path, info)."""
    sc = seeds_cfg(cfg)
    out = []
    if not sc["enabled"]:
        return out
    be = backend_for(host, cfg)
    for path in (paths if paths is not None else sc["periodic_paths"]):
        if not os.path.isdir(os.path.join(path, ".git")) and not os.path.isfile(os.path.join(path, ".git")):
            continue
        probe = be.probe()
        if not probe:
            break
        reason = mirror_refresh_refusal(host, cfg, probe)
        if reason:
            info = {"hit": False, "mode": "disk hold", "reason": reason}
        else:
            info = be.git_seed(path, [], None) or getattr(be, "last_git_seed", None) or {}
        out.append((path, info))
        if not quiet:
            print("%-7s %s %s" % (host, info.get("mirror") or path, "ok (%s, %.0fs%s)" % (info.get("mode"), info.get("seed_s") or 0,
                  (", pack %s MB" % info.get("pack_mb")) if info.get("pack_mb") else "") if info.get("hit") else "skipped: %s" % info.get("reason")))
    return out


def cmd_mirrors(cfg, args):
    only = args[args.index("--host") + 1] if "--host" in args and args.index("--host") + 1 < len(args) else None
    hosts = [only] if only else [h for h, m in cfg["machines"].items() if m.get("backend", "ssh") in BACKENDS and h not in cfg.get("never_use_hosts", [])]
    paths = [a for a in args if a not in ("--host", only) and os.path.isdir(a)] or None
    for h in hosts:
        try:
            mirror_refresh(h, cfg, paths)
        except Exception as error:
            print("%-7s error: %s" % (h, str(error)[:200]))
    return 0


def cmd_status(cfg):
    print("%-8s %-8s %-18s %-6s %-6s %-8s %s" % ("host", "backend", "load(1/5/15)", "ncpu", "mem%", "disk_gb", "running"))
    for health in infra_health(cfg).snapshot().values():
        if str(health.get("host", "")).startswith(tuple(name + ":" for name in outside_names())) and health.get("until", 0) > time.time():
            print("infra drain: host=%s class=%s reason=%s (recheck after %.0fs)" %
                  (health.get("host"), health.get("job_class"), health.get("reason"), health["until"] - time.time()))
    allrun = []
    for name, m in cfg["machines"].items():
        p = admit_on_cpu(name, cached_probe(name, cfg, fresh=True), cfg)
        if not p:
            state = "BUSY (last probe showed pressure; probe failed)" if last_probe_pressure(name, cfg) else "UNREACHABLE"
            if m.get("backend", "ssh") == "ssh" and not host_excluded(name, cfg):
                state = unreachable_detail(name, m, cfg, state)
            if host_excluded(name, cfg):
                state += "  [drained: never_use_hosts]"
            print("%-8s %-8s %s" % (name, m.get("backend", "ssh"), state))
            continue
        idle = measured_idle_cores(p, p["ncpu"])
        print("%-8s %-8s %-18s %-6s %-6s %-8s %d" % (name, m.get("backend", "ssh"), "/".join("%.2f" % x for x in p["load"]),
              p["ncpu"], p["mem_free_pct"], p.get("disk_free_gb"), len(p["running"])))
        print("         %s; tools: %s" % ("CPU measurement unavailable" if idle is None else "%.1f measured idle cores" % idle, ",".join(p.get("tools", []))))
        caps = p.get("capabilities") or {}
        if capability_probes(cfg):
            print("         capabilities: %s" % ("; ".join("%s %s%s" % (n, "ok" if (caps.get(n) or {}).get("ok") else "unknown (probe pending)" if (caps.get(n) or {}).get("error") == "probe pending" else ("FAIL (%s)" % ((caps.get(n) or {}).get("error") or "?")[:80]) if n in caps else "unknown (probe pending)",
                  (" %ds ago" % caps[n]["age_s"]) if n in caps and "age_s" in caps[n] else "") for n in sorted(capability_probes(cfg))) or "none configured"))
        if p.get("_target_line"):
            print("         " + p["_target_line"])
        if p.get("disk_slow"):
            print("         DISK SLOW under %s: %s (reachable; takes no jobs until the probe's disk steps answer within %ss)" % (
                m.get("base_dir", "compute-router.noindex"), disk_slow_note(p), 3))
        bu = p.get("base_usage") or {}
        if bu.get("trees") or bu.get("foreign"):      # what fills the router base
            trees = ", ".join("%s %.1f GB" % kv for kv in sorted(bu.get("trees", {}).items(), key=lambda kv: -kv[1]))
            line = "         base usage: " + (trees or "-")
            if bu.get("foreign"):
                line += "; FOREIGN trees (not router dirs): " + ", ".join(
                    "%s %.1f GB" % kv for kv in sorted(bu["foreign"].items(), key=lambda kv: -kv[1]))
            if bu.get("partial"):
                line += " (partial: some du timed out)"
            print(line)
        memory_ok, pressure_note = mini_memory_guard(name, p, cfg)
        print("         pressure %s%s" % ("clear" if memory_ok else "busy", ": " + pressure_note if pressure_note else ""))
        print("         %s" % disk_gate(name, cfg, p, "medium")[1])
        for j in p["running"]:
            allrun.append((name, j))
    print("limits: mem free >= %s%%" % MEMORY_GUARD["min_mem_free_pct"])
    try:                                                   # copy-in slots and the adaptive total cap
        used, cap, per_host = copy_slots_in_use(cfg)
        recent = recent_copy_ins(float(adaptive_cfg(cfg.get("sync") or {})["window_s"]))
        rates = sorted(r["mb"] / max(r["s"], 0.1) for r in recent if float(r.get("mb") or 0) >= 5 and r.get("s"))
        print("copy-ins: %d/%d total from this machine (adaptive cap, max %d); per host %s; last %d min: %d copies, median %s MB/s per copy" % (
            used, cap, int(adaptive_cfg(cfg.get("sync") or {})["max_total"]),
            ", ".join("%s %d/%d" % (n, h, l) for n, (h, l) in sorted(per_host.items())),
            int(adaptive_cfg(cfg.get("sync") or {})["window_s"]) // 60, len(recent),
            ("%.2f" % rates[len(rates) // 2]) if rates else "n/a"))
    except Exception as error:
        print("copy-ins: (unavailable: %s)" % error)
    if allrun:
        print("\nrunning jobs:")
        for name, j in allrun:
            print("  %-7s %-8s %2scpu %5ds  %-22s %s" % (name, j.get("class"), j.get("cpus", "?"), time.time() - j.get("start", time.time()),
                  os.path.basename(j.get("worktree") or "")[:22], j.get("cmd", "")[:100]))
    return 0


def cmd_log(n):
    try:
        lines = open(LOG).read().splitlines()[-n:]
    except IOError:
        lines = []
    for l in lines:
        print(l)
    return 0


# ====================== Git ref and proof jobs: runs of one Git tree with a proof line ======================
#   --ref REF: run the tree of REF in a temporary detached work tree (removed at the end, also on failure).
#   --proof: print "HEAVY-PROOF v1 ..." as the last stdout line and store the record in DATA/proofs.
#   --proof-max-age S (default 86400) / --proof-fresh: reuse a stored pass younger than S / never reuse.
REF_JOB_USAGE_EXIT = 78
PROOF_NONE_EXIT = 75
PROOF_MAX_AGE_S = 86400.0
WORKTREE_MAX_SLOTS = 16             # default; routing.json worktree_slots.max_slots
WORKTREE_SLOT_WAIT_S = 5.0
PROOF_KEYS = ("tree", "commit", "verdict", "exit", "where", "env", "cmd", "job", "run_s", "mem_gb")
PROOF_DIR = os.path.join(DATA, "proofs")
WORKTREE_SLOT_DIR = os.path.join(DATA, "k5-trees")
CHEAP_WORKTREE = "/usr/local/bin/cheap-worktree"
CHEAP_REF_RECORD = ".heavy-cheap-ref.json"
_REF_JOB = {}       # this process: options, the temporary work tree, the proof facts, the last job record


class RefJobError(Exception):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def __init__(self, stage, error):
        super().__init__("stage %s: %s" % (stage, type(error).__name__))
        self.stage = stage
        self.error_type = type(error).__name__


def proof_token(value):
    """One proof-line value: no spaces, only safe characters."""
    text = "na" if value is None or value == "" else str(value)
    return re.sub(r"[^A-Za-z0-9_.:/@+-]", "_", text)[:120]


def proof_command_hash(cmdstr):
    return hashlib.sha256(cmdstr.encode("utf-8")).hexdigest()[:16]


def ref_job_git(top, *args, timeout=120, copy_cfg=None):
    env = dict(os.environ, GIT_OPTIONAL_LOCKS="0")
    command = caller_copy_argv(["git", "-C", top, *args], copy_cfg)
    return subprocess.run(command, capture_output=True, text=True, env=env, timeout=timeout)


def resolve_git_bases(root, names, *, fetch_missing=False):
    refs = {}
    for name in names:
        if name.startswith("origin/"):
            name = "refs/remotes/" + name
        if not name.startswith("refs/remotes/origin/") or name == "refs/remotes/origin/HEAD":
            raise ValueError("Git base must name an origin tracking branch")
        if ref_job_git(root, "check-ref-format", name).returncode:
            raise ValueError("invalid Git base ref " + name)
        result = ref_job_git(root, "rev-parse", "--verify", "--quiet", name + "^{commit}")
        if result.returncode and fetch_missing:
            project_git.fetch_git_base(root, name.removeprefix("refs/remotes/origin/"))
            result = ref_job_git(root, "rev-parse", "--verify", "--quiet", name + "^{commit}")
        oid = result.stdout.strip()
        if result.returncode or not re.fullmatch(r"[0-9a-f]{40}", oid):
            raise ValueError("Git base ref unavailable in the caller: %s; fetch that origin branch first" % name)
        refs[name] = oid
    return refs


def ref_job_comparisons(root, names, *, fetch_missing, include_head):
    refs = _REF_JOB.get("git_bases")
    if refs is None:
        refs = resolve_git_bases(root, names, fetch_missing=fetch_missing)
    head = ref_job_resolve(root, None)[1] if include_head else None
    _REF_JOB["git_bases"] = refs
    return refs, head


def default_job_git_revisions(root, cfg):
    head = ref_job_git(root, "rev-parse", "--verify", "--quiet", "HEAD^{commit}").stdout.strip()
    if not re.fullmatch(r"[0-9a-f]{40}", head):
        return None
    branch = (cfg.get("project_base_branches") or {}).get(job_repo_key(root))
    if branch:
        landing = "refs/remotes/origin/" + branch
    else:
        landing = ref_job_git(root, "symbolic-ref", "-q", "refs/remotes/origin/HEAD").stdout.strip()
        landing = landing or "refs/remotes/origin/main"
    for ref in (landing, "refs/heads/" + landing.removeprefix("refs/remotes/origin/")):
        tip = ref_job_git(root, "rev-parse", "--verify", "--quiet", ref + "^{commit}")
        if tip.returncode == 0:
            result = ref_job_git(root, "merge-base", head, tip.stdout.strip())
            if result.returncode not in (0, 1):
                raise RuntimeError("could not resolve Git merge base for " + ref)
            return head, result.stdout.strip() or None
    return head, None


def ref_job_resolve(cwd, ref):
    """-> (repo top, commit, tree) for REF (HEAD without REF) of the repository of cwd. RefJobError 78 if none."""
    top = git_root(cwd)
    if not top:
        raise RefJobError(REF_JOB_USAGE_EXIT, "heavy: --ref and --proof need a Git repository; %s is not in one" % cwd)
    name = "HEAD" if ref is None else ref
    if not name.strip() or name.startswith("-") or any(c in name for c in "\0\n\r"):
        raise RefJobError(REF_JOB_USAGE_EXIT, "heavy: --ref %r is not a commit id or a ref" % name)
    found = ref_job_git(top, "rev-parse", "--verify", "--quiet", name + "^{commit}")
    commit = found.stdout.strip()
    if found.returncode != 0 or not re.fullmatch(r"[0-9a-f]{40}", commit):
        commit = ref_job_tree_commit(top, name) if ref is not None else None
    if not commit:
        raise RefJobError(REF_JOB_USAGE_EXIT, "heavy: --ref %s: no such commit or tree in %s" % (name, top))
    found = ref_job_git(top, "rev-parse", "--verify", "--quiet", commit + "^{tree}")
    tree = found.stdout.strip()
    if found.returncode != 0 or not re.fullmatch(r"[0-9a-f]{40}", tree):
        raise RefJobError(REF_JOB_USAGE_EXIT, "heavy: cannot read the tree of %s in %s" % (commit, top))
    return top, commit, tree


def ref_job_tree_commit(top, name):
    """--ref with a tree id (the land tool knows the merge tree): a commit object for that tree with fixed author,
    date and message, so one tree always gives the same commit id. It is written to the object store only (no ref);
    git gc removes it later. -> the commit id, or None when name is not a tree."""
    found = ref_job_git(top, "rev-parse", "--verify", "--quiet", name + "^{tree}")
    tree = found.stdout.strip()
    if found.returncode != 0 or not re.fullmatch(r"[0-9a-f]{40}", tree):
        return None
    fixed = dict(os.environ, GIT_AUTHOR_NAME="heavy", GIT_AUTHOR_EMAIL="heavy@localhost", GIT_COMMITTER_NAME="heavy",
                 GIT_COMMITTER_EMAIL="heavy@localhost", GIT_AUTHOR_DATE="1970-01-01T00:00:00Z",
                 GIT_COMMITTER_DATE="1970-01-01T00:00:00Z", GIT_OPTIONAL_LOCKS="0")
    made = subprocess.run(["git", "-C", top, "-c", "commit.gpgsign=false", "commit-tree", tree, "-m", "heavy --ref tree " + tree],
                          capture_output=True, text=True, env=fixed, timeout=60)
    commit = made.stdout.strip()
    return commit if made.returncode == 0 and re.fullmatch(r"[0-9a-f]{40}", commit) else None


def ref_job_dirty(top):
    """Changed and untracked (not ignored) files of the work tree at top."""
    found = ref_job_git(top, "status", "--porcelain=v1", "--untracked-files=normal")
    if found.returncode != 0:
        raise RefJobError(REF_JOB_USAGE_EXIT, "heavy: git status failed in %s: %s" % (top, found.stderr.strip()[-200:]))
    return [line for line in found.stdout.splitlines() if line.strip()]


def ref_remove_tree(top, path):
    """Remove a temporary work tree of heavy. When git cannot remove it, move it to the Trash (never delete)."""
    if not os.path.lexists(path):
        return True
    try:
        ref_job_git(top, "worktree", "remove", "--force", "--force", path)
    except (OSError, subprocess.SubprocessError):
        pass
    if not os.path.lexists(path):
        return True
    try:
        os.makedirs(REGISTRATION_TRASH, exist_ok=True)
        target = os.path.join(REGISTRATION_TRASH, "ref-tree-%s-%d-%d" % (os.path.basename(path), os.getpid(), int(time.time() * 1000)))
        os.rename(path, target)
        warn("temporary work tree %s moved to %s (git could not remove it)" % (path, target))
        return True
    except OSError as error:
        warn("could not remove temporary work tree %s: %s" % (path, error))
        return False


def ref_checkout(top, commit, cfg=None):
    """A detached work tree of commit in a slot of WORKTREE_SLOT_DIR/<repo>/slot-N/<repo name>. The slot is held by an
    flock for the life of this process. A slot folder whose lock is free is left from a dead process: it is removed
    before use. The path of a slot is stable, so a mini reuses its copy (and node_modules) for the next run."""
    held = _REF_JOB.get("checkout")
    if held and held["commit"] == commit and os.path.isdir(held["path"]):
        return held["path"]
    if held:
        ref_release_checkout()
    found = ref_job_git(top, "rev-parse", "--git-common-dir")
    if found.returncode != 0:
        raise RefJobError(REF_JOB_USAGE_EXIT, "heavy: cannot find the Git folder of %s" % top)
    common = os.path.realpath(os.path.join(top, found.stdout.strip()))
    base = os.path.join(WORKTREE_SLOT_DIR, hashlib.sha1(common.encode()).hexdigest()[:12])
    os.makedirs(base, exist_ok=True)
    name = os.path.basename(common[:-5] if common.endswith("/.git") else common) or "tree"
    limit, min_free = ref_tree_limits()
    waited_at, said_at = time.time(), 0.0
    while True:
        got = ref_try_slot(top, commit, base, name, limit, min_free, cfg)
        if got is not None:
            return got
        # No free slot is a wait, never a refusal (a job waits; it never fails for placement). A slot is an
        # flock of a live heavy process; the kernel frees it when that process ends, so no slot can leak.
        if time.time() - said_at >= 60:
            said_at = time.time()
            say("--ref: waiting for a temporary work tree slot of this repository (%d slots, all held by live heavy "
                "processes, or disk free below %.0f GB for a new one); waited %.0fs" % (limit, min_free, time.time() - waited_at))
        time.sleep(WORKTREE_SLOT_WAIT_S)


def ref_tree_limits():
    """(slots per repository, GB of free disk needed to make a NEW slot folder) from routing.json
    worktree_slots {max_slots, min_free_gb}. 20 parallel workers can hold all 16 slots (each slot is held for the
    whole queue wait); `heavy --ref` used to exit with a refusal then. A tree is about 0.7 GB (a web app, without
    node_modules); the bound is free disk, not the count."""
    try:
        with open(site_routing_path()) as stream:
            cfg = json.load(stream)
            rule = (cfg.get("worktree_slots") or {}) if isinstance(cfg, dict) else {}
    except (OSError, ValueError, AttributeError):
        rule = {}
    if not isinstance(rule, dict):
        rule = {}
    slots, floor = rule.get("max_slots"), rule.get("min_free_gb")
    slots = int(slots) if isinstance(slots, (int, float)) and not isinstance(slots, bool) and 1 <= slots <= 512 else WORKTREE_MAX_SLOTS
    floor = float(floor) if isinstance(floor, (int, float)) and not isinstance(floor, bool) and floor >= 0 else 40.0
    return slots, floor


def ref_disk_free_gb(path):
    try:
        st = os.statvfs(path)
        return st.f_bavail * st.f_frsize / 1e9
    except OSError:
        return None


def cheap_ref_command(args, cfg=None, lock=None):
    command = caller_copy_argv([CHEAP_WORKTREE, *args], cfg)
    env = dict(os.environ, GIT_CONFIG_COUNT="1", GIT_CONFIG_KEY_0="core.hooksPath",
               GIT_CONFIG_VALUE_0="/dev/null")
    env.pop("GIT_INDEX_FILE", None)
    if lock is None:
        return subprocess.run(command, capture_output=True, text=True, env=env, timeout=600)
    env["CHEAP_WORKTREE_OWNER"] = "lock:" + os.path.realpath(lock.name)
    # The creator may outlive a killed heavy caller. Retain the slot in that
    # process too, with an fd above the tool's lock descriptors (6 to 9).
    fd = fcntl.fcntl(lock.fileno(), fcntl.F_DUPFD_CLOEXEC, 10)
    try:
        return subprocess.run(command, capture_output=True, text=True, env=env, timeout=600, pass_fds=(fd,))
    finally:
        os.close(fd)


def cheap_ref_event(event, path=None, **fields):
    try:
        with state_open(os.path.join(DATA, "cheap-worktree.jsonl")) as stream:
            stream.write(json.dumps(dict(t=time.time(), event=event, source="caller-ref", path=path, **fields)) + "\n")
    except OSError as error:
        warn("cheap-worktree event log unavailable: %s" % type(error).__name__)


def cheap_ref_prefix(folder):
    return "heavy-ref-" + hashlib.sha256(os.path.realpath(folder).encode()).hexdigest()[:16]


def remove_cheap_ref(folder, dry=False):
    """Under the slot's flock, remove its registered cheap checkout, if any."""
    marker = os.path.join(folder, CHEAP_REF_RECORD)
    try:
        fd = os.open(marker, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    with os.fdopen(fd) as stream:
        record = json.load(stream)
    path = record.get("path") if isinstance(record, dict) else None
    if not isinstance(path, str) or not os.path.isabs(path) or os.path.normpath(path) != path:
        raise ValueError("invalid cheap-worktree slot path")
    prefix = cheap_ref_prefix(folder)
    parent = os.path.dirname(path)
    if os.path.basename(parent) != prefix or os.path.islink(parent):
        raise ValueError("invalid cheap-worktree slot path")
    if not dry:
        if os.path.lexists(path):
            result = cheap_ref_command(["--remove", "--force", path])
            if result.returncode or os.path.lexists(path):
                cheap_ref_event("remove_error", path, exit=result.returncode)
                raise RuntimeError("cheap-worktree --remove refused (exit %d): %s" %
                                   (result.returncode, retry_stderr(result.stderr)))
            cheap_ref_event("removed", path)
        try:
            os.rmdir(parent)
        except OSError:
            pass
        os.unlink(marker)
    return path


def make_cheap_ref(top, commit, folder, name, cfg, lock):
    location = cheap_ref_command(["--where"], cfg, lock)
    path = None
    if location.returncode:
        refused = location
    else:
        root = location.stdout.strip()
        if not os.path.isabs(root) or not os.path.isdir(root) or "\n" in root:
            raise ValueError("cheap-worktree --where returned an invalid folder")
        prefix = cheap_ref_prefix(folder)
        path = os.path.join(os.path.realpath(root), prefix, name)
        if os.path.lexists(path):
            raise RuntimeError("unregistered cheap-worktree slot path already exists")
        write_json_atomic(os.path.join(folder, CHEAP_REF_RECORD), {"path": path})
        refused = cheap_ref_command(["--method", "cow", "--deps", "off", top, commit, path], cfg, lock)
        if not refused.returncode:
            if refused.stdout.strip() != path or not os.path.isfile(os.path.join(path, ".git")):
                raise RuntimeError("cheap-worktree returned an unexpected checkout")
            cheap_ref_event("created", path)
            return path
        if refused.returncode in (3, 4):
            # The tool did not acquire this destination. A later sweep must
            # not mistake the competing checkout for ours.
            os.unlink(os.path.join(folder, CHEAP_REF_RECORD))
        else:
            remove_cheap_ref(folder)
    if refused.returncode not in (1, 3, 4, 5, 7, 8):
        raise RuntimeError("cheap-worktree failed (exit %d): %s" %
                           (refused.returncode, retry_stderr(refused.stderr)))
    cheap_ref_event("fallback", path, exit=refused.returncode)
    warn("cheap-worktree refused the --ref checkout (exit %d); using the existing checkout: %s" %
         (refused.returncode, retry_stderr(refused.stderr)))
    return None


def ref_try_slot(top, commit, base, name, limit, min_free, cfg):
    """One pass over the slots: the path of a new work tree in a free slot, or None when no slot is free."""
    for slot in range(limit):
        folder = os.path.join(base, "slot-%d" % slot)
        if not os.path.isdir(folder):
            free = ref_disk_free_gb(base)
            if free is not None and free < min_free:
                continue                     # a new slot folder needs free disk; existing folders are reused
        lock = open(os.path.join(base, "slot-%d.lock" % slot), "a")
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            lock.close()
            continue
        legacy_path = os.path.join(folder, name)
        if os.path.lexists(legacy_path) or os.path.lexists(os.path.join(folder, CHEAP_REF_RECORD)):
            from remote.cr_remote import copy_has_process, process_copy_paths
            if copy_has_process(folder, process_copy_paths([folder])):
                lock.close()
                continue
        try:
            remove_cheap_ref(folder)
            if os.path.lexists(legacy_path):
                say("removing temporary work tree %s left by a process that ended" % legacy_path)
                if not ref_remove_tree(top, legacy_path):
                    lock.close()
                    continue
            os.makedirs(folder, exist_ok=True)
            path = None
            if cfg is not None and sys.platform.startswith("linux") and caller_name(cfg) == AGENT_HOME_HOST:
                path = make_cheap_ref(top, commit, folder, name, cfg, lock)
            cheap = path is not None
            if not cheap:
                path = legacy_path
                made = ref_job_git(top, "-c", "core.hooksPath=/dev/null", "worktree", "add", "--force", "--detach", path, commit,
                              timeout=600, copy_cfg=cfg)
                if made.returncode:
                    ref_remove_tree(top, path)
                    raise RuntimeError((made.stderr or made.stdout).strip()[-300:])
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
            lock.close()
            raise RefJobError(PROOF_NONE_EXIT, "heavy: could not make a work tree of %s: %s" % (commit, error)) from error
        except BaseException:
            lock.close()
            raise
        _REF_JOB["checkout"] = {"top": top, "commit": commit, "path": path, "lock": lock, "cheap_slot": folder if cheap else None}
        say("--ref: running the tree of %s in %s" % (commit[:12], path))
        return path
    return None


def ref_release_checkout():
    """Leave the temporary work tree, remove it and free its slot. Safe to call twice."""
    held = _REF_JOB.pop("checkout", None)
    if not held:
        return
    try:
        os.chdir(_REF_JOB.get("orig_cwd") or held["top"])
    except OSError:
        pass
    try:
        if held.get("cheap_slot"):
            remove_cheap_ref(held["cheap_slot"])
        else:
            ref_remove_tree(held["top"], held["path"])
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        warn("temporary work tree cleanup deferred: %s" % error)
    finally:
        try:
            held["lock"].close()
        except OSError:
            pass


def ref_job_copy_pulls():
    """--pull paths land in the temporary work tree; copy them to the caller's work tree before it is removed."""
    held = _REF_JOB.get("checkout")
    if not held or not _REF_JOB.get("pulls"):
        return
    target_top = _REF_JOB.get("orig_top")
    if not target_top:
        return
    for rel in _REF_JOB["pulls"]:
        source = os.path.join(held["path"], rel)
        target = os.path.join(target_top, rel)
        try:
            if os.path.isdir(source) and not os.path.islink(source):
                shutil.copytree(source, target, symlinks=True, dirs_exist_ok=True)
            elif os.path.isfile(source):
                os.makedirs(os.path.dirname(target) or ".", exist_ok=True)
                shutil.copy2(source, target)
            else:
                continue
            say("--ref: copied pulled %s to %s" % (rel, target))
        except OSError as error:
            warn("--ref: could not copy pulled %s to %s: %s" % (rel, target, error))


def reexec_heavy(argv, env):
    if _INFRA_ATTEMPT.get("pin_notice_sent"):
        context = {}
        with suppress(ValueError):
            context = json.loads(env.get("HEAVY_INFRA_CONTEXT", "{}"))
        env["HEAVY_INFRA_CONTEXT"] = json.dumps(dict(
            context if isinstance(context, dict) else {}, pin_notice_pid=os.getpid()))
    ref_job_before_exec()
    os.execve(sys.executable, argv, env)


def ref_job_before_exec():
    """heavy re-executes itself (code change, outside requeue): leave and remove the temporary work tree first. The
    new process starts from the caller's folder and makes its own."""
    try:
        ref_release_checkout()
    except Exception:
        pass


def proof_path(tree, cmd16, env_class):
    return os.path.join(PROOF_DIR, "%s.%s.%s.json" % (tree, cmd16, env_class))


def proof_format(record, stored=False):
    parts = ["HEAVY-PROOF v1"] + ["%s=%s" % (key, proof_token(record.get(key))) for key in PROOF_KEYS]
    if record.get("remote_ref"):          # --remote-ref lines only; a --ref line is unchanged
        parts.append("inputs=%s" % proof_token(record.get("inputs") or "none"))
    parts.append("stored=%d" % (1 if stored else 0))
    if record.get("verdict") == "none":
        parts.append("reason=%s" % proof_token(record.get("reason") or "unknown"))
    return " ".join(parts)


def proof_env_digest(extra_env):
    return hashlib.sha256(json.dumps(dict(extra_env or {}), sort_keys=True).encode()).hexdigest()


def proof_env_matches(record, extra_env):
    """Stored records keep the -e names and one digest of names and values, not the values."""
    if "extra_env_digest" in record:
        return record["extra_env_digest"] == proof_env_digest(extra_env)
    return (record.get("extra_env") or {}) == dict(extra_env or {})


def proof_redact(record):
    out = dict(record)
    env = out.pop("extra_env", None) or {}
    out.update(extra_env_names=sorted(env), extra_env_digest=proof_env_digest(env))
    return out


def proof_lookup(tree, cmd16, env_class, cwd, extra_env, max_age, now=None, inputs=None, remote_ref=False):
    """A stored pass for the same tree, command, folder, -e values and env class, younger than max_age; else None.
    Also the same --remote-ref inputs digest, and a --remote-ref pass only for a --remote-ref job."""
    try:
        with open(proof_path(tree, cmd16, env_class)) as stream:
            record = json.load(stream)
    except (OSError, ValueError):
        return None
    now = time.time() if now is None else now
    try:
        if (record.get("verdict") != "pass" or record.get("tree") != tree or record.get("cmd") != cmd16
                or record.get("cwd") != cwd
                or not proof_env_matches(record, extra_env)
                or (record.get("inputs") or None) != (inputs or None) or bool(record.get("remote_ref")) != bool(remote_ref)
                or not 0 <= now - float(record.get("t")) < float(max_age)):
            return None
    except (TypeError, ValueError):
        return None
    return record


def proof_store(record):
    """Write the record atomically; the newest run of one tree, command and env class wins (pass or fail)."""
    try:
        os.makedirs(PROOF_DIR, mode=0o700, exist_ok=True)
        path = proof_path(record["tree"], record["cmd"], record["env_class"])
        write_json_atomic(path, proof_redact(record))
        return path
    except (OSError, KeyError, TypeError, ValueError) as error:
        warn("proof record not stored: %s" % error)
        return None


def proof_outcome(rec, code, signum=None):
    """-> the proof fields that come from the job's last record: verdict, exit, where, env, job, run_s, mem_gb,
    reason. pass/fail only when the command itself ran to its end; anything else is none."""
    rec = rec or {}
    host = rec.get("host")
    where = host or "none"
    if outside_host(host):
        env = host + ":" + str(rec.get(lk("env")) or host)
        mem = (rec.get(lk("resources")) or {}).get("memory_peak_gb")
    elif host:
        env = "mini:" + str(host)
        mem = (rec.get("resources") or {}).get("memory_peak_gb")
    else:
        env, mem = "none", None
    run_s = rec.get("duration_s")
    out = {"where": where, "env": env, "job": rec.get("job"), "run_s": int(round(run_s)) if isinstance(run_s, (int, float)) else None,
           "mem_gb": round(float(mem), 2) if isinstance(mem, (int, float)) and not isinstance(mem, bool) else None}
    command_exit = rec.get("command_exit")
    ended = (signum is None and rec.get("command_ended") is True and not rec.get("retrying")
             and isinstance(command_exit, int) and not isinstance(command_exit, bool) and 0 <= command_exit < 128)
    if ended:
        out.update(verdict="pass" if command_exit == 0 else "fail", exit=command_exit, reason=None)
        return out
    if signum is not None:
        reason = "signal_%d" % signum
    elif rec.get("proof_reason"):
        reason = rec["proof_reason"]
    elif code == 124:
        reason = "queue_deadline"
    elif isinstance(command_exit, int) and command_exit >= 128:
        reason = "command_signal_%d" % (command_exit - 128)
    elif rec.get("attempt_class") == "infra" or rec.get("retrying"):
        reason = "infra_%s" % (host or "none")
    elif not host:
        reason = "no_host"
    else:
        reason = "heavy_exit_%s" % code
    out.update(verdict="none", exit=code if isinstance(code, int) else None, reason=reason)
    return out


def ref_job_finish(code, signum=None):
    """Print the proof line (last line of stdout), store pass and fail records, return heavy's exit code."""
    facts = _REF_JOB.get("facts")
    if not _REF_JOB.get("proof") or not facts or not _REF_JOB.get("armed"):
        return code
    outcome = proof_outcome(_REF_JOB.get("last_rec"), code, signum)
    record = dict(facts, **outcome)
    record.update(stored=0, t=time.time(), time=now_iso())
    if outside_host(outcome["where"]):
        record["env_class"] = outcome["where"]
    elif outcome["where"] != "none":
        record["env_class"] = "mini"
    else:
        record["env_class"] = "mini"
    record["line"] = proof_format(record)
    if outcome["verdict"] in ("pass", "fail"):
        path = proof_store(record)
        if path:
            say("proof record %s" % path)
    try:
        sys.stderr.flush()
        sys.stdout.write(record["line"] + "\n")
        sys.stdout.flush()
    except (BrokenPipeError, OSError):
        pass
    return outcome["exit"] if outcome["verdict"] in ("pass", "fail") else PROOF_NONE_EXIT


def ref_job_begin(cmdstr, opts, extra_env, pulls, dry, cfg=None):
    """Check the ref job options, resolve the tree, reuse a stored pass, make the --ref work tree and enter it.
    -> an exit code to end with at once, or None to go on. Raises RefJobError."""
    _REF_JOB.setdefault("orig_cwd", os.getcwd())
    _REF_JOB.update(proof=opts["proof"], pulls=list(pulls), cmdstr=cmdstr)
    if opts["proof"] and opts["local"]:
        raise RefJobError(REF_JOB_USAGE_EXIT, "heavy: --proof runs on a mini or an outside runner; --local is not allowed")
    if opts["ref"] is not None and opts["pull_changed"]:
        raise RefJobError(REF_JOB_USAGE_EXIT, "heavy: --pull-changed is not supported with --ref (the temporary work tree is removed)")
    max_age = PROOF_MAX_AGE_S
    if opts["proof_max_age"] is not None:
        try:
            max_age = float(opts["proof_max_age"])
            if not math.isfinite(max_age) or max_age < 0:
                raise ValueError()
        except ValueError:
            raise RefJobError(REF_JOB_USAGE_EXIT, "heavy: --proof-max-age must be a number of seconds >= 0")
    if not opts["proof"] and opts["ref"] is None:
        return None
    orig = _REF_JOB["orig_cwd"]
    rr = opts.get("remote_ref")
    if rr:                        # the commit's tree from the object store; no work tree is read
        top, commit, tree = rr["top"], rr["commit"], rr["tree"]
    else:
        top, commit, tree = ref_job_resolve(orig, opts["ref"])
    rel = os.path.relpath(os.path.realpath(orig), os.path.realpath(top))
    _REF_JOB["orig_top"] = top
    if opts["ref"] is None and not rr:
        dirty = ref_job_dirty(top)
        if dirty:
            raise RefJobError(REF_JOB_USAGE_EXIT, "heavy: --proof needs a clean work tree or --ref: %d changed or untracked files in %s (first: %s)"
                          % (len(dirty), top, dirty[0].strip()))
    cmd16 = proof_command_hash(cmdstr)
    _REF_JOB["facts"] = {"tree": tree, "commit": commit, "cmd": cmd16, "command": cmdstr, "cwd": rel,
                    "extra_env": dict(extra_env), "ref": opts["ref"], "repo": top}
    if rr:
        _REF_JOB["facts"].update(remote_ref=True, inputs=rr["digest"], input_files=[[e["path"], e["sha256"]] for e in rr["inputs"]])
    if opts["proof"] and not opts["proof_fresh"] and not dry and not node_need.per_host(node_need.declared(
            top, os.path.join(top, rel), None, rr or {"commit": commit}, ref_job_git)):
        stored = proof_lookup(tree, cmd16, "mini", rel, extra_env, max_age,
                           inputs=rr["digest"] if rr else None, remote_ref=bool(rr))
        if stored:
            say("stored proof: %s passed %s ago (job %s); not running (--proof-fresh runs again)"
                % (tree[:12], "%.0fs" % (time.time() - float(stored["t"])), stored.get("job")))
            sys.stdout.write(proof_format(stored, stored=True) + "\n")
            sys.stdout.flush()
            return 0
    if opts["ref"] is not None and not dry:
        path = ref_checkout(top, commit, cfg)
        target = os.path.normpath(os.path.join(path, rel))
        if not os.path.isdir(target):
            raise RefJobError(REF_JOB_USAGE_EXIT, "heavy: --ref: folder %s is not in the tree of %s" % (rel, commit[:12]))
        os.chdir(target)
    return None


def ref_job_usage_exit(message):
    """A ref job usage error found after the proof was armed: no proof line (nothing ran), exit 78."""
    _REF_JOB["armed"] = False
    sys.stderr.write(message + "\n")
    sys.stderr.flush()
    return REF_JOB_USAGE_EXIT


def outside_command_end(rec, end):
    """Record whether the command of an outside run ran to its end. The runner installs first; when that failed the
    command did not start (install time, no command time), so the verdict is none, not fail."""
    rec["command_exit"] = end.exit
    phases = (end.facts or {}).get("phases") or {}
    install_failed = end.exit != 0 and "install_s" in phases and "command_s" not in phases
    rec["command_ended"] = not install_failed
    if install_failed:
        rec["proof_reason"] = lk("install_failed")


# ====================== --remote-ref: a commit's tree on the remote side only ======================
# heavy --remote-ref <40-hex commit> [--input LOCAL=REL]... -- <command>
#   No tree on the laptop: heavy reads only the caller's object store (cat-file, rev-parse, ls-tree, pack-objects).
#   The caller's working files and index are not read; rsync sends no file list. Each --input is read once here.
#   Mini: the Git mirror (ensure, pack, ingest), then a full checkout of the commit into a copy of its own
#   (<repo>-rr-<hash>, no .git). An outside runner: its own mirror checkout; a box with no mirror ends.
#   The remote side computes the tree id of the files that it checked out, before the inputs and the command;
#   heavy compares it with <commit>^{tree} here. Inputs are written into the tree and their SHA-256 is checked on
#   the remote side before the command. Any of these that fails ends with exit 75 and `reason=<reason>`:
#   object_unavailable, mirror_off, pack_too_large, tree_mismatch, input_path, input_mismatch, no_mirror_on_box,
#   submodules_unsupported. A wrong option or input ends with exit 2 before any transfer.
from git_seed_common import (CREDENTIAL_GLOBS, CopySeedConnectTimeout, NeverSyncRefused, RemoteRefRefused, caller_ignore_env,
                             check_seed_reply, delta as seed_delta, fallback_mirror_key, git_copy_env, never_sync_pattern)
RR_USAGE_EXIT = 2
RR_REFUSE_EXIT = 75
RR_MAX_INPUT_BYTES = 16 * 1024 * 1024
RR_MAX_TOTAL_BYTES = 64 * 1024 * 1024
RR_MAX_INPUTS = 32
RR_STAMP_ENV = "HEAVY_REMOTE_REF_INPUTS"      # commit:digest of the first attempt; a re-executed heavy must match it
RR_REFUSED_RX = re.compile(r"HEAVY-REMOTE-REF-REFUSED reason=([a-z_]{1,40})")
_RR = {}                                      # this process: the prepared --remote-ref job (commit, tree, inputs)
_RR_READ = {}                                 # (local path, rel) -> bytes: an input is read once in this process


class RRUsage(Exception):
    """A --remote-ref option or input that is wrong: exit 2 before any transfer."""


def rr_parse_input(spec):
    """'LOCAL=REL' -> (LOCAL, REL). The split is at the last '=' (a path in the tree with '=' is not supported)."""
    if not isinstance(spec, str) or "=" not in spec:
        raise RRUsage("heavy: --input needs LOCAL=REL (a local file and a path in the tree), not %r" % spec)
    local, rel = spec.rsplit("=", 1)
    if not local or not rel:
        raise RRUsage("heavy: --input needs LOCAL=REL (a local file and a path in the tree), not %r" % spec)
    return local, rel


def rr_rel_problem(rel):
    """Why REL cannot be the destination of an input, or None. A destination is a plain relative path in the tree."""
    if not rel:
        return "the destination is empty"
    if any(c in rel for c in "\0\n\r"):
        return "the destination has a control character"
    if rel.startswith("/"):
        return "the destination must be relative to the tree, not absolute"
    parts = rel.split("/")
    if ".." in parts:
        return "the destination must not contain '..'"
    if any(part in ("", ".") for part in parts):
        return "the destination must be a plain path (no '.', no empty part, no '/' at the end)"
    if ".git" in parts:
        return "the destination must not be under .git"
    if parts[0] == ".heavy":
        return "the destination must not be under .heavy (heavy's own folder in the copy)"
    return None


def rr_check_destinations(rels):
    """Problems of the set of destinations: count, duplicates (also when they differ only in case: the minis' disks do
    not see a difference) and one destination inside another."""
    problems = []
    if len(rels) > RR_MAX_INPUTS:
        problems.append("%d inputs; the limit is %d" % (len(rels), RR_MAX_INPUTS))
    seen = {}
    for rel in rels:
        key = rel.lower()
        if key in seen:
            problems.append("two inputs have the destination %s%s" % (rel, "" if seen[key] == rel else " (and %s)" % seen[key]))
        seen.setdefault(key, rel)
    lowered = set(seen)
    for rel in sorted(set(rels)):
        parts = rel.lower().split("/")
        for i in range(1, len(parts)):
            if "/".join(parts[:i]) in lowered:
                problems.append("the destination %s is inside the destination %s" % (rel, "/".join(rel.split("/")[:i])))
                break
    return problems


def rr_read_inputs(pairs, max_each=None, max_total=None):
    """[(local, rel)] -> [{"path", "local" (absolute), "size", "sha256", "data"}]. Each file is read once (cached for the
    process). RRUsage for a missing, unreadable or too large file and when the sum is over the limit."""
    max_each = RR_MAX_INPUT_BYTES if max_each is None else max_each
    max_total = RR_MAX_TOTAL_BYTES if max_total is None else max_total
    out, total = [], 0
    for local, rel in pairs:
        key = (os.path.realpath(local), rel)
        data = _RR_READ.get(key)
        if data is None:
            try:
                with open(local, "rb") as stream:
                    st = os.fstat(stream.fileno())
                    if not stat.S_ISREG(st.st_mode):
                        raise RRUsage("heavy: --input %s: not a regular file" % local)
                    if st.st_size > max_each:
                        raise RRUsage("heavy: --input %s: %d bytes; the limit is %d bytes for each file" % (local, st.st_size, max_each))
                    data = stream.read(max_each + 1)
            except FileNotFoundError:
                raise RRUsage("heavy: --input %s: no such file" % local)
            except IsADirectoryError:
                raise RRUsage("heavy: --input %s: not a regular file" % local)
            except OSError as error:
                raise RRUsage("heavy: --input %s: cannot read it (%s)" % (local, error.strerror or type(error).__name__))
            if len(data) > max_each:
                raise RRUsage("heavy: --input %s: over %d bytes; the limit is %d bytes for each file" % (local, max_each, max_each))
            _RR_READ[key] = data
        total += len(data)
        if total > max_total:
            raise RRUsage("heavy: --input: the inputs have more than %d bytes in sum (the limit)" % max_total)
        out.append({"path": rel, "local": os.path.abspath(local), "size": len(data), "sha256": hashlib.sha256(data).hexdigest(), "data": data})
    return out


def rr_inputs_digest(entries):
    """The proof field inputs=: SHA-256 of the lines "<path> <sha256>\\n", sorted by path. None for no inputs."""
    if not entries:
        return None
    lines = "".join("%s %s\n" % (e["path"], e["sha256"]) for e in sorted(entries, key=lambda e: e["path"]))
    return hashlib.sha256(lines.encode("utf-8", "surrogateescape")).hexdigest()


def rr_parse_ls_tree(raw):
    """`git ls-tree -z <commit> -- <paths>` output -> {path: type} (blob, tree, commit). A blob with mode 120000
    is a link: its type is "link"."""
    out = {}
    for entry in (raw or b"").split(b"\0"):
        if not entry or b"\t" not in entry:
            continue
        meta, name = entry.split(b"\t", 1)
        mode, kind = meta.decode("ascii", "replace").split(" ")[:2]
        out[name.decode("utf-8", "surrogateescape")] = "link" if mode == "120000" else kind
    return out


def rr_tree_problems(found, rels, rel_cwd):
    """Problems of the destinations against the commit's tree. found: rr_parse_ls_tree of the destinations, their
    parent folders and rel_cwd."""
    problems = []
    for rel in rels:
        if rel in found:
            problems.append("the destination %s exists in the commit's tree (an input must not replace a file of the commit)" % rel)
            continue
        parts = rel.split("/")
        for i in range(1, len(parts)):
            parent = "/".join(parts[:i])
            if found.get(parent) not in (None, "tree"):
                problems.append("the destination %s is under %s, which is a %s in the commit's tree" % (
                    rel, parent, {"link": "symbolic link", "commit": "submodule"}.get(found[parent], "file")))
                break
    if rel_cwd not in (".", "") and found.get(rel_cwd) != "tree":
        problems.append("the current folder %s is not a folder in the commit's tree" % rel_cwd)
    return problems


def rr_rel_cwd(cwd, top):
    return os.path.relpath(os.path.realpath(cwd), os.path.realpath(top))


def rr_prepare(cwd, commit, specs):
    """laptop side of --remote-ref, before any transfer. -> the job dict (also kept in _RR).
    RRUsage (exit 2) or RemoteRefRefused (exit 75, object_unavailable or input_mismatch)."""
    if not isinstance(commit, str) or not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise RRUsage("heavy: --remote-ref needs a full commit id (40 lowercase hex characters), not %r" % commit)
    top = git_root(cwd)
    if not top:
        raise RRUsage("heavy: --remote-ref needs a Git repository; %s is not in one" % cwd)
    pairs = [rr_parse_input(spec) for spec in specs]
    problems = [("%s: %s" % (rel, rr_rel_problem(rel))) for _, rel in pairs if rr_rel_problem(rel)]
    problems += rr_check_destinations([rel for _, rel in pairs])
    if problems:
        raise RRUsage("heavy: --input: " + "; ".join(problems))
    if ref_job_git(top, "cat-file", "-e", commit + "^{commit}").returncode != 0:
        raise RemoteRefRefused("object_unavailable", "commit %s is not in the object store of %s" % (commit, top))
    found = ref_job_git(top, "rev-parse", "--verify", "--quiet", commit + "^{tree}")
    tree = found.stdout.strip()
    if found.returncode != 0 or not re.fullmatch(r"[0-9a-f]{40}", tree):
        raise RemoteRefRefused("object_unavailable", "cannot read the tree of %s in %s" % (commit, top))
    rel_cwd = rr_rel_cwd(cwd, top)
    rels = [rel for _, rel in pairs]
    asked = sorted({"/".join(rel.split("/")[:i]) for rel in rels for i in range(1, len(rel.split("/")) + 1)}
                   | ({rel_cwd} if rel_cwd not in (".", "") else set()))
    found_paths = {}
    if asked:
        env = dict(os.environ, GIT_OPTIONAL_LOCKS="0")
        listed = subprocess.run(["git", "-C", top, "ls-tree", "-z", "--full-tree", commit, "--"] + asked,
                                capture_output=True, env=env, timeout=120)
        if listed.returncode != 0:
            raise RemoteRefRefused("object_unavailable", "git ls-tree %s failed: %s" % (commit[:12], listed.stderr.decode("utf-8", "replace").strip()[-200:]))
        found_paths = rr_parse_ls_tree(listed.stdout)
    problems = rr_tree_problems(found_paths, rels, rel_cwd)
    if problems:
        raise RRUsage("heavy: --remote-ref: " + "; ".join(problems))
    inputs = rr_read_inputs(pairs)
    digest = rr_inputs_digest(inputs)
    # the facts that heavy needs about the tree without a checkout: package.json folders, LFS, all from the commit
    env = dict(os.environ, GIT_OPTIONAL_LOCKS="0")
    names = subprocess.run(["git", "-C", top, "ls-tree", "-r", "-z", "--name-only", "--full-tree", commit],
                           capture_output=True, env=env, timeout=300)
    if names.returncode != 0:
        raise RemoteRefRefused("object_unavailable", "git ls-tree -r %s failed" % commit[:12])
    package_dirs = {os.path.dirname(p) or "." for p in (x.decode("utf-8", "surrogateescape") for x in names.stdout.split(b"\0") if x)
                    if os.path.basename(p) == "package.json"}
    attributes = subprocess.run(["git", "-C", top, "cat-file", "-p", commit + ":.gitattributes"], capture_output=True, env=env, timeout=60)
    stamp = "%s:%s" % (commit, digest or "none")
    prior = os.environ.get(RR_STAMP_ENV)
    if prior and prior != stamp and (os.environ.get("HEAVY_REEXEC_COUNT") or os.environ.get(outside_env("REQUEUE")) == "1"):
        raise RemoteRefRefused("input_mismatch", "an input file changed on this machine between two attempts of the job")
    os.environ[RR_STAMP_ENV] = stamp
    _RR.clear()
    _RR.update(commit=commit, tree=tree, top=top, rel_cwd=rel_cwd, inputs=inputs, digest=digest, package_dirs=package_dirs,
               lfs=attributes.returncode == 0 and b"filter=lfs" in attributes.stdout)
    return _RR


def rr_header(rr):
    """The runner's view of the job (no file data): commit, tree and the inputs to check before the command."""
    return {"commit": rr["commit"], "tree": rr["tree"], "inputs": [{"path": e["path"], "sha256": e["sha256"]} for e in rr["inputs"]]}


def rr_env(env, rr):
    """The job's environment gets HEAVY_TREE and HEAVY_COMMIT (mini and outside runner); a caller's own value loses."""
    out = dict(env or {})
    out.update(HEAVY_TREE=rr["tree"], HEAVY_COMMIT=rr["commit"])
    return out


def rr_wt_name(root):
    """A copy of its own for --remote-ref jobs: a normal copy of the same work tree has the caller's delta and a
    `.git`; this one only ever holds checkouts of commits (and its node_modules stays warm between them)."""
    name = re.sub(r"[^A-Za-z0-9._-]", "_", os.path.basename(root.rstrip("/")) or "root")
    return "%s-rr-%s" % (name, hashlib.sha1((root + "\0remote-ref").encode()).hexdigest()[:10])


def rr_refusal_reason(text):
    """The reason of the last HEAVY-REMOTE-REF-REFUSED line in the runner's output, or None."""
    found = RR_REFUSED_RX.findall(text or "")
    return found[-1] if found else None


def rr_refuse(rec, refusal, host=None, *, option="--remote-ref"):
    """End the job before execution, with a reason and an exit-75 receipt."""
    message = "heavy: %s: reason=%s: %s" % (option, refusal.reason, refusal.detail or "refused")
    try:
        sys.stderr.write(message + "\n")
        sys.stderr.flush()
    except (BrokenPipeError, OSError):
        pass
    rec.update(host=host, exit=RR_REFUSE_EXIT, warning=message[:500], command_ended=False, proof_reason=refusal.reason,
               remote_ref_reason=refusal.reason)
    log_job(rec)
    return RR_REFUSE_EXIT


def retry_git_bases(rec, cfg, host, refusal):
    """Give a pre-execution Git comparison refusal one other host by default."""
    rec.update(command_ended=False, git_base_refusal=refusal.detail, proof_reason=refusal.reason)
    _INFRA_ATTEMPT["limit"] = max(1, _INFRA_ATTEMPT["limit"])
    retry_attempt(rec, cfg, host, "--git-base: " + refusal.detail, started=False)
    return rr_refuse(rec, refusal, host, option="--git-base")


def reject_copy_in(rec, cfg, host, refusal, git_bases):
    if git_bases and refusal.reason == "git_base_unavailable":
        return retry_git_bases(rec, cfg, host, refusal)
    if isinstance(refusal, NeverSyncRefused):
        return rr_refuse(rec, refusal, host, option="--git-base" if git_bases else "Git copy")
    option = "--git-state" if refusal.reason == "git_state_unavailable" else "--remote-ref"
    return rr_refuse(rec, refusal, host, option=option)


def narrow_classes(classes, machines):
    """Keep only actual class entries when narrowing to eligible hosts."""
    return {name: dict(value, prefer=list(dict.fromkeys(
        [host for host in value.get("prefer", []) if host in machines] + list(machines))))
            for name, value in classes.items() if isinstance(value, dict)}


def cmd_seed_marker(argv):
    """heavy seed-marker DIR --worktree WT [--commit SHA]: write DIR/.heavy-seed.json, signed for DIR."""
    import argparse
    from git_seed_common import write_seed_marker
    parser = argparse.ArgumentParser(prog="heavy seed-marker")
    parser.add_argument("folder")
    parser.add_argument("--worktree", required=True)
    parser.add_argument("--commit")
    options = parser.parse_args(argv)
    try:
        write_seed_marker(options.folder, options.worktree, options.commit)
    except (OSError, ValueError) as error:
        sys.stderr.write("heavy seed-marker: %s\n" % error)
        return 2
    return 0


def finish_failed_placement(rec, why, registration):
    if not gate_paths.finish_failed_reservation(why, rec, registration):
        previous = _INFRA_ATTEMPT.get("last_failure")
        if not previous:
            return None
        rec = dict(previous, retrying=False, warning=why)
        if detail := rec.get("git_base_refusal"):
            return rr_refuse(rec, RemoteRefRefused("git_base_unavailable", detail), rec["host"], option="--git-base")
    log_job(rec)
    warn(why)
    return 98


def _main():
    global QUIET, VERBOSE
    gate = gate_admission.GateOptions(time.time())
    prog = globals().get("_CLI_ALIAS") or os.path.basename(sys.argv[0])
    args, removed_env, removed = outside_job.removed_options(sys.argv[1:], os.environ, agent_inplace.VALUED)
    if removed:
        sys.argv[1:] = args                              # a re-exec and the in-place path read sys.argv
        for name in removed_env:
            del os.environ[name]
        sys.stderr.write(outside_job.REMOVED_NOTICE % ", ".join(removed) + "\n")
    if args[:1] == ["long-report"]:                     # the day's long jobs per project
        return cmd_long_report(args[1:])
    if args[:1] == ["config-check"]:                    # check a routing.json before it is installed
        return cmd_config_check(args[1:])
    if args[:2] in (["config", "show"], ["config", "sources"]):   # the effective routing config, one leaf per line
        import config_show
        return config_show.main(sys.modules[__name__], args[1:])
    if args[:1] == ["seed-marker"]:
        return cmd_seed_marker(args[1:])
    if not args or args[0] in ("-h", "--help", "help"):
        print(__doc__ if args[1:2] == ["all"] else quick_help())
        return 0
    cfg = load_cfg()
    refresh_copy_hygiene(cfg)
    refresh_seed_marker_policy(cfg)
    try:                                                 # history_tail_mb: newest MB of jobs.log / jobs-timing.log read per call (0 = all)
        import placement as _placement
        _placement.HISTORY_TAIL_BYTES = int(float(cfg.get("history_tail_mb", 32)) * 1048576) or None
    except (TypeError, ValueError):
        pass
    if args[:1] == ["--runner-inventory"]:
        import runner_inventory
        return runner_inventory.main(sys.modules[__name__], cfg, args[1:])
    if args[:1] == ["gate-capacity"]:
        import gate_capacity
        return gate_capacity.main(sys.modules[__name__], cfg, args[1:])
    if args[:1] == ["status"]:
        return cmd_status(cfg)
    if args[:1] == ["log"]:
        return cmd_log(int(args[1]) if len(args) > 1 else 20)
    if args[:1] == ["mirrors"]:                          # pre-fill the minis' Git mirrors
        return cmd_mirrors(cfg, args[1:])
    if args[:1] == ["__grant-hold"] and len(args) == 2:  # the holder of a `where --hold` grant (internal)
        return cmd_grant_hold(args[1])
    if args[:1] == ["__pro-gc"]:                         # Pro job copies (internal)
        return cmd_pro_gc(cfg)
    if args[:1] == ["__pro-warm"] and len(args) >= 4:
        return cmd_pro_warm(cfg, args[1], args[2], json.loads(args[3]))
    dry = False
    if args[:1] == ["where"]:
        dry, args = True, args[1:]

    forced_host = forced_class = declared_kind = declared_task = None
    deadline_flags = {"COMPUTE_QUEUE_DEADLINE_S"} if "COMPUTE_QUEUE_DEADLINE_S" in os.environ else set()
    retry_arg = os.environ.get("COMPUTE_RETRY_INFRA")
    strict_host = os.environ.get("COMPUTE_STRICT_HOST") == "1"
    os_filter = (os.environ.get("COMPUTE_OS") or "").strip().lower() or None     # --os darwin|linux
    local = install_all = no_install = pull_changed = explicit_suite = probe_run = False
    services, pulls, extra_env, declared_requirements = [], [], {}, set()
    lane_from_cli = False
    ref = proof_max_age = None
    proof = proof_fresh = False
    remote_ref, input_specs = None, []              # --remote-ref COMMIT [--input LOCAL=REL]...
    git_state_requested = False
    git_base_names = []
    hold_s = grant_token = None
    avoid_hosts = {x.strip() for name in ("COMPUTE_AVOID_HOSTS", "COMPUTE_AVOID_HOST")
                   for x in (os.environ.get(name) or "").split(",") if x.strip()}
    placement_flags = {key for key, present in
                       (("COMPUTE_STRICT_HOST", strict_host), ("COMPUTE_AVOID_HOSTS", bool(avoid_hosts)))
                       if present}
    darwin_flags = {"COMPUTE_OS=darwin"} if os_filter == "darwin" else set()
    if prog in ("pw", "browser"):
        forced_class = "browser"
    while args and args[0].startswith("-"):
        a = args.pop(0)
        if a == "--":
            break
        elif a == "--host":
            forced_host = args.pop(0)
            placement_flags.add(a)
        elif a == "--strict-host":
            strict_host = True
            placement_flags.add(a)
        elif a == "--avoid-host":
            avoid_hosts.add(args.pop(0).strip())
            placement_flags.add(a)
        elif a == "--os":
            os_filter = args.pop(0).strip().lower()
            if os_filter == "darwin":
                darwin_flags.add("--os darwin")
        elif a == "--queue-deadline":
            args.pop(0)
            deadline_flags.add(a)
        elif a == "--retry-infra": retry_arg = args.pop(0)
        elif a == "--class": forced_class = args.pop(0)
        elif a == "--kind": declared_kind = args.pop(0)
        elif a == "--task": declared_task = args.pop(0)
        elif a in ("--needs", "--requires"):
            declared_requirements.update(x.strip() for x in args.pop(0).split(",") if x.strip())
        elif a == "--suite": explicit_suite = True
        elif a == "--hold": hold_s = args.pop(0)              # `heavy where --hold S` reserves the place
        elif a == "--grant": grant_token = args.pop(0)        # redeem a `where --hold` grant
        elif a == "--probe-run": probe_run = True
        elif a == "--ref": ref = args.pop(0)
        elif a == "--git-state": git_state_requested = True
        elif a == "--git-base":
            if not args:
                return ref_job_usage_exit("--git-base needs an origin tracking ref")
            git_base_names.append(args.pop(0))
            git_state_requested = True
        elif a == "--remote-ref": remote_ref = args.pop(0)
        elif a == "--input": input_specs.append(args.pop(0))
        elif a == "--lane":
            os.environ["COMPUTE_LANE"] = args.pop(0)
            lane_from_cli = bool(os.environ["COMPUTE_LANE"].strip())
        elif a == "--long": os.environ["COMPUTE_LONG"] = args.pop(0)      # reason for a long job
        elif a == "--proof": proof = True
        elif a == "--proof-max-age": proof_max_age = args.pop(0)
        elif a == "--proof-fresh": proof_fresh = True
        elif a == "--local": local = True
        elif a == "--install-all": install_all = True
        elif a == "--pull-changed": pull_changed = True
        elif a == "--no-install": no_install = True
        elif a == "--services": services += [s for s in args.pop(0).split(",") if s]
        elif a == "--pull": pulls.append(args.pop(0))
        elif a == "-e":
            k, v = args.pop(0).split("=", 1); extra_env[k] = v
        elif a in ("-q", "--quiet"): QUIET = True
        elif a in ("-v", "--verbose"): VERBOSE = True
        elif not gate.parse(a, args):
            raise SystemExit("[heavy] unknown option %s (see heavy help all)" % a)
    # HEAVY_PROBE_RUN=1 is --probe-run for a probe that starts heavy through another tool
    probe_run = probe_run or os.environ.get("HEAVY_PROBE_RUN") == "1"
    _INFRA_ATTEMPT["single_attempt"] = single_attempt = gate.single_attempt
    gate.validate(local or forced_host == LOCAL_HOST or grant_token or hold_s)
    fleet_gate = gate.fleet_only
    nested_parent = os.environ.get(nested_heavy.NESTED_PARENT_ENV)
    archive_job = not nested_parent and remote_ref is None and ref is None and bundle_archive(cfg, os.getcwd(), args)
    has_lane = bool(str(os.environ.get("COMPUTE_LANE") or "").strip())
    caller_worker = worker_identity(os.environ)
    on_agent_host = sys.platform.startswith("linux") and caller_name(cfg) == AGENT_HOME_HOST
    audit_placement = bool(placement_flags or darwin_flags)
    land_lane = land_tool_lane(cfg) if not has_lane or audit_placement or caller_worker or on_agent_host else None
    if land_lane and not has_lane:
        os.environ["COMPUTE_LANE"] = land_lane[0]
        say("queue lane %s: a step of the land tool (%s)" % land_lane)
    if archive_job:
        os.environ["COMPUTE_LANE"] = "release"
        os_filter = os_filter or "darwin"
    if local and caller_name(cfg) == AGENT_HOME_HOST and (
            job_queue_lane({}) == "release" or is_release(declared_kind, os.environ)):
        raise SystemExit("[heavy] the release lane cannot run locally on %s" % AGENT_HOME_HOST)
    if not args:
        print(quick_help())
        return 2
    if forced_host == AGENT_HOME_HOST and strict_host and not caller_worker:
        # A strict pin asks for a job on that host. The agents' home host takes no jobs, and only an agent's own
        # work runs there in place, so a service or a probe that pins it must not become an in-place run.
        sys.stderr.write("[heavy] refused: a strict pin to %s from a caller that is not an agent; %s runs only agent "
                         "work in place and takes no jobs\n" % (AGENT_HOME_HOST, AGENT_HOME_HOST))
        return PIN_RULE_EXIT
    placement_caller = None
    gate_env = dict(os.environ, **extra_env)
    explicit_gate_marker = any(gate_env.get(key) for key in PRIORITY_MARKERS)
    release_placement = job_queue_lane({}) == "release" or is_release(declared_kind, gate_env)
    if audit_placement:
        placement_caller = caller_placement_source(
            cfg, declared_task, land_lane, caller_worker, release_placement)
        if (placement_caller == "agent" and on_agent_host and forced_host in (cfg.get("machines") or {})
                and forced_host != AGENT_HOME_HOST and job_queue_lane({}) == "work"
                and not (single_attempt or fleet_gate or explicit_gate_marker or gate_repo(gate_env)
                         or is_preland(declared_kind, declared_task, gate_env))):
            placement_caller = None     # an explicit fleet host submits the agent's own work to the queue
        if placement_caller:
            # Rule R030 ignores host pins. A host exclusion is kept in every lane.
            host_pin_notice("the router places agent and land-tool work (rule R030); to exclude a host use --avoid-host",
                            pin_given=forced_host is not None or strict_host)
            forced_host, strict_host = None, False
    if forced_host == AGENT_HOME_HOST:
        placement_caller = placement_caller or "caller"
        host_pin_notice("the agents' home host runs agent work in place and takes no jobs",
                        pin_given=forced_host is not None)
        forced_host, strict_host = None, False
    if hold_s is not None and not dry:
        raise SystemExit("[heavy] --hold belongs to `heavy where`; run the job with --grant TOKEN")
    if _INFRA_ATTEMPT.get("slow_host_retried"):
        os_filter, forced_host, strict_host, grant_token = "darwin", None, False, None
    if _INFRA_ATTEMPT.get("ssh_retry"):
        forced_host, strict_host, grant_token = None, False, None
    if grant_token and not dry:
        granted = grant_redeem(grant_token)
        if granted and granted.get("host") == AGENT_HOME_HOST:
            placement_caller = placement_caller or "caller"
            placement_flags.add("--grant")
        elif granted:
            forced_host, strict_host = granted["host"], True
    rr = None
    if git_state_requested:
        if ref is None and remote_ref is None:
            sys.stderr.write("heavy: %s needs --ref or --remote-ref\n" % ("--git-base" if git_base_names else "--git-state"))
            return RR_USAGE_EXIT
        extra_env["HEAVY_GIT_STATE"] = "explicit-commit-v1"
    git_bases = {}
    comparison_head = None
    caller_root = project_git_base = None
    # A probe checks a host on a pinned checkout. The project base moves on, so its snapshot pack grows without bound.
    linux_without_git = (os_filter == "linux" and not git_state_requested
                         and extra_env.get("COMPUTE_GIT_SYNC", os.environ.get("COMPUTE_GIT_SYNC")) != "1")
    if not local and not probe_run and not git_base_names and remote_ref is None and not linux_without_git:
        caller_root = git_root(os.getcwd())
        project_git_base = project_git.default_git_base(caller_root)
    if git_base_names or project_git_base:
        if local:
            return ref_job_usage_exit("--git-base needs a managed job copy")
        caller_root = caller_root or git_root(os.getcwd())
        if not caller_root:
            return ref_job_usage_exit("--git-base needs a Git worktree")
        try:
            git_bases, comparison_head = ref_job_comparisons(
                caller_root, git_base_names or [project_git_base],
                fetch_missing=bool(project_git_base), include_head=ref is None and remote_ref is None)
        except (RefJobError, ValueError, OSError, subprocess.SubprocessError) as error:
            if not project_git_base:
                return ref_job_usage_exit(str(error))
            sys.stderr.write("heavy: derived Git base unavailable: refs/remotes/%s; continuing without the comparison ref\n"
                             % project_git_base)
    if git_bases:
        cfg = dict(cfg, local_fallback=False)
        _GATE_JOB["git_bases"] = git_bases
        extra_env["HEAVY_GIT_BASE_IDENTITY"] = hashlib.sha256(json.dumps(git_bases, sort_keys=True).encode()).hexdigest()
    legacy_git_identity = extra_env.get("HEAVY_GIT_STATE")
    refresh_git_identity(cfg, extra_env, legacy_git_identity)
    if input_specs and remote_ref is None:
        sys.stderr.write("heavy: --input needs --remote-ref\n")
        return RR_USAGE_EXIT
    if remote_ref is not None:
        # Checked before any routing or transfer; --ref makes a tree on this machine
        bad = [name for name, on in (("--ref", ref is not None), ("--local", local), ("--pull-changed", pull_changed),
                                     ("--host " + LOCAL_HOST, forced_host == LOCAL_HOST)) if on]
        if bad:
            sys.stderr.write("heavy: --remote-ref cannot be combined with %s\n" % ", ".join(bad))
            return RR_USAGE_EXIT
        try:
            rr = rr_prepare(os.getcwd(), remote_ref, input_specs)
        except RRUsage as error:
            sys.stderr.write(str(error) + "\n")
            return RR_USAGE_EXIT
        except RemoteRefRefused as refusal:
            sys.stderr.write("heavy: --remote-ref: reason=%s: %s\n" % (refusal.reason, refusal.detail))
            return RR_REFUSE_EXIT
        say("--remote-ref: commit %s, tree %s, %d input(s)%s" % (rr["commit"][:12], rr["tree"][:12], len(rr["inputs"]),
                                                              " (inputs %s)" % rr["digest"][:12] if rr["digest"] else ""))
    if land_dry_policy.builder_matches(declared_task):
        os.environ['COMPUTE_LANE'] = 'work'
    try:
        os_filter = land_dry_policy.constraints(declared_task, cfg,
                        str(os.environ.get("COMPUTE_LANE") or "").strip().lower(), os_filter, local)
    except ValueError as error:
        raise SystemExit("[heavy] " + str(error))
    if land_dry_policy.matches({'task': declared_task}, cfg):
        os.environ['COMPUTE_LANE'] = 'work'
    lane_problem = queue_lane_problem(os.environ.get("COMPUTE_LANE"), extra_env)
    if lane_problem:
        raise SystemExit("[heavy] " + lane_problem)
    unknown_requirements = declared_requirements - CAPABILITY_REQUIREMENTS
    if unknown_requirements:
        raise SystemExit("[heavy] unknown requirements: " + ", ".join(sorted(unknown_requirements)))
    if os_filter is not None and os_filter not in HOST_PLATFORMS:
        raise SystemExit("[heavy] --os / COMPUTE_OS must be darwin or linux")
    ego_lite = "headed-session" in declared_requirements
    if gui_need := next((name for name in ("gui_session", "headed-session") if name in declared_requirements), None):
        if local or os_filter == "linux":
            raise SystemExit("[heavy] %s requires a managed Mac host" % gui_need)
        missing = ("no configured gui_session probe" if gui_need == "gui_session" and gui_need not in capability_probes(cfg) else configured_requirement_failure(cfg, "darwin", "headed-session" if ego_lite else None))
        if missing:
            raise SystemExit("[heavy] " + missing)
        os_filter = "darwin"
        cfg = dict(cfg, local_fallback=False)
    if strict_host and not forced_host:
        raise SystemExit("[heavy] --strict-host requires --host")
    if strict_host and local:
        raise SystemExit("[heavy] --strict-host cannot be combined with --local")
    if any(os.path.isabs(path) or ".." in path.split("/") for path in pulls):
        raise SystemExit("[heavy] --pull paths must stay inside the worktree")
    shell = len(args) == 1 and any(c in args[0] for c in " ;&|<>$*`()")
    cmdstr = args[0] if shell else " ".join(shlex.quote(a) for a in args)
    cls = forced_class or classify(cmdstr + " " + os.path.relpath(os.getcwd(), git_root(os.getcwd()) or os.getcwd()), cfg)
    if not forced_class and cls != "browser" and classify_by_script(cmdstr, os.getcwd()) == "browser":
        cls = "browser"
    pro_forced = forced_host == LOCAL_HOST                    # `--host pro` = Pro copy only (smoke tests)
    if pro_refused(cfg, extra_env):
        # rule R012: callers never pick a host; the note names no switch, and a caller whose Pro is
        # off (a Linux caller) prints nothing
        if (cfg.get("local_lane") or {}).get("enabled", True):
            print("[heavy] pro: not used for this job", flush=True)
        cfg["local_fallback"] = False
        local = False
        if pro_forced:
            forced_host, pro_forced, strict_host = None, False, False
    ref_job_opts = dict(ref=ref, proof=proof, proof_fresh=proof_fresh,
                   proof_max_age=proof_max_age, local=local, forced_host=forced_host or pro_forced, strict_host=strict_host,
                   services=bool(services), install_all=install_all, pull_changed=pull_changed, remote_ref=rr)
    if ref is not None or proof or proof_fresh or proof_max_age is not None:
        try:
            early = ref_job_begin(cmdstr, ref_job_opts, extra_env, pulls, dry, cfg)
        except RefJobError as error:
            sys.stderr.write(str(error) + "\n")
            return error.code
        if early is not None:
            return early
    if pro_forced:
        forced_host = None

    cwd = os.getcwd()
    root = None if archive_job else git_root(cwd)
    snapshot = None if rr else snapshot_root(cwd, root)      # a snapshot folder inside another repo is its own root
    if snapshot:
        root = None
    is_git = root is not None
    root = root or snapshot or cwd
    try:
        os_filter = command_platform(root, cmdstr, cfg, os_filter)
    except ValueError as error:
        raise SystemExit("[heavy] " + str(error))
    _GATE_JOB["git_source_known"] = bool(is_git or seed_marker(root) or rr)
    rel_cwd = os.path.relpath(cwd, root)
    try:
        commit_request = None if dry else commit_git_request(cfg, root, rr, _REF_JOB.get("facts"))
    except RuntimeError as error:
        sys.stderr.write("heavy: commit Git state refused before placement: %s\n" % error)
        return RR_REFUSE_EXIT
    job_id = "%s-%04x" % (datetime.datetime.now().strftime("%Y%m%d%H%M%S"), random.randint(0, 0xffff))
    attempt_receipt(job_id, dry=dry)
    ignored = deadline_flags | ((placement_flags - EXCLUSION_FLAGS) if placement_caller else set())
    kept_exclusions = (placement_flags & EXCLUSION_FLAGS) if placement_caller else set()
    if routing_env_ignored():
        ignored.add("COMPUTE_ROUTING_CONFIG")
    if ignored or kept_exclusions or (placement_caller and darwin_flags):
        caller = placement_caller or caller_placement_source(cfg, declared_task, land_lane, worker_identity(os.environ),
                                                              release_placement) or ("release" if release_placement else "caller")
        log_caller_placement(job_id, caller, declared_task, job_repo_key(root),
                             ignored, (darwin_flags if placement_caller else set()) | kept_exclusions, dry)
    if _INFRA_ATTEMPT["root_job"] is None:
        _INFRA_ATTEMPT["root_job"] = job_id
    try:
        resource_kind = infer_kind(cmdstr, "test" if declared_kind in ("gate", "preland", "release", "hotfix") else declared_kind, services=bool(services),
                                   browser=cls == "browser", forced_class=forced_class)
    except ValueError as error:
        raise SystemExit("[heavy] " + str(error))
    if "browser" in declared_requirements:
        resource_kind = "browser"
    gate_admission.set_retry_limit(_INFRA_ATTEMPT, retry_arg, resource_kind, declared_kind)
    if (forced_host or pro_forced) and resource_kind != "browser" and not (forced_host and strict_host and cls == "compute"):
        raise SystemExit("[heavy] --host requires a browser job or a strict compute mini pin")
    if resource_kind == "browser":
        cls = "browser"
    task = declared_task or "%s:%s" % (root, rel_cwd)
    hotfix = is_hotfix(declared_kind, dict(os.environ, **extra_env))
    gate_env = dict(os.environ, **extra_env)
    local_agent_ci = is_local_agent_ci(cwd, args, dry)
    nonlanding_probe = is_local_agent_maintenance(cwd, args)
    if nonlanding_probe:
        os.environ['COMPUTE_LANE'] = 'work'
    preland = (is_preland(declared_kind, task, gate_env) or explicit_gate_marker
               or local_agent_ci or is_project_router_gate(root, cls))
    requested_lane = str(os.environ.get("COMPUTE_LANE") or "").strip().lower()
    preland = preland or requested_lane == "revert"
    if ((requested_lane == "gate" or not preland) and not hotfix and not is_release(declared_kind, gate_env)
            and agent_gate_is_work(caller_worker, requested_lane, declared_kind, task, land_lane,
                                   explicit_gate_marker, local_agent_ci, lane_from_cli=lane_from_cli)):
        os.environ["COMPUTE_LANE"] = "work"
        preland = False
        say("an agent job without a gate marker runs in the work lane")
    release = is_release(declared_kind, dict(os.environ, **extra_env))
    named_lane = str(os.environ.get("COMPUTE_LANE") or "").strip().lower()
    if agent_batch_is_work(caller_worker, named_lane, declared_task, root, rr, land_lane, gate_env, cfg):
        os.environ["COMPUTE_LANE"] = named_lane = "work"
        say("an agent's batch job without a merge-batch identity runs in the work lane")
    strict_copyback = bool(pulls or pull_changed or release or named_lane == "release"
                           or os.environ.get("HEAVY_STRICT_COPYBACK") == "1")
    lane_demoted = named_lane_demotes(named_lane, preland or lane_job(cmdstr, extra_env), hotfix, release)
    if land_dry_policy.builder_matches(task) or nonlanding_probe:
        preland = hotfix = release = False
        lane_demoted = True
    if lane_demoted:                                 # an explicit --lane wins (see named_lane_demotes)
        preland = False
        say("queue lane %s (named by the caller): the pre-land marks of this job are not used" % named_lane)
    quiet_hotfix = quiet_hotfix_requested(named_lane, hotfix, gate_env)
    if quiet_hotfix:
        if os_filter == "linux":
            raise SystemExit("[heavy] a timing-sensitive hotfix requires Darwin")
        os_filter = "darwin"
        os.environ["COMPUTE_LANE"] = "hotfix"
        preland = hotfix = True
        local = pro_forced = False
        cfg["local_fallback"] = False
    inplace_job = dict(
        lane="release" if release else job_queue_lane(dict(named_lane=named_lane, preland=preland, hotfix=hotfix)),
        cmd=cmdstr, shell=shell, root=root if is_git else None, tree=root, os=os_filter,
        needs=declared_requirements | ({"docker"} if "docker" in required_tools(cmdstr, cfg) or declared_kind in DOCKER_KINDS else set()),
        task=declared_task, kind=declared_kind, land=land_lane, kit=local_agent_ci, job=job_id, cls=cls, gate_env=gate_env,
        ignored=ignored, probe=probe_run)
    inplace_options = sys.argv[1:len(sys.argv) - len(args)]
    if not dry:                     # an agent's own check runs in place here and never returns
        agent_inplace.enter(sys.modules[__name__], cfg, args, inplace_options, inplace_job)
        write_job_state("queued")
    # The run history (read_history: up to 2 x 32 MB of logs) is parsed in a forked
    # child that returns only the numbers below; the waiting client never holds it (a queued client kept ~170 MB of
    # history objects for its whole wait: 79 queued clients held 8.25 GB on one host).
    kind = resource_kind if resource_kind == "browser" else job_kind(args, shell, cmdstr, cls, cfg, forced_class)
    inplace_reason = dry and agent_inplace.preview(sys.modules[__name__], cfg, args, inplace_options, inplace_job)
    if inplace_reason:              # `heavy where` answers what the real call does
        where_result(None, cls, kind, 0, "runs in place on %s: %s" % (AGENT_HOME_HOST, inplace_reason))
        return 0
    stage = stage_resources(cfg, dict(root=root, kind=kind, named_lane=named_lane, preland=preland, hotfix=hotfix))
    plan = history_plan(resource_kind, task, cmdstr, cfg, root, is_git, cls, extra_env, explicit_suite,
                        stage.get("cpu_ask"))
    cost, cost_source = Cost(*plan["cost"]), plan["cost_source"]
    reservation, reservation_source, reservation_samples = plan["reservation"], plan["reservation_source"], plan["reservation_samples"]
    peak_info, mem_signature = plan["peak_info"], plan["mem_signature"]
    if quiet_hotfix and peak_info:
        peak_info = dict(peak_info, timing_sensitive=True, tiny=False, short=False, short_kind=None)
    mem_ask_gb, mem_ask_source, mem_ask_samples = plan["mem_ask_gb"], plan["mem_ask_source"], plan["mem_ask_samples"]
    mem_fp_by_host = plan["mem_fp_by_host"]
    for line in plan.get("notes") or ():
        verbose_note(line)
    tools = required_tools(cmdstr, cfg)
    browser_services = bool(services) and resource_kind == "browser"
    prof = e2e_profile(root, rel_cwd, args, cfg) if not local and not rr else None     # --remote-ref: no working files read
    if prof and pro_forced:
        raise SystemExit("[heavy] e2e profiles require a mini; --host pro is unavailable")
    needs_docker = (bool(services) and not browser_services) or resource_kind == "docker/services" or "docker" in tools or declared_kind in DOCKER_KINDS or "docker" in declared_requirements
    if browser_services and (local or pro_forced):
        raise SystemExit("[heavy] browser services require a mini; --local and --host pro are unavailable")
    if needs_docker and (local or pro_forced):
        raise SystemExit("[heavy] Docker jobs require a Docker mini; --local and --host pro are unavailable")
    _REF_JOB["armed"] = bool(proof) and not dry          # from here on the job ends with a proof line
    if not dry and not local:
        queue_start(job_id)
    if needs_docker or browser_services or prof:
        if not any("docker" in machine.get("roles", ()) for machine in (cfg.get("machines") or {}).values()):
            raise SystemExit("[heavy] no configured host can meet the Docker services requirement")
        cfg, docker_hosts = wait_docker_machines(cfg, dry)
        if not docker_hosts:
            return 0
    service_cfg = cfg
    service_host = None
    if browser_services or prof:
        preferred = prof.get("services_host") if prof else None
        service_host = preferred if preferred in docker_hosts else next(iter(docker_hosts))
        if prof:
            prof = dict(prof, services_host=service_host)
    if browser_services:
        cfg = dict(cfg, local_fallback=False)
    if needs_docker or (strict_host and forced_host):
        machines = cfg["machines"]
        if forced_host and forced_host not in machines:
            raise SystemExit("[heavy] unknown host %s" % forced_host)
        if needs_docker:
            machines = docker_hosts
            if forced_host and forced_host not in machines:
                raise SystemExit("[heavy] host %s has no docker capability" % forced_host)
            if "docker" not in tools:
                tools.append("docker")
        if strict_host and forced_host:
            machines = {forced_host: machines[forced_host]}
        cfg = dict(cfg, machines=machines, local_fallback=False, local_lane=dict(cfg.get("local_lane", {}), enabled=False), _narrowed=True,
                   classes=narrow_classes(cfg["classes"], machines))
        if dry:
            print("eligible hosts: %s" % ", ".join(machines))
    rec = {"ts": now_iso(), "job": job_id, "worktree": root, "cwd": rel_cwd, "cmd": cmdstr[:1000], "class": cls, "kind": kind,
           "workload": work_timing.workload_key(cmdstr), "test_files": work_timing.test_files(cmdstr),
           "pid": os.getpid(), "task": task, "resource_kind": resource_kind, "placement": "legacy",
           "expected_cost": cost.record(), "cost_source": cost_source, "pin": forced_host,
           "hard_pin": (strict_host or needs_docker or resource_kind == "docker/services") and bool(forced_host),   # a plain --host is a preference
           "strict_host": strict_host, "needs_docker": needs_docker,
           "os": os_filter}           # the declared --os / COMPUTE_OS (None = any)
    _GATE_JOB["node_pin"], node_requirement = node_need.job_node(
        infer_capability_requirements(cmdstr, resource_kind, needs_docker, declared_requirements), root, cwd, None,
        rr or (_REF_JOB.get("facts") if dry and ref is not None else None), ref_job_git, (cfg.get("install") or {}).get("node_cache_only"))
    _GATE_JOB["node_requirement"] = rec["node_requirement"] = node_requirement
    rec.update(project=job_project(root, cfg), job_id=os.environ.get(AGENT_ENV["task_id"]),
               worker=os.environ.get(AGENT_ENV["worker_id"]))
    rec.update(root_job=_INFRA_ATTEMPT["root_job"], attempt=_INFRA_ATTEMPT["index"] + 1)
    if browser_services:
        rec.update(services=services, services_host=service_host)
    family = rec["command_family"] = command_family(cmdstr)
    if reservation is not None:
        rec.update(reservation_cpus=reservation, cpu_reservation_source=reservation_source,
                   cpu_reservation_samples=reservation_samples)
    rec.update(plan["cpu_mean"])
    if peak_info:
        rec.update(repo=peak_info["repo"], signature_family=peak_info["signature"]["family"],
                   signature_task_shape=peak_info["signature"]["task_shape"],
                   signature_size=peak_info["signature"].get("size"), peak_reservation_cpus=peak_info["cpus"],
                   peak_reservation_source=peak_info["source"], peak_reservation_samples=peak_info["samples"],
                   cpu_family_p90=peak_info.get("family_p90"),
                   tiny=peak_info["tiny"])
    if quiet_hotfix:
        rec["timing_sensitive"] = True
    rec["short"] = bool((peak_info or {}).get("short"))      # the short lane
    rec.update(mem_ask_gb=mem_ask_gb, mem_ask_source=mem_ask_source, mem_ask_samples=mem_ask_samples)   # the memory ask
    rec["node_heap_budget_gib"] = max(4, family_memory_gib(family) or 0, positive(mem_ask_gb) or 0)
    rec["short_kind"] = (peak_info or {}).get("short_kind")
    # Snapshots and remote refs can have known seed origins while their learned
    # peak signature is deliberately anonymous. Tag identity separately; retain
    # the existing peak buckets and reservations.
    rec["signature_repo"] = rec.get("repo")
    rec["repo"] = rec.get("repo") or job_repo_key(root)
    merge_batch = rerun.joins_batch(os.environ) and fleet_config.merge_batch_identity(cfg.get("merge_batch_rules") or (), named_lane, declared_task,
                                                  rec["repo"], rr["commit"] if rr else None)
    if merge_batch:
        rec["merge_batch"] = merge_batch
    rec.update(gate_identity(os.environ, cfg))
    if not dry:
        publish_queue_identity(rec)

    if nested_parent:
        if local or not ciq_required(cfg):
            raise SystemExit("[heavy] nested jobs require CIQ and a remote runner")
        cfg["local_fallback"] = False
        rec["nested_parent"] = nested_parent
    if local or (not release and not nested_parent
                 and job_queue_lane(dict(named_lane=named_lane, preland=preland, hotfix=hotfix, kind=kind)) == "work"
                 and (setup := caller_paths.setup_tool(args, shell))):
        return run_local(args, shell, "--local requested" if local else setup, rec, extra_env=extra_env) if not dry else (print("local") or 0)

    if dry:
        cfg["queue_timeout_s"] = 0
    t_q = time.time()
    # A repo whose .gitattributes uses LFS needs git-lfs on the host (its tests fail on a host
    # without git-lfs); route it only to hosts whose probe reports git-lfs.
    try:
        lfs_repo = rr["lfs"] if rr else root and os.path.isfile(os.path.join(root, ".gitattributes")) and "filter=lfs" in open(os.path.join(root, ".gitattributes")).read()
        lfs_cmd = re.search(r"\bgit[ -]lfs\b|\blfs\b", cmdstr) is not None or extra_env.get("HEAVY_NEEDS", "").find("git-lfs") >= 0
        if (lfs_repo or lfs_cmd) and "git-lfs" not in tools:
            tools.append("git-lfs")
    except OSError:
        pass
    want = job_cpus(cmdstr, cfg)
    # hard disk floor for forced jobs (not --services / docker): forced mini < disk.hard_floor_gb free -> the other
    # mini if it has >= disk.min_free_gb, else unchanged; never the Pro from here. Probe errors = OK (fail open).
    if forced_host and not strict_host and not needs_docker and forced_host in cfg["machines"] and not host_excluded(forced_host, cfg) and not re.search(r"\bdocker\b", cmdstr):
        try:
            dc = disk_cfg(cfg)
            fg = mini_free_gb(forced_host, cfg) if dc.get("enabled", True) else None
            if fg is not None and fg < float(dc["hard_floor_gb"]):
                for o in cfg["machines"]:
                    if o == forced_host or host_excluded(o, cfg):
                        continue
                    og = mini_free_gb(o, cfg)
                    if og is not None and og >= float(dc["min_free_gb"]) and cached_probe(o, cfg):
                        note = "disk-reroute %s->%s free=%.0fGB" % (forced_host, o, fg)
                        say(note)
                        rec["disk_reroute"] = note
                        forced_host = o
                        break
        except Exception:
            pass
    os.makedirs(LOCAL_RUN, exist_ok=True)
    lr = os.path.join(LOCAL_RUN, job_id + ".json")
    if not dry:
        headroom_runtime.registrations(LOCAL_RUN, prune=True)
    disk_profile = None if release or install_all else plan.get("mac_disk_profile")
    _GATE_JOB.update(job=job_id, project=rec['project'], kind=kind, resource_kind=resource_kind, needs_docker=needs_docker, shared_services=bool(services) and not browser_services, cmd=cmdstr[:2000], root=root, job_class=cls,
                     env_keys=sorted(extra_env), services=bool(services), os=os_filter, local_agent_ci=bool(local_agent_ci),
                     services_host=service_host, caller_origin=_CALLER_IDENTITY.get("caller_origin"),
                     preland=preland, hotfix=hotfix, quiet_hotfix=quiet_hotfix,
                     command_family=rec.get("command_family"),
                     workload=rec["workload"], test_files=rec["test_files"],
                     memory_cost_source=cost_source["memory_gb"], memory_estimate_gb=cost.memory_gb, dry=dry,
                     need_gb=need_gb(kind, cfg), nested_parent=nested_parent, healthy_host=gate.healthy_host,
                     gate_wait_until=gate.wait_until,
                     mac_disk_allowance_gib=disk_profile["gib"] if disk_profile else None)
    _RERUN_SEED.update(job=job_id, project=rec["project"], kind=declared_kind or kind, lane=job_queue_lane(_GATE_JOB), argv=list(args), options=inplace_options, cwd=os.getcwd(), task=declared_task, prog=prog, started=_RERUN_SEED.get("started") or positive(os.environ.get("HEAVY_REEXEC_QUEUED_AT")) or gate.invocation_at)
    if merge_batch:
        _GATE_JOB["merge_batch"] = merge_batch
    if stage:
        _GATE_JOB["stage_resources"] = stage
        if stage.get("mem_ask_gib") and mem_ask_gb < float(stage["mem_ask_gib"]):
            mem_ask_gb, mem_ask_source = float(stage["mem_ask_gib"]), "configured-stage"
            mem_fp_by_host = {host: max(value, mem_ask_gb) for host, value in mem_fp_by_host.items()}
            mem_fp_by_host["*"] = max(mem_fp_by_host.get("*", 0), mem_ask_gb)
        say("stage resources of %s %s: %s" % (_GATE_JOB.get("repo_key"), job_queue_lane(_GATE_JOB),
                                              ", ".join("%s=%s" % kv for kv in sorted(stage.items()))))
    if not dry:
        log_queue_identity(job_id, preland, hotfix)
    effective_gate = preland or (not lane_demoted and lane_job(cmdstr, extra_env))
    pin_rule = strict_pin_rule_refusal(forced_host if strict_host and not quiet_hotfix else None, cfg)
    if pin_rule:
        # A strict pin to a host whose standing rule refuses this job never starts there;
        # say so at once (stderr) and, for a real run, end now with PIN_RULE_EXIT instead of waiting to a deadline
        say("strict pin to %s cannot start there: %s; %s" % (forced_host, pin_rule, pin_rule_hint(pin_rule)))
        if not dry:
            rec.update(host=None, exit=PIN_RULE_EXIT, warning="strict pin refused by rule: %s" % pin_rule)
            log_job(rec)
            return PIN_RULE_EXIT
    try:        # which host's rule refused this job (the audit counts what keeps jobs off an overflow host)
        refused = {h: host_job_refusal(h, cfg) for h in (cfg.get("machines") or {})}
        refused = {h: str(why)[:160] for h, why in refused.items() if why}
        if refused:
            rec["host_refusals"] = refused
    except Exception:
        pass
    rec["preland"] = preland
    if lane_demoted:
        rec["caller_mark"] = "preland"               # the mark that the named lane overrode
    if release:
        rec["release"] = True
    if rr:
        rec["tree"] = {"id": rr["tree"], "head": rr["tree"], "changed": 0}
    elif is_git and not dry:
        _GATE_JOB["tree"] = job_tree.Pending(root)        # read in log_job; git runs while the job queues
    _GATE_JOB["infra_failed_hosts"] = _INFRA_ATTEMPT["failed_hosts"]
    _GATE_JOB.update(avoid_hosts=sorted(h for h in avoid_hosts if h), **rerun_preference(os.environ))
    if forced_host and forced_host in _GATE_JOB["avoid_hosts"]:
        raise SystemExit("[heavy] --host %s conflicts with --avoid-host %s" % (forced_host, forced_host))
    _GATE_JOB["mem_signature"] = mem_signature
    _OUTSIDE.clear()
    peak_admission.LEASE_HOSTS.update(outside_names())        # outside runs are no host's CPU history
    if proof or rr or fleet_gate:
        cfg["local_fallback"] = False
    overflow_env = dict(os.environ, **extra_env)
    placement_job = dict(_GATE_JOB, repo_key=job_repo_key(root), lane=effective_gate, release=release)
    git_sync_setting = extra_env.get("COMPUTE_GIT_SYNC", os.environ.get("COMPUTE_GIT_SYNC"))
    git_sync = git_sync_setting == "1" or (git_sync_setting is None and is_git and bool(re.search(r"\btest-skills\b", cmdstr)))
    # Heavy's own rules for an outside start, before any ask. Everything else (the OS, a browser proof, the Git
    # seed, Node, sizes, host-only capabilities, the command itself) is the plug's answer to the job's needs.
    blocked = (outside_refusal(cfg, placement_job, overflow_env)
               or ("land_dry" if land_dry_policy.outside_blocked(task, cfg) else None)
               or ("fleet_gate" if fleet_gate else None)
               or ("strict_pin" if pro_forced else None)
               or ("services_or_profile" if services or prof or needs_docker else None)
               or ("install_all_unsupported" if install_all else None)
               or ("unsafe_pull" if any(os.path.isabs(p) or ".." in p.split("/") for p in pulls) else None))
    _GATE_JOB["outside_trial"] = bool(placement_job.get("outside_trial"))
    if not blocked and not dry:
        env_check = passthrough_env(cfg, extra_env)
        specs_check, _ = translate_env_paths(env_check, root, job_id, cfg, note=False)
        if outside_job.secret_environment(env_check):
            blocked = "sensitive_environment"            # an outside runner gets no credential
        elif any(spec.get("type") not in ("wt", "scratch") for spec in specs_check.values()):
            blocked = "unsupported_environment_path"
    if blocked:
        rec[lk("blocked")] = blocked
        queue_note("outside eligibility job=%s denied: %s cmd=%s" % (job_id, blocked, cmdstr[:80]), {}, quiet=True)
    needs_git_state = bool(git_bases or git_state_requested or git_sync or commit_request)
    ref_facts = _REF_JOB.get("facts") or {}
    pinned = rr["commit"] if rr else (ref_facts.get("commit") if ref_facts.get("ref") is not None else comparison_head)
    outside_commit = pinned if needs_git_state and not (commit_request or {}).get("refs") else None
    try:
        repo_slug = project_git.repo_slug(root)
    except Exception:
        repo_slug = None
    _GATE_JOB.update(
        outside_ok=not blocked and not dry, outside_reason=blocked or ("dry" if dry else None),
        outside_overflow=bool(not blocked and overflow_requested(overflow_env, cls, forced_host, strict_host)),
        outside_facts={"os": os_filter, "repo": repo_slug, "timing_sensitive": bool(quiet_hotfix),
                       "git": "commit" if rr or outside_commit else "full" if needs_git_state else "none",
                       "commit": (rr["commit"] if rr else None) or outside_commit})
    _GATE_JOB["suite"] = rec["suite"] = explicit_suite or suite_command(cmdstr, cfg)
    _GATE_JOB["strict_pin"] = bool(strict_host and forced_host)
    try:
        _GATE_JOB["seedable"] = bool(rr) or (bool(root) and seedable(root, cfg))     # mirror copy-ins need no slot
    except Exception:
        _GATE_JOB["seedable"] = False
    # Pre-placement is a conservative upper bound. Re-measure the actual file list before bypassing the slot.
    # --remote-ref: no file list at all, so the copy is small and the index is not read.
    # `heavy where` copies nothing, so it keeps only the cheap tree bound. The full file list cost
    # ~1.1-1.7 s of caller CPU per call on a folder with 20,000 cache files and gave the same answer.
    _GATE_JOB["small_copy"] = bool(rr) or (extra_env.get("COMPUTE_GIT_SYNC", os.environ.get("COMPUTE_GIT_SYNC")) != "1"
                                           and (small_copy_tree(root) if dry else small_copy_preflight(root, cfg, is_git, cwd, cmdstr)))
    try:
        requirements = infer_capability_requirements(cmdstr, resource_kind, needs_docker, declared_requirements)
        _GATE_JOB["requirements"] = rec["requirements"] = sorted(requirements)
        _GATE_JOB["capabilities"] = [] if probe_run else required_capabilities(root, cls, cfg, requirements, cmdstr)
    except Exception:
        _GATE_JOB["capabilities"] = []
    rec["capabilities"] = _GATE_JOB["capabilities"] or None
    _GATE_JOB.pop("reservation_cpus", None)
    if reservation is not None:
        _GATE_JOB["reservation_cpus"] = reservation
    _GATE_JOB["cpu_mean"] = rec["cpu_mean"]
    _GATE_JOB["peak"] = dict(peak_info or {}, timing_sensitive=True) if quiet_hotfix else peak_info
    _GATE_JOB["mem_gb"] = mem_ask_gb              # ciq_client sends it as the item's mem_gb
    _GATE_JOB["mem_fp_by_host"] = mem_fp_by_host  # {host or "*": footprint ask} for CIQ memory admission
    _GATE_JOB.update(task=task, part=fleet_config.part_cap_facts(cfg, str(task or ""), str(os.environ.get("COMPUTE_LANE") or "").strip()))
    _GATE_JOB['admission_class'] = queue_admission_class(_GATE_JOB, cfg, dict(os.environ, **extra_env))
    _GATE_JOB['unit_batch_lane'] = job_queue_lane(_GATE_JOB)
    _GATE_JOB['unit_batch_protocol'] = extra_env.get('HEAVY_UNIT_BATCH_ADMISSION')
    _GATE_JOB['unit_batch_max_workers'] = extra_env.get('HEAVY_UNIT_BATCH_MAX_WORKERS')
    _GATE_JOB['unit_batch_queued_at'] = float(os.environ.get('HEAVY_REEXEC_QUEUED_AT') or t_q)
    _GATE_JOB.pop('unit_batch_admission', None)
    _GATE_JOB["cpu_early"] = plan.get("cpu_early")
    _GATE_JOB["cpu_early_by_host"] = plan.get("cpu_early_by_host")
    _GATE_JOB["mem_peak_by_host"] = plan.get("mem_peak_by_host") or {}
    _GATE_JOB["mem_peak_s"] = _GATE_JOB["mem_peak_by_host"].get("*")
    _GATE_JOB["host_speeds"] = plan.get("host_speeds") or {}     # {host: 1.0 the fastest .. 0.25 four times slower}
    _GATE_JOB['memory_floor_gb'] = plan.get('memory_floor_gb', 0.0)
    _GATE_JOB.pop("startup_cpus", None)
    focused = resource_kind in ("typecheck", "lint") or re.search(r"[\w./-]+\.(?:test|spec)\.[cm]?[jt]sx?\b", cmdstr)
    if kind == "heavy" and cost.duration_s >= 600 and cost_source["duration_s"] != "kind-default" and not focused:
        _GATE_JOB["startup_cpus"] = max(want[0], cost.cpu)
    rec["disk_need_gb"] = _GATE_JOB["need_gb"]
    if effective_gate:
        _GATE_JOB["lane"] = rec["lane"] = True
        say("pre-land priority lane")
    lr_info = {"pid": os.getpid(), "caller_hostname": socket.gethostname(), "cmd": cmdstr[:200], "kind": kind, "disk_need_gb": _GATE_JOB["need_gb"],
               "job": job_id, "class": cls, "resource_kind": resource_kind,
               "task": task, "request": identity(task, cmdstr), "suite": rec["suite"], "preland": preland,
               "queue_lane": mac_overflow_lane(_GATE_JOB)}
    _GATE_JOB["task"] = task
    if _GATE_JOB.get("lane"):
        lr_info["lane"] = True
    if release:
        lr_info["release"] = True
    if reservation is not None:
        lr_info["reservation_cpus"] = reservation
    lr_info["cpu_family_p90"] = (peak_info or {}).get("family_p90")
    if peak_info:
        lr_info.update(peak_reservation_cpus=peak_info["cpus"], peak_reservation_source=peak_info["source"],
                       tiny=peak_info["tiny"])
    if quiet_hotfix:
        lr_info["timing_sensitive"] = True
    lr_info["short"] = _GATE_JOB["short"] = bool((peak_info or {}).get("short"))
    lr_info["pro_cpus"] = pro_job_cpus(kind, want)      # what this job would count against pro.max_cpus
    reserve = None if dry else (lambda h, c: try_reserve(h, cfg, lr, dict(lr_info, cpus=c),
                                                        start_record=rec if quiet_hotfix else None))
    # Pro admission (routing.json "local_lane"): quick jobs right away, other jobs as overflow.
    # Docker jobs and strict mini pins cannot use the Pro.
    pro_try = None
    if not fleet_gate and not quiet_hotfix and not ego_lite and not needs_docker and not browser_services and not prof and not (strict_host and forced_host):
        pro_try = (lambda: (False, "pro: not used for this job") if pro_refused(cfg, extra_env) else pro_admit(kind, cfg, tools)) if dry else (lambda: (False, "pro: not used for this job") if pro_refused(cfg, extra_env) else pro_admit(kind, cfg, tools, lr, lr_info))
    if cls == "browser" and not pro_forced:
        pro_try = None
    if rr:                                               # the Pro copy is an rsync of the work tree
        pro_try = None
        rec["pro_blocked"] = "--remote-ref runs on a mini or an outside runner"
    if pro_refused(cfg, extra_env):
        pro_try = None
        rec["pro_blocked"] = "set COMPUTE_PRO_OK=1 to allow"
    if LOCAL_HOST in _INFRA_ATTEMPT["failed_hosts"] or (
            _INFRA_ATTEMPT.get("ssh_retry") and caller_name(cfg) in _INFRA_ATTEMPT["failed_hosts"]):
        pro_try = None
    # COMPUTE_PRO_OK=0 is an explicit opt-out for every kind (quick, auto-allow, forced
    # fallback, disk-gate overflow and the temporary Pro host alike). If only "1" were read, an auto-allowed
    # vitest/eslint/tsc job with COMPUTE_PRO_OK=0 would still take the Pro.
    if pro_try and pro_opt_out(extra_env):
        pro_try = None
        rec["pro_blocked"] = "COMPUTE_PRO_OK=0 (caller opted out)"
        if dry and VERBOSE:
            print("not Pro: %s" % rec["pro_blocked"])
    if pro_try and kind == "browser":
        rec["pro_blocked"] = pro_browser_refusal(cmdstr, cfg)
        if not is_git or install_all:
            rec["pro_blocked"] = "browser jobs require a Git Pro copy"
        if rec["pro_blocked"]:
            pro_try = None
            if dry and VERBOSE:
                print("not Pro: %s" % rec["pro_blocked"])
    if pro_try and kind in ("medium", "heavy"):
        _pc = pro_cfg(cfg)
        _opt = os.environ.get("COMPUTE_PRO_OK") == "1" or extra_env.get("COMPUTE_PRO_OK") == "1"
        _ref = next((p for p in (_pc.get("refuse_patterns") or []) if re.search(p, cmdstr)), None)
        rec["pro_opt_in"] = _opt
        # Host-agnostic checks (pro.auto_allow.patterns: vitest/eslint/
        # tsc) may take the Pro without COMPUTE_PRO_OK once they have waited auto_allow.min_wait_s for a mini;
        # deny_patterns (browser/Playwright/docker), refuse_patterns and --services jobs never do.
        _aa = _pc.get("auto_allow") or {}
        _auto = bool(not _opt and _aa.get("enabled") and not services
                     and any(re.search(x, cmdstr) for x in _aa.get("patterns", []))
                     and not any(re.search(x, cmdstr, re.I) for x in _aa.get("deny_patterns", [])))
        if _auto and not _ref:
            rec["pro_auto"] = True
            _orig_try, _aa_t0, _aa_min = pro_try, time.time(), float(_aa.get("min_wait_s", 120))
            def pro_try(_o=_orig_try):
                if time.time() - _aa_t0 < _aa_min:
                    return False, "auto-allow after %ds mini wait" % _aa_min
                return _o()
        _copy_job = bool(pro_copies_cfg(cfg).get("enabled") and is_git and not install_all and NODE_JOB_RX.search(cmdstr))
        _in_place_block = (not _copy_job and not _opt and not _auto
                           and not _pc.get("require_opt_in", True))
        if _ref or (_pc.get("require_opt_in", True) and not _opt and not _auto) or _in_place_block:
            pro_try = None
            rec["pro_blocked"] = (("refuse pattern %s" % _ref) if _ref else
                                  "no COMPUTE_PRO_OK=1 (in-place Pro run)" if _in_place_block else "no COMPUTE_PRO_OK=1")
            if dry and VERBOSE:
                print("not Pro: %s" % rec["pro_blocked"])
    if pro_try and kind == "heavy":
        cap = pro_cfg(cfg).get("safety_cap_s")
        if cap and cost.duration_s > float(cap):
            pro_try = None
            rec["pro_blocked"] = "estimated duration %.1fs exceeds Pro safety cap %ss" % (cost.duration_s, cap)
            if dry and VERBOSE:
                print("not Pro: %s" % rec["pro_blocked"])
    pro_copy_candidate = (pro_try and pro_copies_cfg(cfg).get("enabled") and is_git and not install_all
                          and (kind == "browser" or NODE_JOB_RX.search(cmdstr)))
    if pro_copy_candidate:
        def check_pro_copy():
            version = None
            if node_requirement:
                inventory = node_need.inventory(PRO_BASE)
                version = host_node_version(node_requirement, inventory)
                if version is None:
                    return False, node_requirement_block(node_requirement, inventory)
            try:
                dirs = pro_dep_dirs(root, cwd, rel_cwd, args, cmdstr, cfg)
                ver, node_ok, deps = pro_dep_status(root, cwd, dirs, version)
                cold = [d for d, _, cached in deps if not cached]
                if (cold or not node_ok) and pro_forced and not dry:
                    say("Pro nmcache cold for %s; warming now (--host pro)" % (",".join(cold) or "node " + ver))
                    cmd_pro_warm(cfg, root, rel_cwd, dirs)
                    ver, node_ok, deps = pro_dep_status(root, cwd, dirs, version)
                    cold = [d for d, _, cached in deps if not cached]
                if cold or not node_ok:
                    warm = "dry run" if dry else kick_pro_warm(root, rel_cwd, dirs, cfg)
                    return False, "Pro nmcache cold: %s (%s)" % (",".join(cold) or "node " + ver, warm)
            except Exception as error:
                return False, "Pro copy check failed: %s" % str(error)[:120]
            rec["pro_copy"] = True
            return True, None

        def pro_try(admit=pro_try):
            ok, reason = check_pro_copy() if not rec.get("pro_copy") else (True, None)
            if not ok:
                rec["pro_blocked"] = reason
                return False, reason
            return admit()
    if pro_try and not pro_copy_candidate and (missing := caller_paths.missing_node_modules(cmdstr, cwd, root)):
        pro_try = None
        rec["pro_blocked"] = "missing on Pro: %s" % missing[:120]
        if dry and VERBOSE:
            print("not Pro: %s" % rec["pro_blocked"])
    if pro_try and git_bases and not pro_copy_candidate:
        pro_try, rec["pro_blocked"] = None, "--git-base needs a managed copy"
    if proof and pro_try:
        pro_try = None
        rec["pro_blocked"] = "--proof runs on a mini or an outside runner"
    if not quiet_hotfix and not pro_forced and not pro_try and not outside_possible():
        missing = configured_requirement_failure(cfg, os_filter, "browser" if cls == "browser" else None)
        if missing:
            raise SystemExit("[heavy] " + missing)

    repo = repo_key(root) if is_git else root
    def select_host():
        if pro_forced:                                   # --host pro: wait for pro_admit, never a mini
            host, why, cpus = None, rec.get("pro_blocked") or "not admitted on the Pro", 0
            qstate = {}
            while pro_try:
                ok, why = pro_try()
                if ok:
                    host, why = LOCAL_HOST, "--host %s; " % LOCAL_HOST + why
                    break
                if dry:
                    break
                queue_note("%s: %s; waiting" % (LOCAL_HOST, why), qstate)
                queue_sleep(5)
        else:
            if quiet_hotfix and not dry:
                queue_as_whole_host()
            host, why, cpus = pick_measured(cls, cfg, forced_host, want, tools, reserve, kind, pro_try,
                                             strict_host=strict_host)
        return host, why, cpus
    try:
        host, why, cpus, wt_name = storage_ready(select_host, cfg, root, job_id, lr, lr_info, dry)
    except BaseException:
        try:
            os.unlink(lr)                      # interrupted while queued: give the slot back
        except OSError:
            pass
        raise
    queue_stop()
    lane_mark(False)
    rec["placement_reason"] = why
    if _INFRA_ATTEMPT.get("slow_host_retried"):
        rec["retry_placement"] = "mac"
        rec["retry_of"] = (_INFRA_ATTEMPT.get("last_failure") or {}).get("job")
    if ssh_retry := _INFRA_ATTEMPT.get("ssh_retry"):
        rec.update(retry_placement="other_host", retry_of=ssh_retry["job"], ssh_retry=ssh_retry)
    queued = time.time() - t_q
    rec["queued_s"] = round(queued, 2)
    try:
        # Admission already checked the selected host. Telemetry must not
        # block work starts on a probe of a host that the job did not need.
        rec["busy"], burst = busy_snapshot(cfg, cached_only=not dry and job_queue_lane(_GATE_JOB) == "work")
        if burst:
            rec["burst"] = burst
        rec["busy_parts"] = {h: dict(BUSY_PARTS[h]) for h in rec["busy"] if rec["busy"][h] is not None and h in BUSY_PARTS}
    except Exception as e:
        rec["busy"] = None
    if host and not dry:
        record_pick(host, kind, repo, cfg)
    if dry:
        if needs_docker or (strict_host and forced_host):
            rec["busy"] = {h: v for h, v in (rec.get("busy") or {}).items() if h in cfg["machines"]}
            burst = {h: v for h, v in (rec.get("burst") or {}).items() if h in cfg["machines"]}
            rec["burst"] = burst or None
        print("busy%%: %s%s" % (", ".join("%s %s" % (k, "down" if v is None else "%.0f" % v) for k, v in (rec.get("busy") or {}).items()),
                                ("  burst +%s" % rec["burst"]) if rec.get("burst") else ""))
        where_result(host, cls, kind, cpus, why, (_GATE_JOB or {}).get("refusals"), cfg=cfg,
                     strict_pin=forced_host if strict_host else None)
        if hold_s is not None:
            grant_create(host, cpus, lr_info, hold_s, cfg)
        return 0
    if host is None and pro_forced:
        warn("--host pro: %s" % why)
        rec.update(host=None, exit=98, warning=why)
        log_job(rec)
        return 98
    def run_on_pro_local(why):                   # admitted by pro_admit (running/<job>.json host "pro", no_kill: renice_watch exempts it)
        pc = pro_cfg(cfg)
        rec.update(reason="pro-" + ("quick" if kind == "quick" else "overflow"), pro_admit=why)
        rec["to_exec_s"] = round(time.time() - t_q, 2)
        try:
            return run_local(args, shell, "%s %s job (%s)" % (LOCAL_HOST, kind, why), rec, nice=int(pc.get("nice", 10)), host=LOCAL_HOST,
                             cap_s=pc.get("safety_cap_s") or None, extra_env=extra_env, loud=kind != "quick")
        finally:
            try:
                os.unlink(lr)
            except OSError:
                pass

    def run_without_host(why):
        if (status := finish_failed_placement(rec, why, lr)) is not None:
            return status
        if (local_fallback_on(cfg) and not forced_host
                and not _GATE_JOB.get("merge_batch_managed") and not node_requirement and "gui_session" not in job_capabilities(_GATE_JOB, sys.platform)
                and not pro_refused(cfg, extra_env) and resource_kind != "browser" and not _GATE_JOB.get("no_host_fail")):
            rec["to_exec_s"] = round(time.time() - t_q, 2)
            return run_local(args, shell, why, rec, extra_env=extra_env)
        warn(why)
        rec.update(host=None, exit=98, warning=why)   # full reason
        log_job(rec)
        return 98

    def claim_pro_copy(why):
        rec.update(reason="pro-copy-" + ("quick" if kind == "quick" else "overflow"), pro_admit=why)
        try:                                       # keep pro_admit's registry entry (host pro, no_kill, mem_gb, start)
            info = json.load(open(lr))
        except Exception:
            info = dict(lr_info, host=LOCAL_HOST, no_kill=True, start=time.time())
        return max(1, int(want[0])), claim_wt(root, LOCAL_HOST, lr, dict(info, cpus=0), fixed=overlay_wt_name(job_id) if git_bases else None)

    if host == LOCAL_HOST and rec.get("pro_copy"):         # router-owned Pro copy (mini path below)
        cpus, wt_name = claim_pro_copy(why)
    elif host == LOCAL_HOST:
        return run_on_pro_local(why)
    if host is None:
        return run_without_host(why)

    def run_outside(why, cpus):
        return outside_run(dict(
            rec=rec, cfg=cfg, job_id=job_id, lr=lr, lr_info=lr_info, root=root, cwd=cwd, cmdstr=cmdstr, args=args, shell=shell,
            is_git=is_git, rr=rr, extra_env=extra_env, pulls=pulls, pull_changed=pull_changed, rel_cwd=rel_cwd, cls=cls,
            t_q=t_q, queued=queued, single_attempt=single_attempt, git_commit=outside_commit, git_refs=git_bases,
            strict_copyback=strict_copyback, default_node=cfg.get("install", {}).get("default_node", "22"),
            expected_s=cost.duration_s if cost_source.get("duration_s") != "kind-default" else None), why, cpus)

    if outside_host(host):
        return run_outside(why, cpus)
    be = ProCopyBackend(cfg) if host == LOCAL_HOST else _GATE_JOB["copy_reservation"][0]
    be.git_state_requested = git_state_requested
    lr_info["cpus"] = cpus
    if wt_name is None:
        registered = dict(lr_info, disk_need_gb=candidate_disk_need(host, cfg, job_disk_need(cfg)))
        wt_name = claim_wt(root, host, lr, registered)
    disk_f0 = job_disk_free(host, cfg) if host != LOCAL_HOST else _pro_free_gb()
    t0 = time.time()
    try:
        pinned_git = None
        files = [] if rr else list_files(root, cfg, is_git)          # --remote-ref: no file list
        if is_git and not rr:
            try:
                files += referenced_ignored(root, cwd, cmdstr, set(files), cfg)
            except Exception as e:
                warn("referenced_ignored: %s" % e)
        seed_src = seed_sources_for(root) if is_git else None
        while True:
            be.refresh_job_copy_policy(root, rr, _REF_JOB.get("facts"))
            commit_request = be.commit_git
            default_git = (default_job_git_revisions(root, cfg)
                           if is_git and not (rr or ref is not None or git_bases or git_sync or commit_request)
                           else None)
            copy_started = time.monotonic()
            if isinstance(be, SSHBackend):
                be.copy_in_phases = rec["copy_in_phases"] = {"transfer_s": 0.0}
            try:
                if git_bases and not (wt_name == overlay_wt_name(job_id) and hasattr(be, "stage_pinned_git")):
                    raise RemoteRefRefused("git_base_unavailable", "--git-base needs a managed Git copy; rerun with --ref or --remote-ref on a managed SSH host")
                if rr:
                    sync_s = be.remote_ref_copy_in(root, wt_name, rr, seed_src)
                    if git_bases:
                        git_started = time.monotonic()
                        pinned_git = be.stage_pinned_git(root, wt_name, rr["commit"], git_bases)
                        sync_s += time.monotonic() - git_started
                    rec["git_seed"] = be.last_git_seed
                    break
                facts = _REF_JOB.get("facts") or {}
                pinned_head = facts.get("commit") if facts.get("ref") is not None else comparison_head
                pinned_copy = pinned_head is not None and (git_bases or _GATE_JOB.get("overlay"))
                be.git_sync = git_sync and not (git_state_requested or be.commit_git or pinned_copy)
                seed_arg = seed_src
                if hasattr(be, "preseed"):
                    be.preseed(root, files, wt_name, seed_src)      # outside the copy-in slot (mini-local clone)
                    seed_arg = None
                gs = getattr(be, "last_git_seed", None) or {}
                if gs.get("policy_refusal") and (pinned_copy or (default_git and not be.commit_git)):
                    raise NeverSyncRefused(*gs["policy_refusal"])
                if gs.get("hit") and float(gs.get("delta_mb") or 0) <= seeds_cfg(cfg)["slot_free_mb"]:
                    sync_s = be.sync(root, files, wt_name, seed_arg)     # seeded: a few MB of delta, no copy-in slot
                else:
                    measured = getattr(be, "git_delta", None)
                    slot_started = time.monotonic()
                    with measured_sync_slot(host, cfg, root, files if measured is None else measured, git_sync):
                        if isinstance(be, SSHBackend):
                            be.add_copy_in_phases({"lock_wait_s": time.monotonic() - slot_started})
                        sync_s = be.sync(root, files, wt_name, seed_arg)
                if gs:
                    rec["git_seed"] = gs
                    sync_s += float(gs.get("seed_s") or 0)      # sync_s = the whole copy-in (mirror seed + delta rsync)
                if pinned_copy:
                    git_started = time.monotonic()
                    pinned_git = be.stage_pinned_git(root, wt_name, pinned_head, git_bases or None)
                    sync_s += time.monotonic() - git_started
                elif default_git and not be.commit_git:
                    head, base = default_git
                    git_started = time.monotonic()
                    pinned_git = be.stage_pinned_git(root, wt_name, head, job_history=(base, job_id))
                    git_s = time.monotonic() - git_started
                    say("Git copy history staged in %.3fs" % git_s)
                    sync_s += git_s
                break
            except RemoteRefRefused as refusal:
                lane_mark(False)
                rec["git_seed"] = getattr(be, "last_git_seed", None)
                return reject_copy_in(rec, cfg, host, refusal, git_bases)
            except RuntimeError as e:
                lane_mark(False)
                release_copy_reservation()
                if isinstance(e, CopyInSourceMissing):
                    rec.update(host=host, exit=98, reason="copy-in source missing", warning="copy-in source disappeared before execution")
                    log_job(rec)
                    queue_note("copy-in source missing job=%s host=%s; failed without retry" % (job_id, host), {})
                    warn("copy-in source disappeared; the job cannot start (job %s)" % job_id)
                    return 98
                # A failed copy-in is a transport problem on that mini, not a verdict on the job. Strict pins and
                # headroom placement still fail here; every other job releases the host, marks it down for
                # down_cache_s and goes back into the normal admission queue (sync.max_hosts hosts in all).
                # A copy-in SLOT wait timeout is not a failure
                # at all: it is not counted toward max_hosts, never exits 98 (pinned jobs included), does not
                # mark the host down; the job releases its host choice and stays in the shared queue.
                # An rsync I/O timeout (30) / partial transfer (23/24) before
                # execution is retryable like a slot wait: no strike count, no exit 98, strict pins included (the
                # pin keeps waiting for its host). Only transport failures (host marked down) count toward
                # sync.max_hosts, and a hard pin re-queues on those too (its --deadline, if any, ends the wait).
                # The re-pick may land on ANY resource (other mini, Pro, an outside runner) and skips the host that just held us.
                slot_wait = isinstance(e, SlotWaitTimeout)
                io_only = slot_wait or re.search(r"failed \((?:30|23|24)\)|timed out", str(e)) is not None
                hard_pin = bool(forced_host) and (strict_host or needs_docker)
                if slot_wait:
                    waits = rec.setdefault("slot_waits", [])
                    waits.append({"host": host, "t": round(time.time(), 1)})
                    queue_note("copy-in slot wait job=%s host=%s released after timeout (%d so far); back in the queue" %
                               (job_id, host, len(waits)), {})
                if not slot_wait and not hard_pin:
                    copyin_avoid_host(host, cfg, e)
                if slot_wait:
                    pass
                elif io_only:
                    waits = rec.setdefault("sync_io_retries", [])
                    waits.append({"host": host, "error": str(e)[-200:], "t": round(time.time(), 1)})
                    queue_note("copy-in I/O timeout job=%s host=%s released (%d so far); back in the queue" %
                               (job_id, host, len(waits)), {})
                else:
                    failed = rec.setdefault("sync_failed", [])
                    failed.append({"host": host, "error": str(e)[-300:]})
                    if not hard_pin and os.environ.get(outside_env("REQUEUE")) != "1" and len({f["host"] for f in failed}) >= int(cfg.get("sync", {}).get("max_hosts", 3)):
                        rec.update(host=host, exit=98, reason=why, warning="sync failed before execution")
                        log_job(rec)
                        warn("%s (host selected; sync failed before execution on %d hosts)" % (e, len({f["host"] for f in failed})))
                        return 98
                # A timing-sensitive job gives its whole-host slot back at once and has at most
                # TIMING_COPYIN_MAX_FAILS copy-in failures in all (any cause), then ends with the infra exit code.
                if (_GATE_JOB.get("peak") or {}).get("timing_sensitive") and timing_copyin_failed(rec, host, e):
                    count = len(rec["timing_copyin_failures"])
                    rec.update(host=host, exit=98, reason=why, warning="copy-in failed %d times (timing-sensitive job)" % count)
                    log_job(rec)
                    queue_note("copy-in failed job=%s %d times (timing-sensitive); exit 98" % (job_id, count), {})
                    warn("%s (copy-in failed %d times for this timing-sensitive job; it ends here)" % (e, count))
                    return 98
                if slot_wait:
                    warn("%s; host choice released, back in the shared queue (not a failure)" % e)
                elif io_only:
                    warn("%s; copy-in I/O timeout on %s (host stays up), back in the queue (not a failure)" % (e, host))
                else:
                    mark_down(host, cfg)
                    warn("%s; %s marked down for %ss, back in the queue" % (e, host, cfg.get("down_cache_s", 30)))
                write_json_atomic(lr, lr_info)                     # give the slot back; keep the queue registration
                queue_start(job_id)
                held_host = host
                def repick(avoid=() if hard_pin else (held_host,)):
                    return pick_measured(cls, cfg, forced_host, want, tools, reserve, kind, pro_try, strict_host=strict_host,
                                         avoid=avoid)
                host, why, cpus, wt_name = copyin_retry_pick(lambda: storage_ready(repick, cfg, root, job_id, lr, lr_info))
                queue_stop()
                if rec.get("sync_failed"):
                    why = "%s; after sync to %s failed" % (why, ", ".join(f["host"] for f in rec["sync_failed"]))
                if rec.get("sync_io_retries"):
                    why = "%s; after %d copy-in I/O timeout(s)" % (why, len(rec["sync_io_retries"]))
                if rec.get("slot_waits"):
                    why = "%s; after %d copy-in slot wait(s)" % (why, len(rec["slot_waits"]))
                if host is None:
                    return run_without_host(why)
                if outside_host(host):
                    return run_outside(why, cpus)
                if host == LOCAL_HOST and not rec.get("pro_copy"):
                    return run_on_pro_local(why)
                if host == LOCAL_HOST:
                    cpus, wt_name = claim_pro_copy(why)
                    be = ProCopyBackend(cfg)
                else:
                    be = _GATE_JOB["copy_reservation"][0]
                be.git_state_requested = git_state_requested
                lr_info["cpus"] = cpus
                disk_f0 = job_disk_free(host, cfg) if host != LOCAL_HOST else _pro_free_gb()
        copy_setup_s = time.monotonic() - copy_started
        if getattr(be, "last_seed", None):
            rec["seed"] = {k: be.last_seed.get(k) for k in ("seeded", "cp_s", "prune_s", "pruned", "lock_wait_s", "lock")}
            say("seeded new copy on %s from %s (clone %.1fs, pruned %d files)" % (host, be.last_seed["seeded"], be.last_seed.get("cp_s") or 0, be.last_seed.get("pruned") or 0))
        sample = gate_admission.copy_ready_sample(gate, host, LOCAL_HOST, cfg, cached_probe)
        if not fleet_gate:
            attempt_receipt(job_id, host, remote_base=getattr(be, "base", None), starting_load=sample)
        if sample:
            rec.update(gate_admission.starting_load_fields(sample))
        say("%s -> %s [%s, %d cpus] (%s) sync %.1fs, %d files" % (cmdstr[:80], host, cls, cpus, why, sync_s, len(files)))
        dep_extra = dep_check_dirs(root, args, rel_cwd, cmdstr, cfg, package_dirs=rr["package_dirs"] if rr else None)
        try:
            stale = copy_dep_problems(be, wt_name, dep_extra)
        except Exception as e:
            stale = None
            warn("dependency check of copy %s on %s failed (%s); the runner still checks lock hashes" % (wt_name, host, str(e)[:200]))
        if stale:
            dep_extra = list(dict.fromkeys(dep_extra + [d for d, _ in stale]))
            rec["stale_copy"] = stale
            warn("copy %s on %s needs dependency setup (%s): checking the verified cache before install"
                 % (wt_name, host, "; ".join("%s: %s" % (d, w) for d, w in stale)))
            if no_install:
                warn("--no-install ignored for this job: the copy has no usable node_modules")
                no_install = False
        manifest = b"" if rr else build_manifest(root, files)      # no manifest, so the runner makes no .git
        inst = cfg.get("install", {})
        refresh_git_identity(cfg, extra_env, legacy_git_identity, fresh=False)
        env_out = passthrough_env(cfg, extra_env)
        if "HEAVY_GIT_STATE" not in extra_env:
            env_out.pop("HEAVY_GIT_STATE", None)
        selected = _GATE_JOB.get('unit_batch_admission')
        if selected:
            env_out['HEAVY_UNIT_BATCH_WORKERS'] = str(selected['workers'])
            lr_info.update(unit_batch_admission.registration(lr_info, selected))
            rec.update(unit_batch_admission=selected, peak_reservation_cpus=selected['cpus'],
                       peak_reservation_source='unit-workers')
            # Keep smaller capped runs out of the full-speed CPU and memory buckets.
            rec['signature_family'] = (rec.get('signature_family') or '') + ':unit-workers-' + str(selected['workers'])
            rec['signature_task_shape'] = (rec.get('signature_task_shape') or '') + ':unit-workers-' + str(selected['workers'])
            if reservation is not None:
                reservation = min(reservation, selected['cpus'])
        caller_path_values = list(env_out.values()) + list(extra_env.values()) + [
            os.environ[k] for k in ("TMPDIR", "TMP", "TEMP") if k in os.environ]
        if rr:
            env_out = rr_env(env_out, rr)
        env_paths, env_pulls = translate_env_paths(env_out, root, job_id, cfg,
                                                  linux_host=host_platform(host, cfg) == "linux")
        staged = create_attempt_stage(job_id, root, env_pulls, cfg)
        rec["attempt_outputs"] = staged.directory if staged else None
        if not staged:
            rec["staging_fallback"] = "staging budget unavailable"
        if env_paths:
            say("rewrote Pro paths in env for the mini: %s" % ", ".join(sorted(env_paths)))
        header = {"job_id": job_id, "host_name": host, "cpus": cpus, "env_paths": env_paths, "env_output_pulls": bool(env_pulls), "pull_changed": pull_changed, "proof_pulls": pulls, "wt_name": wt_name, "rel_cwd": rel_cwd, "worktree": root, "argv": args, "shell": shell,
                  "owner_host": caller_name(cfg),   # cleanup on another caller host leaves this copy alone
                  "node_requirement": node_requirement,
                  "dependency_project": job_repo_key(root) if host != LOCAL_HOST else None,
                  "copy_busy": cfg.get("copy_busy"),   # "copy busy" ends ended jobs' holders and has a bound
                  "job_containment": cfg.get("job_containment"),
                  "overlay": _GATE_JOB.get("overlay") if str(wt_name or "").startswith("ovl-") else None,   # per-job overlay copy
                  "seed_generated_dirs": SEED_GENERATED_DIRS,
                  "suite": rec["suite"],
                  "preland": preland,
                  "queue_lane": mac_overflow_lane(_GATE_JOB), "task": task,
                  "disk_need_gb": candidate_disk_need(host, cfg, job_disk_need(cfg)),
                  "pro_browser": host == LOCAL_HOST and resource_kind == "browser",
                  "owned_storage": host != LOCAL_HOST,
                  "remote_nice": 0 if rec.get("lane") or host == LOCAL_HOST else NONLANE_REMOTE_NICE,
                  "host_roles": cfg["machines"].get(host, {}).get("roles", []),
                  "sys_path": cfg["machines"].get(host, {}).get("sys_path"),   # per-host job PATH (e.g. without /opt/homebrew when it lives on an unreliable drive)
                  "class": cls, "env": env_out, "targets": install_targets(args, rel_cwd) + dep_extra,
                  "install_always": inst.get("always", []), "install_cmd": inst.get("cmd", ["npm", "ci"]),
                  "install_all": install_all, "install_also": inst.get("also", {}), "post_install": inst.get("post", {}), "no_install": no_install,
                  "services": [] if browser_services else services,
                  "services_cfg": {k: cfg["services"][k] for k in services},
                  # A Linux host labels and removes the job's docker resources (not the local agent's
                  # runner containers: their own control.sh/cleanup.sh own them)
                  "docker_job": bool(needs_docker) and not local_agent_ci,
                  "docker_start": machine_docker_start(host, cfg)}
        if cfg["machines"].get(host, {}).get("storage_budget"):
            rec["disk_need_gb"] = header["disk_need_gb"]
            if _GATE_JOB.get("mac_disk_allowance_gib") is not None:
                header["mac_disk_allowance_gib"] = header["disk_need_gb"]
                rec["mac_disk_profile"] = disk_profile
        header["capture_attempt_output"] = bool(staged)
        header.update(gate.remote_header())
        header["nested_heavy"] = not nested_parent
        header["nested_commit"] = (rr or {}).get("commit") or (_REF_JOB.get("facts") or {}).get("commit")
        header["node_heap_budget_gib"] = rec["node_heap_budget_gib"]
        header["copy_hygiene"] = be.copy_policy
        header["copy_policy_protocol"] = 1
        if pinned_git:
            if pinned_git.get("mirror") and commit_request and commit_request.get("refs"):
                pinned_git["refs"] = dict(commit_request["refs"], **pinned_git["refs"])
            header["commit_git"] = pinned_git
        elif commit_request:
            header["commit_git"] = commit_request
        if git_state_requested and not header.get("commit_git"):
            if not (getattr(be, "last_git_seed", None) or {}).get("hit"):
                return rr_refuse(rec, RemoteRefRefused("git_state_unavailable", "no verified Git seed"), host, option="--git-state")
            header["git_state"] = {"commit": rr["commit"] if rr else _REF_JOB["facts"]["commit"]}
        if rr:
            header["remote_ref"] = rr_header(rr)       # the runner checks the inputs before the command
        if host != LOCAL_HOST:
            header["memory_guard_floor"] = float(MEMORY_GUARD["min_mem_free_pct"])
            header["memory_guard_warning_policy"] = {key: MEMORY_GUARD[key] for key in (
                "warning_block_free_pct", "max_swapout_pages_per_min", "max_swap_pages_per_min", "max_swap_used_gb",
                "min_swap_free_gb")}
        if host != LOCAL_HOST:
            header["hung_job"] = hung_job_cfg(cfg)
        if reservation is not None:
            header.update(reservation_cpus=reservation,
                          reservation_floor_cpus=cfg["cpu_reservations"].get("floor_cpus", 0.5),
                          resource_kind=resource_kind, task=task)
        if _GATE_JOB.get("mem_gb") is not None:
            header["mem_ask_gb"] = _GATE_JOB.get("mem_gb")      # the running record carries the memory ask
            fp = (_GATE_JOB.get("mem_fp_by_host") or {})
            header["mem_fp_gb"] = fp.get(host) or fp.get("*")
        header["cpu_family_p90"] = (peak_info or {}).get("family_p90")
        header["mem_peak_s"] = host_memory_peak_age(_GATE_JOB, host)
        if peak_info and host != LOCAL_HOST:
            header["peak_reservation_cpus"] = peak_info["cpus"]
            if peak_info.get("enforced"):
                header["cpu_grant"] = (selected or peak_info)["cpus"]
                try:
                    machine = cfg["machines"].get(host, {})
                    host_cores = machine.get("cores", 10)
                    capped_argv, capped_env, cap_notes = peak_admission.apply_runner_caps(
                        args, shell, cmdstr, env_out, peak_info["cpus"], host_cores,
                        repo=peak_info.get("repo"), host=host, mem_gb=machine.get("mem_gb"),
                        gate=land_dry_policy.runner_gate_mode({"task": task}, cfg,
                            gate=bool(_GATE_JOB.get("preland") or _GATE_JOB.get("lane") or str(os.environ.get("COMPUTE_LANE") or "").strip().lower() in EXEMPT_NAMED_LANES)))
                    if cap_notes:
                        header["argv"], header["env"] = capped_argv, capped_env
                        header["cpus"] = min(int(cpus), peak_admission.worker_cap(peak_info["cpus"], host_cores))
                        rec["runner_caps"] = cap_notes
                        verbose_note("runner caps for the %.1f-CPU peak reservation: %s" % (peak_info["cpus"], ", ".join(cap_notes)))
                    apply_vitest_cpu_peak(peak_info, capped_env, header, rec)
                except Exception as error:
                    warn("runner caps skipped: %s" % error)
        prof = prof if host != LOCAL_HOST else None
        plan = prof or ({"name": "browser --services", "services_host": service_host} if browser_services else None)
        long_watch = long_job_watch(cfg, rec, job_id, host, cancel=getattr(be, "cancel_and_confirm", None))
        be.long_watch = long_watch
        header["command_timing"] = bool(long_watch.rule) or job_queue_lane(_GATE_JOB) == "work"
        long_watch.controller_phases["copy_in_s"] = copy_setup_s
        service_started = time.monotonic()
        with ExitStack() as relays:
            try:
                endpoints = relays.enter_context(service_relay(plan, host, be, service_cfg, job_id))
            except Exception as error:
                warn("could not prepare services on %s: %s" % (plan["services_host"], error))
                long_watch.controller_phases["service_start_s"] = time.monotonic() - service_started
                rec.update(host=host, exit=long_watch.stop(97), warning="e2e services failed")
                log_job(rec)
                return 97
            long_watch.controller_phases["service_start_s"] = time.monotonic() - service_started
            if endpoints:
                if prof:
                    header["e2e"] = dict(endpoints, env_file=prof["env_file"])
                if browser_services:
                    urls = {"postgres": "postgresql://test:test@%s/%s" % (endpoints["pg"], E2E_DB),
                            "redis": "redis://%s" % endpoints["redis"]}
                    for name in services:
                        header["env"].update({key: urls[name] for key in service_cfg["services"][name].get("export", {})})
            write_job_state("running", host)
            rec["to_exec_s"] = round(time.time() - t_q, 2)      # queued_s + copy-in/seed/deps/services, next to queued_s
            monitor = None
            if staged and pulls and host != LOCAL_HOST and hasattr(be, "_ssh"):
                try:
                    monitor = MiniProofMonitor(be, job_id, staged)
                    _STAGING_LEASES[-1]["thread"] = monitor.thread
                    monitor.start()
                except (OSError, ValueError, RuntimeError) as error:
                    rec["proof_stream"] = {"proof_complete": False, "stream_error": type(error).__name__}
                    monitor = None
            completed = False
            be.caller_rec = rec                 # item 9: a caller signal writes its receipt from this record
            be.caller_end = None
            try:
                gate.set_wait_remaining(header)
                rc = be.run(header, manifest)
                completed = not getattr(be, "transport_failed", False)
            finally:
                rc = long_watch.stop(rc if "rc" in locals() else None)
                if monitor:
                    try:
                        rec["proof_stream"] = monitor.finish(final=completed)
                    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
                        rec["proof_stream"] = {"proof_complete": False, "stream_error": type(error).__name__}
            phase = getattr(be, "remote_phase", None) or "execution"
            if phase != "preparation" and (completed or be.caller_end):
                _GATE_JOB.pop("copy_reservation", None)
            gate.check_remote_result(completed, phase, rc, host, queue_note)
            rec.pop("test_timeout_files", None)
            rec.pop("test_failed_files", None)
            rec.pop("execution_timeout", None)
            if phase != "preparation" and not getattr(be, "transport_failed", False):
                if rc == 124 or long_watch.enforced:
                    rec["execution_timeout"] = True
                observed_timeouts = getattr(be, "test_timeouts", None)
                if rc and observed_timeouts and observed_timeouts.files:
                    rec["test_timeout_files"] = sorted(observed_timeouts.files)
                if rc and observed_timeouts and observed_timeouts.failed:
                    rec["test_failed_files"] = sorted(observed_timeouts.failed)
            detail = getattr(be, "output_tail", b"").decode("utf-8", "replace")
            if (git_bases and phase == "preparation" and not getattr(be, "transport_failed", False)
                    and not getattr(be, "caller_end", None)):
                base_error = re.search(r"HEAVY_GIT_BASE_REFUSED: ([^\r\n]+)", detail)
                if base_error:
                    return retry_git_bases(rec, cfg, host,
                                           RemoteRefRefused("git_base_unavailable", base_error[1]))
            if phase == "preparation" and "retrying once in 20s" in detail:
                detail = detail.rsplit("retrying once in 20s", 1)[-1]
            verdict, cause = classify_infra(phase, rc, detail, getattr(be, "transport_failed", False))
            if caller_path_failure(rc, detail, caller_path_values, root):
                verdict, cause = "infra", "caller environment path unavailable on remote host"
            copy_refused = phase == "preparation" and "HEAVY_COPY_RETRY:" in detail
            if copy_refused:
                verdict, cause = "infra", "copy_reservation_changed"
                rec["copy_refusal_reason"] = cause
            rec.update(transport_fields(be))
            caller_end = getattr(be, "caller_end", None)
            if not isinstance(caller_end, dict):
                caller_end = None
            if caller_end:
                # The caller ended the job: no retry (nobody waits for it); keep the class of the early receipt.
                verdict, cause = caller_end["attempt_class"], caller_end["attempt_reason"]
                rec.update(caller_signal=caller_end["caller_signal"], attempt_class=caller_end["attempt_class"],
                           attempt_reason=caller_end["attempt_reason"])
            rec["command_exit"] = rc          # the proof verdict needs to know if the command ran to its end
            rec["command_ended"] = verdict != "infra" and not getattr(be, "transport_failed", False) and not caller_end
            collector = getattr(be, "test_results", None)
            if rec["command_ended"] and collector is not None:
                timeouts = getattr(getattr(be, "test_timeouts", None), "files", ())
                rec["_test_results"] = collector.results(cmdstr, rc, timeouts)
            rr_reason = (rr_refusal_reason(detail) if rr and rc == RR_REFUSE_EXIT and phase == "preparation"
                         and not getattr(be, "transport_failed", False) else None)
            if rr_reason:
                # --remote-ref: the runner refused an input before the command; no retry, no copy-back
                verdict = "refused"
                message = "heavy: --remote-ref: reason=%s: the runner on %s refused before the command" % (rr_reason, host)
                sys.stderr.write(message + "\n")
                rec.update(command_ended=False, proof_reason=rr_reason, remote_ref_reason=rr_reason, warning=message)
            if getattr(be, "transport_failed", False) and not long_watch.enforced:
                _INFRA_ATTEMPT["last_stage"] = staged
                cause = getattr(be, "transport_failure_reason", None) or cause
                retry_remote_attempt(rec, cfg, be, job_id, cause, phase != "preparation")
                rec.update(host=host, exit=98, duration_s=round(time.time() - t0, 2))
                log_job(rec)
                return 98
            elif verdict == "infra" and not caller_end:
                _INFRA_ATTEMPT["last_stage"] = staged
                retry_remote_attempt(rec, cfg, be, job_id, cause, phase != "preparation")
                if cause == "caller environment path unavailable on remote host":
                    rc = 98  # Gates must retry even when this caller has no retry budget.
            if getattr(be, "hung_event", None):
                rec["hung"] = be.hung_event
            if (completed and phase != "preparation" and 0 <= rc < 128
                    and header.get("owned_storage") and cfg["machines"].get(host, {}).get("storage_budget")
                    and ciq_client and hasattr(ciq_client, "disk_finished")):
                ciq_client.disk_finished(host)
            if 0 <= rc < 128:
                try:
                    with open(lr) as stream:
                        registration = json.load(stream)
                    write_json_atomic(lr, dict(registration, state="collecting"))
                except (OSError, ValueError):
                    pass
            disk_f1 = job_disk_free(host, cfg) if host != LOCAL_HOST else _pro_free_gb()
            if getattr(be, "capped_s", None):
                rec["capped_s"] = be.capped_s
            if disk_f0 is not None and disk_f1 is not None:
                rec["disk_gb"] = round(max(0.0, disk_f0 - disk_f1), 2)
        if hasattr(be, "_ssh"):
            try:
                result = be._ssh("cat %s" % shlex.quote(be.base + "/results/" + job_id + ".resources.json"), timeout=10)
                observed = json.loads(result.stdout)
                if result.returncode == 0 and positive(observed.get("cpu")) is not None:
                    rec["resources"] = observed
            except (OSError, ValueError, AttributeError, subprocess.SubprocessError):
                pass
        # Normal copy-back is the safe bounded fallback for arbitrary output.
        # It publishes directly, so do not rerun a command after a partial copy:
        # that would mix two attempts in the caller's paths.
        stream_summary = rec.get("proof_stream") or {}
        confirmed_missing = set()
        if monitor and not archive_job and not monitor.error and monitor.receiver.manifest.get("complete"):
            confirmed_missing = set(stream_summary.get("missing_pulls") or [])
        reconcile_pulls = [path for path in pulls if os.path.normpath(path) not in confirmed_missing]
        if rec.get("remote_ref_reason") or rec.get("copy_refusal_reason"):
            reconcile_pulls = []                     # the command did not run; nothing is copied back
        rec["storage"] = collect_outputs(be, job_id, wt_name, root, reconcile_pulls,
                                         [] if rec.get("copy_refusal_reason") else env_pulls,
                                         False if rec.get("copy_refusal_reason") else pull_changed, host != LOCAL_HOST, save_ack=host != LOCAL_HOST, reconcile=True)
        copy_result = getattr(be, "copy_result", None)
        if not isinstance(copy_result, dict):
            copy_result = dict(ok=True, reason=None, done=0, total=0)
        rec["copy_back"] = copy_result
        rec["finished_at"] = time.time()
        rec["output_rerun_key"] = hashlib.sha256(json.dumps(
            [cmdstr, rel_cwd, sorted(pulls), [p[0] for p in env_pulls], pull_changed],
            separators=(",", ":"),
        ).encode()).hexdigest()
        rec["proof_reconcile"] = {"pull_paths": reconcile_pulls, "missing_optional": sorted(confirmed_missing), "result": copy_result}
        if pulls and copy_result.get("ok"):
            try:
                manifest_dir = os.path.join(DATA, "proof-manifests")
                os.makedirs(manifest_dir, exist_ok=True)
                manifest_path = os.path.join(manifest_dir, job_id + ".json")
                write_durable_proof_manifest(manifest_path, {
                    "schema": 1, "job": job_id, "complete": True,
                    "streamed": dict(monitor.receiver.manifest) if monitor else None,
                    "reconciled": rec["proof_reconcile"]})
                rec.setdefault("proof_stream", {}).update(proof_complete=True, proof_manifest=manifest_path)
            except (OSError, ValueError, TypeError) as error:
                rec.setdefault("proof_stream", {}).update(proof_complete=False, manifest_error=type(error).__name__)
        elif pulls:
            rec.setdefault("proof_stream", {})["proof_complete"] = False
        if not copy_result.get("ok"):
            rec["retry_blocked"] = "normal copy-back may have published partial output"
        rec["copy_back_receipt"] = copyback_receipt(rc, copy_result)
        dur = time.time() - t0
        status = copyback_exit(rec, rc, copy_result, strict_copyback or bool(env_pulls))
        rec.update(host=host, backend=("pro-copy" if host == LOCAL_HOST else cfg["machines"][host].get("backend", "ssh")),
                   reason=(rec["reason"] if host == LOCAL_HOST else why), cpus=cpus, queued_s=round(queued, 2),
                   sync_s=round(sync_s, 2), duration_s=round(dur, 2), exit=status)
        log_job(rec)
        try:
            sys.stderr.write("[heavy] %s\n" % rec["copy_back_receipt"])
            sys.stderr.flush()
            say("%s exit %d in %.1fs (job %s)" % (host, status, dur, job_id))
        except BrokenPipeError:
            pass
        if host == LOCAL_HOST:
            kick_pro_gc()
        else:
            kick_cleanup(host)
        return status
    finally:
        try:
            os.unlink(lr)
        except OSError:
            pass


def cmd_config_check(args):
    """`heavy config-check FILE`: is FILE a safe routing.json, for each of its caller hosts? Report on stderr only
    (stdout stays empty); exit 0 ok, 1 a problem, 2 unreadable or no FILE."""
    def out(line):
        sys.stderr.write("config-check: %s\n" % line)
    if not args or args[0].startswith("-"):
        out("usage: heavy config-check FILE")
        return 2
    path = args[0]
    config = site_config.system()
    try:
        data = config.read_json(path)
    except config.Invalid as error:
        return config.cli_error("config-check: %s" % error)
    except OSError as error:
        return config.cli_error("config-check: %s: %s" % (path, error.strerror),
                                "pass the path to a readable routing.json file.")
    if not isinstance(data, dict) or "machines" not in data:
        return config.cli_error("config-check: %s: PROBLEM: not a routing.json (no machines)" % path, code=1)
    problems = []
    for cname in [None] + sorted(((data.get("callers") or {}).get("hosts") or {}) if isinstance(data.get("callers"), dict) else []):
        import copy
        trial = copy.deepcopy(data)
        if cname:
            with mock_caller(cname):
                trial = apply_caller_overlay(trial)
        problems += ["%s%s" % ("caller %s: " % cname if cname else "", p) for p in config_problems(trial)
                     if "%s%s" % ("caller %s: " % cname if cname else "", p) not in problems]
    if problems:
        return config.cli_error("config-check: %s: PROBLEM: %s" % (path, "; ".join(problems)), code=1)
    out("%s: ok (routing.json, %d machines)" % (path, len(data.get("machines") or {})))
    return 0


@contextmanager
def mock_caller(name):
    """COMPUTE_CALLER for one block (config-check of each caller's set)."""
    before = os.environ.get("COMPUTE_CALLER")
    os.environ["COMPUTE_CALLER"] = name
    try:
        yield
    finally:
        if before is None:
            os.environ.pop("COMPUTE_CALLER", None)
        else:
            os.environ["COMPUTE_CALLER"] = before


def caller_tmp_setup():
    """On a Linux caller heavy's own temp files (git-seed and remote-ref packs,
    copy-in lists) go to DATA/tmp on the disk, not to the worker's TMPDIR, which is the memory-backed
    /tmp there. Jobs' environments are not changed. HEAVY_CALLER_TMP=0 keeps the old place."""
    if not sys.platform.startswith("linux") or os.environ.get("HEAVY_CALLER_TMP") == "0":
        return None
    folder = os.path.join(DATA, "tmp")
    try:
        os.makedirs(folder, mode=0o700, exist_ok=True)
        tempfile.tempdir = folder
        return folder
    except OSError:
        return None


def main():
    global _CALLER_IDENTITY
    _CALLER_IDENTITY = caller_identity()
    if os.environ.get(nested_heavy.NESTED_PARENT_ENV):
        nested_heavy.watch_nested_parent()
    rerun.watch_supervisor(os.environ)
    try:
        os.makedirs(DATA, mode=0o700, exist_ok=True)      # a new DATA folder is private (job logs, proofs)
    except OSError:
        pass
    caller_tmp_setup()
    try:
        ensure_cache()
    except OSError as error:
        sys.stderr.write("%s\n" % (error if isinstance(error, StateDirError) else
                                    "heavy: cannot create state folder %s: %s" % (CACHE, error)))
        return 2
    def interrupted(signum, frame):
        raise SystemExit(128 + signum)
    previous = {sig: signal.signal(sig, interrupted)
                for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
    try:
        code, signum = None, None
        try:
            code = rerun.after(sys.modules[__name__], _main_routed())
        except SystemExit as stop:
            # A signal or an error after the proof was armed still ends with a proof line (verdict none)
            if not (_REF_JOB.get("proof") and _REF_JOB.get("armed")):
                raise
            code = stop.code if isinstance(stop.code, int) else 1
            if isinstance(stop.code, int) and stop.code > 128:
                signum = stop.code - 128
            else:
                if not isinstance(stop.code, int) and stop.code:
                    warn(str(stop.code))
                _REF_JOB["last_rec"] = dict(_REF_JOB.get("last_rec") or {}, proof_reason="heavy_exit_%s" % code, command_ended=False)
        except Exception:
            if not (_REF_JOB.get("proof") and _REF_JOB.get("armed")):
                raise
            import traceback
            traceback.print_exc()
            code = 1
            _REF_JOB["last_rec"] = dict(_REF_JOB.get("last_rec") or {}, proof_reason="heavy_crash", command_ended=False)
        try:
            ref_job_copy_pulls()
        finally:
            ref_release_checkout()
        gate_guard_audit_at_end(code)         # the second run of a sampled red outside gate
        return rerun.launch(sys.modules[__name__], ref_job_finish(code, signum), signum)
    finally:
        ref_release_checkout()
        lane_mark(False)
        cleanup_attempt_stages()
        queue_stop()
        try:
            os.unlink(os.path.join(DATA, "queue-state", "%d.json" % os.getpid()))
        except FileNotFoundError:
            pass
        finally:
            _CALLER_IDENTITY = {}
            _RERUN_SEED.clear()
            _INFRA_ATTEMPT.pop("routed_reason", None)
            _INFRA_ATTEMPT.pop("pin_notice_sent", None)
            for sig, handler in previous.items():
                signal.signal(sig, handler)


def _main_routed():
    """Run the command with its configured retries."""
    while True:
        try:
            try:
                return _main()
            finally:
                release_copy_reservation()
        except gate_admission.HealthyPlacementChanged:
            queue_stop()
            lane_mark(False)
            cleanup_attempt_stages()
            _GATE_JOB.clear()
        except InfraRetry:
            queue_stop()
            lane_mark(False)
            _GATE_JOB.clear()
            if _INFRA_ATTEMPT.get("single_attempt"):
                return 98
        except InfraTerminal:
            return 98


GRANTS = os.path.join(DATA, "grants")
GRANT_MAX_S = 300.0
GRANT_REFRESH_S = 5.0


def grant_path(token):
    if not re.fullmatch(r"g[0-9a-f]{16}", str(token or "")):
        return None
    return os.path.join(GRANTS, token + ".json")


def grant_row(grant, pid, now):
    """The holder's registration in LOCAL_RUN: the same row a placed job writes, so every admission of this caller
    counts the held CPU as a start-up charge on the host (pending_peak counts a row placed less than settle_s ago in
    full; the holder writes placed_at again every GRANT_REFRESH_S)."""
    row = dict(grant.get("row") or {})
    row.update(pid=pid, caller_hostname=socket.gethostname(), host=grant["host"], cpus=grant.get("cpus"), placed_at=now, state="placed",
               job="grant-" + grant["token"], grant=grant["token"], cmd="heavy grant " + grant["token"])
    return row


def grant_create(host, cpus, lr_info, hold_s, cfg, spawn=True):
    """Runner launch race: `heavy where --hold S` admitted a host: keep its place for at most
    S seconds (<= GRANT_MAX_S) under a token, until `heavy --grant TOKEN -- <cmd>` redeems it or the time ends. A
    detached holder process keeps a registration on this caller (a live pid holds the place; it ends with the
    process). stderr: `grant token=<t> host=<h> cpus=<c> expires_in=<s>`; the same in DATA/grants/<t>.json. The
    grant protects against this caller's other placements; the measured host (memory) is checked again
    at the launch. Returns the token or None (no host: nothing is held)."""
    try:
        seconds = max(1.0, min(GRANT_MAX_S, float(hold_s)))
    except (TypeError, ValueError):
        say("grant: --hold needs seconds; nothing held")
        return None
    if not host or host == LOCAL_HOST or outside_host(host):
        say("grant: no host was admitted; nothing held")
        return None
    if host == AGENT_HOME_HOST:
        warn("%s work uses live placement without a hold" % AGENT_HOME_HOST)
        return None
    token = "g" + os.urandom(8).hex()
    now = time.time()
    grant = {"token": token, "host": host, "cpus": cpus, "created": now, "expires": now + seconds,
             "caller": caller_name(cfg), "row": {k: v for k, v in (lr_info or {}).items() if k not in ("pid", "host", "placed_at", "state")}}
    os.makedirs(GRANTS, exist_ok=True)
    path = grant_path(token)
    write_json_atomic(path, grant)
    if spawn:
        try:
            proc = subprocess.Popen([sys.executable, os.path.realpath(__file__), "__grant-hold", token],
                                    stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                    close_fds=True, start_new_session=True)
            grant["holder_pid"] = proc.pid
            write_json_atomic(path, grant)
        except OSError as error:
            say("grant: holder did not start (%s); nothing held" % error)
            os.unlink(path)
            return None
    say("grant token=%s host=%s cpus=%s expires_in=%.0f" % (token, host, cpus, seconds))
    return token


def cmd_grant_hold(token, clock=None, sleep=None, rounds=None):
    """The holder: one registration in LOCAL_RUN while the grant file exists and has not expired."""
    clock, sleep = clock or time.time, sleep or time.sleep
    path = grant_path(token)
    if path is None:
        return 2
    reg = os.path.join(LOCAL_RUN, "grant-%s.json" % token)
    os.makedirs(LOCAL_RUN, exist_ok=True)
    n = 0
    try:
        while rounds is None or n < rounds:
            n += 1
            try:
                with open(path) as stream:
                    grant = json.load(stream)
            except (OSError, ValueError):
                break                                  # redeemed or removed
            now = clock()
            if now >= float(grant.get("expires") or 0):
                break
            write_json_atomic(reg, grant_row(grant, os.getpid(), now))
            sleep(min(GRANT_REFRESH_S, max(0.1, float(grant["expires"]) - now)))
    finally:
        for target in (reg,) + ((path,) if rounds is None else ()):
            try:
                if target == path:
                    with open(path) as stream:
                        if clock() < float(json.load(stream).get("expires") or 0):
                            continue           # not expired and not redeemed: leave it (only a hold of ours ends here)
                os.unlink(target)
            except (OSError, ValueError):
                pass
    return 0


def grant_redeem(token, clock=None):
    """`heavy --grant TOKEN`: the grant's host when it is valid (the holder's registration ends at once, so this job
    finds the held room), else None: an expired or unknown grant is a normal placement, never a failure."""
    clock = clock or time.time
    path = grant_path(token)
    try:
        with open(path) as stream:
            grant = json.load(stream)
    except (OSError, ValueError, TypeError):
        say("grant %s: unknown or already used; normal placement" % token)
        return None
    try:
        os.unlink(path)
    except OSError:
        say("grant %s: already used; normal placement" % token)
        return None
    pid = grant.get("holder_pid")
    if isinstance(pid, int) and pid > 0:
        try:                                   # only our holder: its command line names this token
            command = subprocess.run(["ps", "-p", str(pid), "-o", "command="], capture_output=True, text=True,
                                     timeout=5).stdout
            if "__grant-hold" in command and str(grant.get("token")) in command:
                os.kill(pid, signal.SIGTERM)
        except (OSError, subprocess.SubprocessError):
            pass
    try:
        os.unlink(os.path.join(LOCAL_RUN, "grant-%s.json" % grant.get("token")))
    except OSError:
        pass
    left = float(grant.get("expires") or 0) - clock()
    if left <= 0:
        say("grant %s: expired %.0fs ago; normal placement" % (token, -left))
        return None
    say("grant %s: host %s (held %.0fs, %.0fs left)" % (token, grant["host"], clock() - float(grant.get("created") or 0), left))
    return grant


def where_watchdog():
    # A separate process can enforce the deadline even if the caller disappears.
    read_fd, write_fd = os.pipe()
    parent = os.getpid()
    caller = os.getppid()
    child = os.fork()
    if child == 0:
        os.close(write_fd)
        for fd in (0, 1, 2):
            try:
                os.close(fd)
            except OSError:
                pass
        try:
            deadline = time.monotonic() + 90
            while True:
                ready, _, _ = select.select([read_fd], [], [], min(1, max(0, deadline - time.monotonic())))
                if ready:
                    break
                try:
                    os.kill(caller, 0)
                except ProcessLookupError:
                    os.kill(parent, signal.SIGKILL)
                    break
                if time.monotonic() >= deadline:
                    os.kill(parent, signal.SIGKILL)
                    break
        except OSError:
            pass
        os._exit(0)
    os.close(read_fd)
    return write_fd


def cli():
    code = standalone(sys.argv[1:])
    if code is not None:
        return code
    try:
        return dispatch()
    except (site_config.system().Invalid, fleet_config.ConfigError) as error:
        return site_config.system().cli_error(error)


def dispatch():
    import no_hosts
    state = no_hosts.state(os.path.dirname(INSTALLED_CONFIG), configured())
    args, own = sys.argv[1:], state != no_hosts.FLEET and no_hosts.own_command(sys.argv[1:])
    if own:
        args = own[0]
        os.environ.update(own[1])
    if args[:2] == ["project", "add"] or own and args[0] in ("host", "project"):
        import onboard
        return onboard.main(args, state)
    if args[:1] == ["demo"]:
        import onboard
        os.execv("/bin/sh", ["sh", onboard.DEMO, *args[1:]])
    if args[:1] == ["gate"]:
        import local_gate
        return local_gate.main(args[1:])
    if sys.argv[1:2] == ["runner-spec"]:
        if len(sys.argv) != 3:
            sys.exit("usage: heavy runner-spec HOST")
        print(json.dumps(runner_spec(sys.argv[2])))
        sys.exit(0)
    if state != no_hosts.FLEET:
        code = no_hosts.main(sys.argv[1:], state)
        if code is not None:
            return code
    watchdog_fd = where_watchdog() if sys.argv[1:2] == ["where"] else None
    try:
        return main()
    except site_config.system().NoConfig as error:
        import onboard
        raise SystemExit(onboard.tagged(onboard.no_machine(
            os.path.join(os.path.dirname(error.filename), site_config.system().NAME), state)))
    finally:
        if watchdog_fd is not None:
            os.close(watchdog_fd)


if __name__ == "__main__":
    sys.exit(cli())
