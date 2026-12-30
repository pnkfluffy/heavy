"""An agent's whole project test suite: recognize it, plan its split, and join its two parts.

The Mac runs the suite. The home host runs the test files with a platform condition in the same command, through
`heavy --local`. A suite that needs something only the home host has stays there. Python 3.9, standard library only."""
from __future__ import annotations

import contextlib
import json
import math
import os
import re
import subprocess
import sys
import time
from collections.abc import Callable
from typing import NamedTuple, cast

LEASE_S = 40            # most short SSH drops survive; with the 10 s held poll a killed caller ends the Mac run within 60 s
PLAIN = re.compile(r"[\w ./=:@+-]+")
WRAPPER = re.compile(r"^(?:nice(?: -n \d+)? )?(?:(?:\S*/)?(?:sh|bash|node|python3?) (?=[^-]))?(?:\./)?")
SHARD = re.compile(r" --shard[= ][1-9]\d*/\d+")
VITEST = re.compile(
    r"(?:(?:npx|pnpm|yarn) )?(?:\S*/)?vitest(?:\.mjs)? run(?: --(?:no-color|color|silent|passWithNoTests|no-file-parallelism"
    r"|reporter[= ](?:default|verbose|dot|basic|tree|hanging-process)"
    r"|(?:maxWorkers|minWorkers|pool|testTimeout|hookTimeout|teardownTimeout|retry)[= ]\w+))*")
TEST_FILE = re.compile(r"(?!.*(?:^|/)(?:fixtures|testdata|data)/)(?:.*/)?(?:test_[^/]+\.py|[^/]+\.(?:test|spec)\.[cm]?[jt]sx?)")
TEST_CODE = re.compile(r"(?:^|/)(?:tests?|specs?|__tests__)/")
PLATFORM = (r"""((process|sys)\.platform|platform\(\)|os\.type\(\)|platform\.system\(\)) *([!=]==?|\.startswith\() *['"]([Ll]inux|[Dd]arwin)"""
            r"""|['"]([Ll]inux|[Dd]arwin)['"] *[!=]==? *((process|sys|os)\.platform|platform\.system)""")
CODE = ("--", "*.py", *("*.%s%ss%s" % (m, k, x) for m in ("", "c", "m") for k in "jt" for x in ("", "x")))
ENV_READ = r"""(env\.|environ(\.get)?[[(] *['"]|getenv\( *['"]|env\[ *['"])[A-Z][A-Z0-9_]+"""
SHELL_READ = re.compile(r"\$\{?([A-Z][A-Z0-9_]+)")
# Vitest and Node read these though no test names them. Every worker shell has the two exceptions, for its proxy.
RUNTIME_ENV = re.compile(r"CI|VITE_\w+|NODE_(?!EXTRA_CA_CERTS$|TLS_REJECT_UNAUTHORIZED$)\w+")
COMMON_ENV = re.compile(     # in every agent shell, or set by the runners on both hosts
    r"(?:PATH|HOME|USER|LOGNAME|SHELL|TERM|PWD|OLDPWD|SHLVL|LANG|TZ|TMPDIR|EDITOR|VISUAL|PAGER"
    r"|DISPLAY|HOSTNAME|VIRTUAL_ENV|PYTHONPATH|(?:NO|FORCE)_?COLOR|COLORTERM|PYTHON_CPU_COUNT|GOMAXPROCS"
    r"|(?:LC|XDG|HEAVY|COMPUTE|SSH|GIT|NPM|npm|CLAUDE|CODEX|AGY|GEMINI|ANTIGRAVITY|OTEL|SYSTEMD|DBUS|INVOCATION"
    r"|JOURNAL|VITEST_MAX|TERM_PROGRAM|PYTHONDONTWRITE)\w*|_)")
REBUILT = re.compile(r"(?:.*/)?(?:node_modules|__pycache__|\.\w+_cache|\.venv|venv|\.claude|\.vitest|\.cache|\.DS_Store)/?")


class Suite(NamedTuple):
    """here: the test files that depend on the platform; each moved shard runs them all, so no shard depends on where
    another one ran. skip: the argv words that leave them out on the Mac, for an unsharded vitest only (a shard must
    keep its cut of the files). local: the command that runs them on the home host."""
    here: list[str]
    skip: list[str]
    local: list[str]


def split_of(saved: object) -> Suite | None:
    """The split that a re-exec of heavy carries as JSON."""
    return Suite(*cast("list[list[str]]", saved)) if saved else None


def _git(tree: str, *args: str) -> list[str]:
    """The output lines; grep's exit 1 is no match. A Git fault raises: the caller keeps the suite at home."""
    done = subprocess.run(["git", "-C", tree, *args], capture_output=True, text=True, errors="replace", timeout=10)
    if done.returncode > 1:
        done.check_returncode()
    return done.stdout.splitlines()


def _read(tree: str, name: str) -> str:
    try:
        with open(os.path.join(tree, name), encoding="utf-8", errors="replace") as stream:
            return stream.read()
    except FileNotFoundError:
        return ""


def _normal(command: str) -> str:
    return WRAPPER.sub("", re.sub(r" --files \{files\}.*| \{files\}.*", "", command))


def recognize(cmd: str, tree: str) -> tuple[list[str], bool] | None:
    """(the runner of single test files, whether --exclude works) when cmd is the project's own suite command, an unfiltered
    `vitest run` of a vitest project, or one shard of either; None for every other command."""
    factory = json.loads(_read(tree, ".ci/factory.json") or "{}")
    uses = factory.get("tests", {})
    own = [suite.get("run") or uses.get(suite.get("use"), {}).get("command", ())
           for suite in factory.get("batch", {}).get("suites", ()) if not suite.get("trees")]
    text = " ".join(cmd.split())
    if text == "npm test":
        text = json.loads(_read(tree, "package.json") or "{}").get("scripts", {}).get("test", "")
    base = _normal(SHARD.sub("", text, count=1))
    if not PLAIN.fullmatch(text) or base not in {_normal(" ".join(words)) for words in own} and not (
            VITEST.fullmatch(base) and "vitest-json" in {spec.get("adapter") for spec in uses.values()}):
        return None
    single = ["npx", "vitest", "run", "{files}"] if VITEST.fullmatch(base) else next(
        (spec["command"] for spec in uses.values() if "{files}" in spec.get("command", ())), [])
    return single, VITEST.fullmatch(_normal(" ".join(cmd.split()))) is not None


def platform_tests(tree: str) -> list[str]:
    """Test files with a condition on the platform, and test files that import a test helper with one. A file too many
    is safe: it then runs on the home host, as the whole suite did before."""
    found: set[str] = set()
    pattern: str | list[str] = PLATFORM
    while pattern:
        new = set(_git(tree, "grep", "-lE", "--untracked", str(pattern), *CODE)) - found
        found |= new
        helpers = [os.path.basename(name).split(".")[0] for name in new if TEST_CODE.search(name) and not TEST_FILE.fullmatch(name)]
        pattern = helpers and r"(from|import|require\().*\b(%s)(\.[cm]?[jt]sx?)?\b" % "|".join(sorted(map(re.escape, helpers)))
    return sorted(filter(TEST_FILE.fullmatch, found))


def bound(tree: str, cmd: str, env: dict[str, str], stray: tuple[str, ...]) -> str | None:
    """What the suite needs that only this caller or this tree has: names only, never a value. stray: how the names of
    the project's own caches start, which each run makes again."""
    scripts = "\n".join(_read(tree, word) for word in cmd.split() if os.path.isfile(os.path.join(tree, word)))
    read = {re.split(r"[^A-Z0-9_]+", hit)[-1] for hit in _git(tree, "grep", "-ohE", "--untracked", ENV_READ, *CODE)}
    read |= set(SHELL_READ.findall(scripts))
    names = sorted(name for name, value in env.items() if value and (
        RUNTIME_ENV.fullmatch(name) or name in read and not COMMON_ENV.fullmatch(name)))
    if names:
        return "the suite reads caller variables: " + ", ".join(names)
    ignored = [name for name in _git(tree, "ls-files", "-oi", "--exclude-standard", "--directory")
               if not REBUILT.fullmatch(name) and not os.path.basename(name.rstrip("/")).startswith(stray) and (name[-1] != "/" or any(files for _, _, files in os.walk(os.path.join(tree, name))))]
    quoted = r"""['"`/](%s)['"`/]""" % "|".join(re.escape(name.rstrip("/")) for name in ignored)
    hits = _git(tree, "grep", "-ohE", "--untracked", quoted, *CODE, "*.sh") if ignored else []
    return "the suite names git-ignored files: " + ", ".join(sorted({hit[1:-1] for hit in hits})) if hits else None


def plan(cmd: str, tree: str, env: dict[str, str], stray: tuple[str, ...] = ()) -> tuple[Suite | None, str | None]:
    """(the split, None) for a whole suite that may move; (None, why) for one that must stay; (None, None) for any
    other command. Every fault keeps the suite at home."""
    try:
        known = recognize(cmd, tree) if os.path.samefile(os.getcwd(), tree) else None
        if known is None:
            return None, None
        single, excludes = known
        why = bound(tree, cmd, env, stray)
        here = platform_tests(tree)
    except (OSError, ValueError, AttributeError, TypeError, subprocess.SubprocessError) as error:
        return None, "the suite check failed: %s" % type(error).__name__
    if here and not single:
        why = why or "the suite has platform-bound tests and .ci/factory.json names no command for single test files"
    skip = [word for name in here for word in ("--exclude", name)] if excludes else []
    return (None, why) if why else (Suite(here, skip, [part for word in single for part in (here if word == "{files}" else [word])]), None)


def header(suite: Suite | None, argv: list[str], shell: bool) -> dict[str, object]:
    """The runner header of a moved suite: a short lease, and the Mac's command without the platform-bound files."""
    if not suite:
        return {}
    return {"lease_s": LEASE_S, "argv": [" ".join(argv + suite.skip)] if shell else argv + suite.skip}


class WayHome(NamedTuple):
    """by: when the bounded wait for a Mac ends. room: claims the suite's share of the home host, or says what it lacks."""
    by: float
    room: Callable[[], str | None]
    noted: dict[str, float]


def wait_left(way: WayHome | None, started: float, queue: object, note: Callable[[str, dict[str, float]], None]) -> float:
    """Seconds a waiting job may still sleep. A suite whose bounded wait is over leaves the queue, and the next pass of
    this process runs it here with --local; without room here it waits on, for a Mac or for room."""
    from remote.gate_admission import HealthyPlacementChanged
    left = way.by - time.time() if way else math.inf
    if way is None or left > 0:
        return left
    if lacks := way.room():
        note("all Macs full and no room here for the suite (%s); waiting" % lacks, way.noted)
        return math.inf
    with contextlib.suppress(Exception):
        getattr(queue, "_drop")(failed=False)
    sys.stderr.write("[heavy] all Macs full for %.0f s: the suite runs here\n" % (time.time() - started))
    sys.argv.insert(1, "--local")
    raise HealthyPlacementChanged()


def finish(suite: Suite | None, heavy: str, extra: dict[str, str], host: str, home: str, status: int, backend: object) -> int:
    """Run the platform-bound files here, say how many files ran where, and answer red when either part is red. After a
    caller signal nothing more starts."""
    if not suite or getattr(backend, "caller_end", None):
        return status
    local = 0
    if suite.here:
        from rerun import _die_with_parent
        env = dict(os.environ, **extra, HEAVY_INFRA_CONTEXT="", HEAVY_REEXEC_COUNT="", HEAVY_REEXEC_QUEUED_AT="")
        local = subprocess.run([sys.executable, heavy, "--local", "--", *suite.local], env=env, preexec_fn=_die_with_parent).returncode
    counts = re.findall(rb"Test Files .*\((\d+)\)", re.sub(rb"\x1b\[[0-9;]*m", b"", getattr(backend, "output_tail", b"")))
    print("[heavy] whole suite: %s on %s (exit %d), %d platform-bound files on %s (exit %d)" % (
        "%d files" % int(counts[-1]) if counts else "the suite", host, status, len(suite.here), home, local), flush=True)
    return status or local
