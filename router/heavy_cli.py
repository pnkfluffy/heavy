"""heavy's command line: a subcommand of TOOLS (Tool) or `heavy [where] [OPTIONS] [--] CMD` (Job), and the FLAGS
options with their environment twins (Flags). Options end at `--` or at the first word that is no option; a valued
option takes the next word and the last one wins. The `gate` callback of parse_flags reads GATE_FLAGS in place."""
from __future__ import annotations

from dataclasses import dataclass
from sys import maxsize as ANY
from typing import Callable, Literal, Union
from collections.abc import Mapping, Sequence

Arity = Literal["switch", "value", "pair"]
FLAGS: dict[str, tuple[str, Arity]] = {
    "-v": ("verbose", "switch"), "--verbose": ("verbose", "switch"),
    "--host": ("host", "value"), "--strict-host": ("strict_host", "switch"), "--avoid-host": ("avoid_hosts", "value"),
    "--os": ("os", "value"), "--queue-deadline": ("queue_deadline", "value"), "--retry-infra": ("retry_infra", "value"),
    "--class": ("cls", "value"), "--kind": ("kind", "value"), "--task": ("task", "value"), "-e": ("env", "pair"),
    "--needs": ("needs", "value"), "--requires": ("needs", "value"), "--suite": ("suite", "switch"),
    "--hold": ("hold", "value"), "--grant": ("grant", "value"), "--probe-run": ("probe_run", "switch"),
    "--ref": ("ref", "value"), "--git-state": ("git_state", "switch"), "--git-base": ("git_bases", "value"),
    "--remote-ref": ("remote_ref", "value"), "--input": ("inputs", "value"), "--lane": ("lane", "value"),
    "--long": ("long", "value"), "--proof": ("proof", "switch"), "--proof-max-age": ("proof_max_age", "value"),
    "--proof-fresh": ("proof_fresh", "switch"), "--local": ("local", "switch"), "-q": ("quiet", "switch"),
    "--install-all": ("install_all", "switch"), "--pull-changed": ("pull_changed", "switch"), "--quiet": ("quiet", "switch"),
    "--no-install": ("no_install", "switch"), "--services": ("services", "value"), "--pull": ("pulls", "value"),
    "--single-attempt": ("gate", "switch"), "--healthy-host": ("gate", "switch"), "--gate-wait-seconds": ("gate", "value")}
VALUED = frozenset(flag for flag, (_, arity) in FLAGS.items() if arity != "switch")
GATE_FLAGS = frozenset(flag for flag, (field, _) in FLAGS.items() if field == "gate")

ToolName = Literal["long-report", "config-check", "config", "seed-marker", "help", "runner-inventory", "gate-capacity",
                   "status", "log", "mirrors", "grant-hold", "pro-gc", "pro-warm", "ref-cleanup"]
TOOLS: dict[tuple[str, ...], tuple[ToolName, int, int]] = {
    ("long-report",): ("long-report", 1, ANY), ("config-check",): ("config-check", 1, ANY), ("help",): ("help", 1, ANY),
    ("config", "show"): ("config", 2, ANY), ("config", "sources"): ("config", 2, ANY), ("-h",): ("help", 1, ANY),
    ("seed-marker",): ("seed-marker", 1, ANY), ("--help",): ("help", 1, ANY), ("status",): ("status", 1, ANY),
    ("--runner-inventory",): ("runner-inventory", 1, ANY), ("gate-capacity",): ("gate-capacity", 1, ANY),
    ("log",): ("log", 1, ANY), ("mirrors",): ("mirrors", 1, ANY), ("__grant-hold",): ("grant-hold", 2, 2),
    ("__pro-gc",): ("pro-gc", 1, ANY), ("__pro-warm",): ("pro-warm", 4, ANY), ("__ref-cleanup",): ("ref-cleanup", 1, 1)}


@dataclass(frozen=True)
class Tool:
    """A subcommand; args are the words after its first word."""
    kind: Literal["tool"]
    name: ToolName
    args: tuple[str, ...]


@dataclass(frozen=True)
class Job:
    """A command to place and run; dry for `heavy where`. argv still starts with heavy's options."""
    kind: Literal["job"]
    dry: bool
    argv: tuple[str, ...]


Command = Union[Tool, Job]


class Usage(Exception):
    """A wrong job option; flag names it."""

    def __init__(self, flag: str, message: str) -> None:
        super().__init__(message)
        self.flag: str = flag


@dataclass(frozen=True)
class Flags:
    """The job options after their environment twins. *_flags: the placement asks to audit."""
    host: str | None
    strict_host: bool
    avoid_hosts: frozenset[str]
    os: str | None
    retry_infra: str | None
    cls: str | None
    kind: str | None
    task: str | None
    needs: frozenset[str]
    suite: bool
    hold: str | None
    grant: str | None
    probe_run: bool
    ref: str | None
    git_state: bool
    git_bases: tuple[str, ...]
    remote_ref: str | None
    inputs: tuple[str, ...]
    lane: str | None
    long: str | None
    proof: bool
    proof_max_age: str | None
    proof_fresh: bool
    local: bool
    install_all: bool
    pull_changed: bool
    no_install: bool
    services: tuple[str, ...]
    pulls: tuple[str, ...]
    env: Mapping[str, str]
    quiet: bool
    verbose: bool
    placement_flags: frozenset[str]
    darwin_flags: frozenset[str]
    deadline_flags: frozenset[str]


def parse_command(argv: Sequence[str]) -> Command:
    """The subcommand that argv names, else a job."""
    row = TOOLS.get(tuple(argv[:2])) or TOOLS.get(tuple(argv[:1]))
    if row is not None and row[1] <= len(argv) <= row[2]:
        return Tool("tool", row[0], tuple(argv[1:]))
    dry = tuple(argv[:1]) == ("where",)
    return Job("job", dry, tuple(argv[1:] if dry else argv))


def read_options(argv: Sequence[str], gate: Callable[[str, list[str]], object]
                 ) -> tuple[dict[str, list[str]], frozenset[str], list[str]]:
    """-> ({field: values in order}, the flags given, the command). Raises Usage at the first wrong option."""
    words, given, seen = list(argv), dict[str, list[str]](), set[str]()
    while words and words[0].startswith("-"):
        flag = words.pop(0)
        if flag == "--":
            break
        if flag not in FLAGS:
            raise Usage(flag, f"unknown option {flag} (see heavy --help)")
        field, arity = FLAGS[flag]
        seen.add(flag)
        if field == "gate":
            gate(flag, words)
            continue
        if arity != "switch" and not words:
            raise Usage(flag, f"{flag} needs a value")
        value = "" if arity == "switch" else words.pop(0)
        if arity == "pair" and "=" not in value:
            raise Usage(flag, f"{flag} needs NAME=VALUE")
        given.setdefault(field, []).append(value)
    return given, frozenset(seen), words


def split(values: Sequence[str], *, strip: bool) -> tuple[str, ...]:
    """The comma-separated items of values, empty items dropped."""
    items = (item.strip() if strip else item for value in values for item in value.split(","))
    return tuple(item for item in items if item)


def parse_flags(argv: Sequence[str], env: Mapping[str, str], prog: str, gate: Callable[[str, list[str]], object]
                ) -> tuple[Flags, list[str]]:
    """-> (the job's options, its command)."""
    given, seen, command = read_options(argv, gate)

    def last(field: str, default: str | None = None) -> str | None:
        return given[field][-1] if field in given else default

    def many(field: str) -> tuple[str, ...]:
        return tuple(given.get(field, ()))

    env_os = (env.get("COMPUTE_OS") or "").strip().lower() or None
    oses = [value.strip().lower() for value in many("os")]
    env_strict = env.get("COMPUTE_STRICT_HOST") == "1"
    env_avoid = frozenset(split([env.get("COMPUTE_AVOID_HOSTS") or "", env.get("COMPUTE_AVOID_HOST") or ""], strip=True))
    flags = Flags(
        host=last("host"), strict_host=env_strict or "strict_host" in given,
        avoid_hosts=env_avoid | {value.strip() for value in many("avoid_hosts")}, os=oses[-1] if oses else env_os,
        retry_infra=last("retry_infra", env.get("COMPUTE_RETRY_INFRA")),
        cls=last("cls", "browser" if prog in ("pw", "browser") else None), kind=last("kind"), task=last("task"),
        needs=frozenset(split(many("needs"), strip=True)), suite="suite" in given, hold=last("hold"), grant=last("grant"),
        probe_run="probe_run" in given or env.get("HEAVY_PROBE_RUN") == "1", ref=last("ref"),
        git_state="git_state" in given or "git_bases" in given, git_bases=many("git_bases"),
        remote_ref=last("remote_ref"), inputs=many("inputs"), lane=last("lane"), long=last("long"),
        proof="proof" in given, proof_max_age=last("proof_max_age"), proof_fresh="proof_fresh" in given,
        local="local" in given, install_all="install_all" in given, pull_changed="pull_changed" in given,
        no_install="no_install" in given, services=split(many("services"), strip=False), pulls=many("pulls"),
        env={name: value for name, value in (pair.split("=", 1) for pair in many("env"))}, quiet="quiet" in given,
        verbose="verbose" in given,
        placement_flags=(seen & {"--host", "--strict-host", "--avoid-host"}) | {name for name, on in (("COMPUTE_STRICT_HOST", env_strict),
                                                                          ("COMPUTE_AVOID_HOSTS", bool(env_avoid))) if on},
        darwin_flags=frozenset(name for name, on in (("COMPUTE_OS=darwin", env_os == "darwin"),
                                                     ("--os darwin", "darwin" in oses)) if on),
        deadline_flags=(seen & {"--queue-deadline"}) | ({"COMPUTE_QUEUE_DEADLINE_S"} & set(env)))
    return flags, command
