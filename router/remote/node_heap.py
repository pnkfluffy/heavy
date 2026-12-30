"""Size the job's default V8 old-space heap on the machine that runs it.

A plug lease guest pastes this file too and runs it on the python3 of its VM, which may be older than 3.9, so the
annotations that subscript a builtin or a collections.abc type at definition time stay in quotes."""
import math
import os
from pathlib import Path
import shlex
import subprocess
import sys
from collections.abc import MutableMapping
from contextlib import suppress
from typing import Optional


NODE_HEAP_MARK = "# Node heap helper embedded by Heavy."
MIB = 1024 ** 2


def embed_node_heap(source: str) -> str:
    if source.count(NODE_HEAP_MARK) != 1:
        raise ValueError("expected one Node heap helper marker")
    return source.replace(NODE_HEAP_MARK, Path(__file__).read_text(), 1)


def machine_memory_bytes() -> Optional[int]:
    """Return physical RAM bounded by the cgroup limits inherited by a Linux lease."""
    limits: list[int] = []
    with suppress(OSError, ValueError, subprocess.SubprocessError):
        if sys.platform == "darwin":
            limits.append(int(subprocess.check_output(
                ["/usr/sbin/sysctl", "-n", "hw.memsize"], timeout=2)))
        else:
            limits.append(os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE"))
    if sys.platform.startswith("linux"):
        limits.extend(cgroup_memory_limits())
    return min((limit for limit in limits if limit > 0), default=None)


def cgroup_memory_limits() -> "list[int]":
    """The memory limits of this process's cgroup and of each cgroup above it, v1 and v2."""
    try:
        memberships = Path("/proc/self/cgroup").read_text().splitlines()
    except OSError:
        memberships = []
    limits: list[int] = []
    for row in memberships:
        parts = row.split(":", 2)
        if len(parts) != 3:
            continue
        _, controllers, group = parts
        if controllers and "memory" not in controllers.split(","):
            continue
        root = Path("/sys/fs/cgroup/memory" if controllers else "/sys/fs/cgroup")
        filename = "memory.limit_in_bytes" if controllers else "memory.max"
        leaf = root / group.lstrip("/")
        for folder in (leaf, *leaf.parents):
            if folder != root and root not in folder.parents:
                break
            with suppress(OSError, ValueError):
                limits.append(int((folder / filename).read_text()))
    return limits


def default_node_heap(env: "MutableMapping[str, str]", memory_max_gib: object = None, *, budget_gib: object = None) -> None:
    """Use the actual job cap when present, otherwise the job budget and local RAM."""
    options = env.get("NODE_OPTIONS", "")
    try:
        flags = shlex.split(options)
    except ValueError:
        return  # Let Node report malformed caller options.
    heap_flags = {"--max-old-space-size", "--max-old-space-size-percentage"}
    if any(flag.partition("=")[0].replace("_", "-") in heap_flags for flag in flags):
        return
    if type(memory_max_gib) is int and memory_max_gib > 0:
        heap_mib = memory_max_gib * 768
    else:
        budget = budget_gib if (type(budget_gib) is int or type(budget_gib) is float) and math.isfinite(budget_gib) else 4
        heap_mib = int(max(4, budget) * 1024)
        if (ram_bytes := machine_memory_bytes()) is not None:
            heap_mib = min(heap_mib, ram_bytes * 3 // (4 * MIB))
        if not heap_mib:
            return
    default = "--max-old-space-size=%d" % heap_mib
    env["NODE_OPTIONS"] = default + " " + options if options else default
