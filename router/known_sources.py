"""Worktree name -> source path over the whole jobs.log history, with an incremental cache.

jobs.log rotates by rename to jobs.log.1 (router/log_rotation.py). The cache names the inode and offset it read up
to, so after a rotation the scan finishes jobs.log.1 from that offset and continues in the new jobs.log.
"""
from collections.abc import Callable
import contextlib
import json
import os
from typing import IO, Optional, cast

import file_checkpoint
import heavy
import io_state

KNOWN_SOURCES_CACHE_VERSION = 2


def _read_known_sources_cache(path: str, log: IO[bytes], log_stat: os.stat_result) -> Optional[dict[str, object]]:
    with contextlib.suppress(OSError, ValueError, TypeError, KeyError, RecursionError):
        with open(path, "rb") as stream:
            cache = cast("dict[str, object]", json.load(stream))
        sources = cache["map"]
        if (type(cache["version"]) is int and cache["version"] == KNOWN_SOURCES_CACHE_VERSION
                and isinstance(sources, dict) and (cache["offset"] or not sources)
                and all(isinstance(source, str) and source and cast("Callable[[str], str]", heavy.wt_name_for)(source) == name
                        for name, source in cast("dict[object, object]", sources).items())
                and file_checkpoint.resumable(log, log_stat, cache)):
            return cache
    return None


def known_sources() -> dict[str, str]:
    """Worktree name -> source over all of jobs.log.1 and jobs.log; the cache follows the rename to jobs.log.1."""
    path = os.path.join(heavy.DATA, "known-sources.cache")
    with contextlib.ExitStack() as files:
        logs: list[tuple[IO[bytes], os.stat_result, int]] = []
        for name in (os.fspath(heavy.LOG) + ".1", heavy.LOG):
            with contextlib.suppress(OSError):
                log = files.enter_context(open(name, "rb"))
                logs.append((log, *file_checkpoint.observe(log)))
        resume, sources, offset, cache = 0, dict[str, str](), 0, None
        for index in reversed(range(len(logs))):
            cache = _read_known_sources_cache(path, *logs[index][:2])
            if cache is not None:
                resume, sources, offset = index, cast("dict[str, str]", cache["map"]), cast(int, cache["offset"])
                break
        resumed_at = (resume, offset)
        ends: list[tuple[int, int]] = []
        for index, (log, _, _) in enumerate(logs[resume:], resume):
            offset = offset if index == resume else 0
            log.seek(offset)
            for line in log:
                if not line.endswith(b"\n"):
                    break
                offset += len(line)
                with contextlib.suppress(ValueError, RecursionError):
                    row = cast(object, json.loads(line.decode("utf-8")))
                    source = cast("dict[str, object]", row).get("worktree") if isinstance(row, dict) else None
                    if isinstance(source, str) and source:
                        sources[cast("Callable[[str], str]", heavy.wt_name_for)(source)] = source
            ends.append((index, offset))
        if ends:
            index, offset = next((end for end in reversed(ends) if end[1]), ends[-1])
            saved = file_checkpoint.checkpoint(*logs[index], offset)
            if (index, offset) != resumed_at or cache is None or cache["stamp"] != saved["stamp"]:
                with contextlib.suppress(OSError):
                    io_state.write_json(path, dict(saved, version=KNOWN_SOURCES_CACHE_VERSION, map=sources))
    return sources
