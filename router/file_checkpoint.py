"""When a cached read of a log may resume instead of reading the whole file again.

A checkpoint holds the stat of the file when it was read (dev, ino, size, mtime_ns, ctime_ns), the wall time just
before that stat, the offset the reader parsed up to, and SHA-256 digests of the first 4 KiB and of the 64 bytes
before that offset. The same rule is in watcher/jsonl-tail.mjs.

The cache is reused without reading when the stat is unchanged and the file was last changed more than RACY_NS
before the checkpoint (Git's racily-clean rule): a later write gets a later timestamp even on a 1 s or 2 s clock,
and utime cannot reset ctime. A same-size change of the stat means a write that did not append, so the cache is
dropped. Otherwise (the file grew, or the stamp is too close to the checkpoint) the head and the bytes before the
offset must still match.

What this cannot see without reading the whole file: an edit in the middle that leaves the head and the 64 bytes
before the offset alone, in a file that also grew or within RACY_NS of the checkpoint. The cached logs are
append-only: jobs.log and jobs-timing.log are appended by heavy.py and rotated by rename (log_rotation.py), and
tests/test_cleanup_log_rotation.py fails on code that opens them to rewrite. landings.jsonl is written by the land
tools outside this repository, which must keep the same contract.
"""
import hashlib
import os
import time
from typing import IO, TypedDict

from typed import object_list, object_map

RACY_NS = 2 * 10 ** 9
HEAD_BYTES = 4096
SUFFIX_BYTES = 64
KEYS = {"stamp", "offset", "seen", "head", "suffix"}
Checkpoint = TypedDict("Checkpoint", {"stamp": list[int], "seen": int, "offset": int, "head": str, "suffix": str})


def observe(stream: IO[bytes]) -> tuple[os.stat_result, int]:
    """(stat, wall time in ns taken just before the stat) of an open file."""
    seen = time.time_ns()
    return os.fstat(stream.fileno()), seen


def _digest(stream: IO[bytes], start: int, end: int) -> str:
    stream.seek(start)
    return hashlib.sha256(stream.read(end - start)).hexdigest()


def checkpoint(stream: IO[bytes], stat: os.stat_result, seen: int, offset: int) -> Checkpoint:
    """A JSON-ready checkpoint of bytes [0, offset) of stream; stat and seen come from observe()."""
    return Checkpoint(stamp=[stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns], seen=seen,
                      offset=offset, head=_digest(stream, 0, min(HEAD_BYTES, offset)),
                      suffix=_digest(stream, max(0, offset - SUFFIX_BYTES), offset))


def resumable(stream: IO[bytes], stat: os.stat_result, saved: object) -> bool:
    """True when bytes [0, saved offset) of stream are still the bytes the checkpoint saved was taken from. saved
    must have every key of a checkpoint; its stamp, offset and seen must be ints (a bool is not)."""
    fields = object_map(saved)
    values = [*object_list(fields["stamp"]), fields["offset"], fields["seen"]] if KEYS <= fields.keys() else []
    numbers = [value for value in values if type(value) is int]
    if len(numbers) != 7 or len(values) != 7:
        return False
    dev, ino, size, mtime, ctime, offset, seen = numbers
    if (dev, ino) != (stat.st_dev, stat.st_ino) or not 0 <= offset <= stat.st_size or size > stat.st_size:
        return False
    unchanged = (mtime, ctime) == (stat.st_mtime_ns, stat.st_ctime_ns)
    if size == stat.st_size and (not unchanged or max(mtime, ctime) + RACY_NS <= seen):
        return unchanged
    current = checkpoint(stream, stat, seen, offset)
    return (current["head"], current["suffix"]) == (fields["head"], fields["suffix"])
