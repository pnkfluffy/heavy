"""The router's JSON state files. read_object takes a missing, corrupt or non-object file as empty. write_atomic
replaces a file whole through a new temporary file beside it, so a reader sees the old file or the new one and never
a part. Python 3.9, standard library only."""
from __future__ import annotations

import contextlib
import json
import os
from typing import cast


def read_object(path: str) -> dict[str, object]:
    """The JSON object in the file at path; empty when the file is absent, unreadable or holds another JSON value."""
    try:
        with open(path) as stream:
            value = cast(object, json.load(stream))
    except (OSError, ValueError):
        return {}
    return cast("dict[str, object]", value) if isinstance(value, dict) else {}


def sync_folder(path: str) -> None:
    folder = os.open(path, os.O_RDONLY)
    try:
        os.fsync(folder)
    finally:
        os.close(folder)


def write_atomic(path: str, data: bytes, *, mode: int = 0o666, durable: bool = False, sync_parent: bool = True) -> None:
    """Replace path with data. The temporary file is new (mode before the umask, no link followed, its name does not
    end in .json) and a failed write removes it. A durable write syncs the file and, by default, its folder."""
    temporary = f"{path}.{os.getpid()}.{os.urandom(4).hex()}.tmp"
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC, mode)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            if durable:
                stream.flush()
                os.fsync(stream.fileno())
        os.replace(temporary, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        raise
    if durable and sync_parent:
        sync_folder(os.path.dirname(path))


def write_json(path: str, value: object) -> None:
    write_atomic(path, json.dumps(value).encode())
