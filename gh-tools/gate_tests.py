"""Select tests with the deployed gate and the base project file. Run commands from the PR tree with safe file names as individual arguments."""
from __future__ import annotations

import hashlib
import json
import math
import os
import posixpath
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import suppress
from fnmatch import fnmatchcase
from subprocess import CompletedProcess
from typing import Literal, NamedTuple, Protocol

import reach

TEST_FILES = ('test_*.py', '*.test.mjs', '*.test.js')
SELECTORS = {'import-graph': '', 'inputs': 'the PR gate holds no input proofs of main'}
TEST_SHARDS = 8
SHARD_SECONDS = 100
FILE_SECONDS = 5.0      # a file the gate has not timed, when the project file gives no fileSeconds
MAX_PATHS = 300
SAFE = re.compile(r'[A-Za-z0-9_][A-Za-z0-9_.-]*\Z')
FILE_MODES = {'100644', '100755'}
# The command prints one line per file: the position of the file among its arguments (from 1) and its seconds.
# A log is the PR's own output, so the gate reads numbers from it and no name.
TIMED = re.compile(r'^gate-tests: (\d{1,6}) exit -?\d+ in (\d{1,6}(?:\.\d+)?) s$', re.M)


class Plan(NamedTuple):
    shards: tuple[tuple[str, ...], ...]
    full: str           # why every test file runs, or ''
    rejected: tuple[str, ...]
    digest: str         # of the command and the files: another selection of the same trees is another verdict


def digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value).encode()).hexdigest()[:16]


class TreeGit(Protocol):
    def __call__(self, *args: str, text: Literal[False]) -> bytes: ...


def tree_files(git: TreeGit, tree: str) -> dict[str, str]:
    raw = git('ls-tree', '-r', '-z', '--full-tree', tree, text=False)
    out: dict[str, str] = {}
    for entry in filter(None, os.fsdecode(raw).split('\0')):
        meta, path = entry.split('\t', 1)
        mode, kind, oid = meta.split()
        if kind == 'blob' and mode in FILE_MODES:
            out[path] = oid
    return out


def cat_file(run: Callable[..., CompletedProcess[bytes]], git_dir: str | os.PathLike[str],
             oids: Sequence[str]) -> dict[str, str]:
    """{oid: text} for the blobs that decode as UTF-8, from one `git cat-file --batch`."""
    if not oids:
        return {}
    data = run(['git', '--git-dir', str(git_dir), 'cat-file', '--batch'], capture_output=True,
               input=''.join(oid + '\n' for oid in oids).encode(), timeout=300).stdout or b''
    out: dict[str, str] = {}
    at = 0
    while at < len(data):
        end = data.index(b'\n', at)
        header, at = data[at:end].split(), end + 1
        if len(header) == 3:
            size = int(header[2])
            with suppress(UnicodeDecodeError):
                out[header[0].decode()] = data[at:at + size].decode()
            at += size + 1
    return out


def test_files(roots: Iterable[str], files: Iterable[str]) -> list[str]:
    folders = {root.rstrip('/') for root in roots}
    return sorted(path for path in files if posixpath.dirname(path) in folders
                  and any(fnmatchcase(posixpath.basename(path), glob) for glob in TEST_FILES))


def every_test(changed: Sequence[str] | None, argv: Iterable[str], select: str = 'import-graph') -> str:
    """Why the diff runs every test file, or '' (an "inputs" selector always has a why: SELECTORS)."""
    if changed is None:
        return 'Git gave no diff'
    named = {posixpath.normpath(arg) for arg in argv}
    command_path = next((path for path in changed if path in named), None)
    if command_path is not None:
        return f'it changes the test command ({command_path})'
    return f'it changes {len(changed)} paths' if len(changed) > MAX_PATHS else SELECTORS[select]


def shards(tests: Sequence[str], price: Callable[[str], float]) -> tuple[tuple[str, ...], ...]:
    """Up to TEST_SHARDS lists of about SHARD_SECONDS each: the longest file first, onto the lightest list."""
    count = max(1, min(TEST_SHARDS, math.ceil(sum(map(price, tests)) / SHARD_SECONDS)))
    loads: list[tuple[float, list[str]]] = [(0.0, []) for _ in range(count)]
    for path in sorted(tests, key=lambda one: (-price(one), one)):
        index = min(range(count), key=lambda i: loads[i][0])
        load, paths = loads[index]
        loads[index] = load + price(path), paths
        paths.append(path)
    return tuple(tuple(sorted(paths)) for _, paths in loads if paths)


class TestSpec(NamedTuple):
    argv: tuple[str, ...]
    roots: tuple[str, ...]
    file_seconds: float
    os: str | None
    select: str


def plan(tests: TestSpec, files: Mapping[str, str], changed: Sequence[str] | None,
         read: Callable[[list[str]], Mapping[str, str]], seconds: Mapping[str, float]) -> Plan:
    found = test_files(tests.roots, files)
    full = every_test(changed, tests.argv, tests.select)
    if changed is not None and not full:
        texts = read([files[path] for path in found])
        found = reach.affected(found, changed, lambda test: texts.get(files[test]), files)
    safe = [path for path in found if all(SAFE.match(part) for part in path.split('/'))]
    return Plan(shards(safe, lambda path: float(seconds.get(path) or tests.file_seconds)), full,
                tuple(sorted(set(found) - set(safe))), digest([tests.argv, found]))


def refusal(planned: Plan) -> str:
    if not planned.rejected:
        return ''
    name = posixpath.basename(planned.rejected[0])
    return f'tests: rename {name if SAFE.fullmatch(name) else json.dumps(name)} (unsafe file name)'


def timings(log_text: str, files: Sequence[str]) -> dict[str, float]:
    return {files[position - 1]: float(match[2]) for match in TIMED.finditer(log_text)
            if 1 <= (position := int(match[1])) <= len(files)}
