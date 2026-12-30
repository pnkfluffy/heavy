"""Select tests from the paths named in their own source. The scan reads text and follows neither imports nor PR code."""
from __future__ import annotations

import ast
import posixpath
import re
from collections.abc import Callable, Iterable, Iterator

LITERAL = re.compile(r'''(['"])((?:(?!\1)[^\\\n])*)\1''')
SEPARATOR = re.compile(r'\s*[,/]\s*\Z')
IMPORT = re.compile(r'''(?:\bfrom|\bimport\s*\(|\bimport|\brequire\s*\()\s*(['"])(\.{1,2}(?:/[^'"\n]*)?)\1''')
MODULE = re.compile(r'''\bimport_module\(\s*(['"])([\w.]+)\1''')
NODE_EXTENSIONS = ('.js', '.mjs', '.cjs', '.json')
NAME = re.compile(r'[A-Za-z0-9_][A-Za-z0-9_.-]*\.(?:mjs|cjs|js|sh|py|json)\b')
RUN = 6


def literal_runs(text: str) -> list[list[str]]:
    runs: list[list[str]] = []
    end = 0
    for match in LITERAL.finditer(text):
        if not runs or not SEPARATOR.match(text[end:match.start()]):
            runs.append([])
        runs[-1].append(match.group(2))
        end = match.end()
    return runs


def node_candidates(path: str) -> list[str]:
    path = posixpath.normpath(path)
    extensions = [] if path.endswith('.') else [path + ext for ext in NODE_EXTENSIONS]
    return [path, *extensions, *(posixpath.join(path, 'index' + ext) for ext in NODE_EXTENSIONS)]


def dotted(name: str) -> list[str]:
    parts = name.split('.')
    return ['.'.join(parts[:end]) for end in range(1, len(parts) + 1)]


def _from_imports(node: ast.ImportFrom, folder: str) -> Iterator[str]:
    names = [(node.module + '.' if node.module else '') + alias.name for alias in node.names]
    if node.module:
        names.append(node.module)
    if not node.level:
        yield from (prefix for name in names for prefix in dotted(name))
        return
    for _ in range(node.level - 1):
        folder = posixpath.dirname(folder)
    base = folder.replace('/', '.')
    prefix = f'/{base}.' if base else '/'
    yield from (prefix + name for name in names)
    if base:
        yield '/' + base


def python_imports(path: str, text: str) -> Iterator[str]:
    """Dotted imports, with a leading slash for relative imports resolved from the root."""
    try:
        tree = ast.parse(text)
    except Exception:       # SyntaxError, and RecursionError or MemoryError for deep nesting in a PR's file
        return
    folder = posixpath.dirname(path)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            yield from (prefix for alias in node.names for prefix in dotted(alias.name))
        elif isinstance(node, ast.ImportFrom):
            yield from _from_imports(node, folder)


def _ancestors(folder: str) -> Iterator[str]:
    while folder:
        yield folder
        folder = posixpath.dirname(folder)


def _literal_paths(folder: str, text: str) -> tuple[list[str], list[str]]:
    names: list[str] = []
    folders: list[str] = []
    for run in literal_runs(text):
        for start in range(len(run)):
            for end in range(start + 1, min(len(run), start + RUN) + 1):
                parts = run[start:end]
                if all(part in ('', '.', '..') for part in parts) or any('\0' in part for part in parts):
                    continue
                paths = posixpath.join(folder, *parts), posixpath.join(*parts)
                names.extend(paths)
                if end == len(run):
                    folders.extend(paths)
    return names, folders


class Index:
    """The files of one tree, their folders and their Python module names."""

    def __init__(self, files: Iterable[str]) -> None:
        self.files: frozenset[str] = frozenset(files)
        self.folders: dict[str, set[str]] = {}
        self.modules: dict[str, set[str]] = {}
        for path in self.files:
            for folder in _ancestors(posixpath.dirname(path)):
                self.folders.setdefault(folder, set()).add(path)
            if path.endswith('.py'):
                parts = path[:-3].split('/')
                parts = parts[:-1] if parts[-1] == '__init__' else parts
                for start in range(len(parts)):
                    self.modules.setdefault('.'.join(parts[start:]), set()).add(path)
                self.modules.setdefault('/' + '.'.join(parts), set()).add(path)

    def named(self, test: str, text: str) -> set[str]:
        folder = posixpath.dirname(test)
        ancestors = set(_ancestors(folder))
        python = test.endswith('.py')
        out = {test}
        names, folders = _literal_paths(folder, text)
        if python:
            modules = {*python_imports(test, text), *(part for match in MODULE.finditer(text) for part in dotted(match[2]))}
            out.update(path for module in modules for path in self.modules.get(module, ()))
            names.extend(posixpath.join(folder, match[0]) for match in NAME.finditer(text))
        for match in IMPORT.finditer(text):
            names.extend(node_candidates(posixpath.join(folder, match.group(2))))
        out.update(self.files.intersection(map(posixpath.normpath, names)) - ancestors)
        out.update(path for name in set(map(posixpath.normpath, folders)) - ancestors for path in self.folders.get(name, ())
                   if not (python and path.endswith('.py')))
        return out


def affected(tests: Iterable[str], changed: Iterable[str], read: Callable[[str], str | None],
             files: Iterable[str]) -> list[str]:
    """The tests whose own text names a changed path."""
    paths = set(changed)
    index = Index(paths.union(files))
    return [test for test in tests if index.named(test, read(test) or '') & paths]
