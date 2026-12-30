"""Read-only views of a project tree: a folder on disk, a commit of a Git repo, or a branch on GitHub."""
from __future__ import annotations

import json
import subprocess
from collections.abc import Callable, Sequence
from functools import cache
from pathlib import Path, PurePosixPath
from typing import Protocol, TypedDict, Union, cast, final

Json = Union[None, bool, int, float, str, list["Json"], dict[str, "Json"]]
_GitHubFile = TypedDict('_GitHubFile', {'path': str, 'type': str})
_GitHubTree = TypedDict('_GitHubTree', {'tree': list[_GitHubFile], 'truncated': bool})


class Tree(Protocol):
    @property
    def label(self) -> str: ...
    def exists(self, rel: str) -> bool: ...
    def read(self, rel: str) -> str | None: ...
    def files(self) -> list[str]: ...


class TreeError(Exception):
    pass


@final
class FolderTree:
    def __init__(self, root: str | Path) -> None:
        if not (folder := Path(root)).is_dir():
            raise TreeError('not a folder: ' + str(folder))
        self.root, self.label = folder, str(folder)

    def _path(self, rel: str | PurePosixPath) -> Path:
        rel = PurePosixPath(rel)
        if rel.is_absolute() or '..' in rel.parts:
            raise TreeError('path leaves the tree: ' + str(rel))
        return self.root.joinpath(*rel.parts)

    def exists(self, rel: str | PurePosixPath) -> bool:
        return self._path(rel).exists()

    def read(self, rel: str | PurePosixPath) -> str | None:
        try:
            return self._path(rel).read_text()
        except FileNotFoundError:
            return None

    def files(self) -> list[str]:
        return sorted(rel.as_posix() for path in self.root.rglob('*')
                      if (rel := path.relative_to(self.root)).parts[0] not in ('.git', 'node_modules') and path.is_file())


def _command(args: Sequence[str], error: str | None = None, timeout: float | None = None) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    if result.returncode and error is not None:
        raise TreeError(result.stderr.strip() or error)
    return result


def git_blob(repo: str | Path, ref: str, path: str | PurePosixPath, timeout: float | None = None) -> str | None:
    result = _command(['git', '-C', str(repo), 'show', f'{ref}:{path}'], timeout=timeout)
    return None if result.returncode else result.stdout


class _IndexedTree:
    def __init__(self, load: Callable[[], list[str]]) -> None:
        self._load: Callable[[], list[str]] = cache(load)

    def files(self) -> list[str]:
        return self._load()

    def exists(self, rel: str | PurePosixPath) -> bool:
        return listed(self.files(), rel)


@final
class GitTree(_IndexedTree):
    def __init__(self, repo: str | Path, ref: str) -> None:
        self.repo = str(repo)
        try:
            self.commit = self._git('rev-parse', '--verify', ref + '^{commit}').strip()
        except TreeError as error:
            raise TreeError('unknown ref ' + ref + ' in ' + self.repo + ': ' + str(error))
        self.label = self.repo + '@' + self.commit[:12]
        super().__init__(self._index)

    def _git(self, *args: str) -> str:
        return _command(['git', '-C', self.repo, *args], f'git {args[0]} failed').stdout

    def _index(self) -> list[str]:
        return sorted(self._git('ls-tree', '-r', '--name-only', '-z', self.commit).split('\0')[:-1])

    def read(self, rel: str | PurePosixPath) -> str | None:
        return git_blob(self.repo, self.commit, rel)


def gh_api(*args: str) -> str:
    return _command(['gh', 'api', *args], 'gh api failed').stdout


@final
class GitHubTree(_IndexedTree):
    """A branch of a GitHub repository at its tip now, read through `gh api`: no checkout is needed."""

    def __init__(self, slug: str, branch: str) -> None:
        self.slug, self.commit = slug, gh_api(f'repos/{slug}/commits/heads/{branch}', '--jq', '.sha').strip()
        self.label = slug + '@' + self.commit[:12]
        super().__init__(self._index)

    def _index(self) -> list[str]:
        data = cast(_GitHubTree, json.loads(gh_api(f'repos/{self.slug}/git/trees/{self.commit}?recursive=1')))
        if data.get('truncated'):
            raise TreeError(self.label + ' has more files than one GitHub tree call returns; use a checkout')
        return sorted(item['path'] for item in data['tree'] if item['type'] == 'blob')

    def read(self, rel: str | PurePosixPath) -> str | None:
        if str(rel) in self.files():
            url = f'repos/{self.slug}/contents/{rel}?ref={self.commit}'
            return gh_api('-H', 'Accept: application/vnd.github.raw+json', url)
        return None


def listed(names: Sequence[str], rel: str | PurePosixPath) -> bool:
    path = str(rel).rstrip('/')
    return path in names or any(name.startswith(path + '/') for name in names)


def read_json(tree: Tree, rel: str) -> Json:
    if (text := tree.read(rel)) is None:
        raise TreeError(rel + ' is not in ' + tree.label)
    try:
        return cast(Json, json.loads(text))
    except ValueError as error:
        raise TreeError(rel + ' is not valid JSON: ' + str(error))
