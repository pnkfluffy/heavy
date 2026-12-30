"""Find exact reverts: the gate runs them in the branch head pools, ahead of PR work."""
from __future__ import annotations

import re
from typing import Literal, Protocol


REVERTS = re.compile(r'^This reverts commit ([0-9a-f]{40})\.?$', re.M)


class _Git(Protocol):
    def __call__(self, *args: str, check: Literal[False]) -> str | None: ...


def reverted(git: _Git, branch: str, head: str, merge_tree: str) -> str | None:
    """Prove the named revert by ancestry and by its exact merge tree."""
    ref = f'refs/heads/{branch}'
    messages = git('log', '--format=%B', f'{ref}..{head}', check=False) or ''
    for sha in dict.fromkeys(match.group(1) for match in REVERTS.finditer(messages)):
        if git('merge-base', '--is-ancestor', sha, ref, check=False) is None:
            continue
        undone = git('merge-tree', '--write-tree', '--merge-base', sha, ref, sha + '^1', check=False)
        if undone and undone.split()[0] == merge_tree:
            return sha
    return None
