"""Notify the merge batch of a new landing or settled revert. A wake written during a tick remains for the next tick."""
from __future__ import annotations

import json
import subprocess
import sys
import urllib.parse
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import cast, final

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'pipeline'))
import merge_core  # noqa: E402

REVERT_PREFIX = 'revert/batch-'
FINAL = ('success', 'failure', 'error')


@final
class Wake:
    def __init__(self, request: str | Path) -> None:
        self.request = Path(request)
        self.tips: tuple[str, str | None] | None = None
        self.reverts: set[str] = set()

    def seen(self, tip: str | None, prs: Iterable[Mapping[str, object]], queue: str | None = None) -> None:
        heads = (cast(Mapping[str, str], pr['head']) for pr in prs)
        self.reverts = {head['sha'] for head in heads if (head.get('ref') or '').startswith(REVERT_PREFIX)}
        if tip and (tip, queue) != self.tips:
            self.write(tip, 'landing')
            self.tips = tip, queue

    def posted(self, sha: str, state: str) -> None:
        if sha in self.reverts and state in FINAL:
            self.write(sha, 'revert gate ' + state)

    def write(self, sha: str, why: str) -> None:
        merge_core.write_json(self.request, {'sha': sha, 'why': why})


@final
class Watch:
    probe_pulls = False

    def __init__(self, project: str, row: Mapping[str, object], state_dir: str | Path, gh: str,
                 run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run) -> None:
        self.slug, self.row, self.gh, self.run = cast(str, row['github']).lower(), row, gh, run
        self.state_dir = Path(state_dir) / 'batch' / project
        self.wake = Wake(self.state_dir / 'batch.request')

    def tick(self) -> None:
        path = f'repos/{self.slug}/git/ref/heads/' + urllib.parse.quote(cast(str, self.row['branch']), safe='/')
        response = self.run([self.gh, 'api', path], capture_output=True, text=True, timeout=120, check=True)
        self.wake.seen(cast(Mapping[str, Mapping[str, str]], json.loads(response.stdout))['object']['sha'], [])

    def flights(self) -> frozenset[object]:
        return frozenset()

    def busy(self) -> bool:
        return False
