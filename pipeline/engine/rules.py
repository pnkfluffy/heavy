"""The engine's fixed rules (rules.json). Projects cannot change them."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Literal, TypedDict, cast, overload

from .tree import Json

_Rule = TypedDict('_Rule', {'keys': dict[str, Json]})

RULES_FILE = Path(__file__).resolve().parent / 'rules.json'


def load(path: str | Path = RULES_FILE) -> dict[str, Json]:
    data = cast(dict[str, _Rule], json.loads(Path(path).read_text()))
    keys: dict[str, Json] = {}
    entries = (entry for name, entry in data.items() if not name.startswith('_'))
    for key, value in (pair for entry in entries for pair in entry['keys'].items()):
        if key in keys:
            raise ValueError('rule key ' + key + ' is set twice')
        keys[key] = value
    return keys


RULES = load()


@overload
def get(key: Literal['gate.maxBudgetSeconds', 'gate.maxLandingSeconds', 'batch.inFlight', 'revert.setMaxMerges']) -> int: ...
@overload
def get(key: Literal['batch.atNewestTip', 'revert.only', 'revert.undoMigrations',
                     'verdict.infraStartsRevert']) -> bool: ...
@overload
def get(key: Literal['config.forbiddenArgs', 'config.forbiddenEnvPrefixes', 'config.loaderEnvNames',
                     'config.loaderEnvPrefixes', 'revert.ladder']) -> list[str]: ...
@overload
def get(key: str) -> object: ...
def get(key: str) -> object:
    return RULES[key]
