"""The routing config as heavy reads it. `machines`, `callers.hosts` and every other section are JSON objects: one
that is absent, null or not an object reads as empty, and a machine without a platform is a Mac (darwin). settings()
lays a section over its defaults without the "_" note keys. Python 3.9, standard library only."""
from __future__ import annotations

from collections.abc import Mapping
from typing import cast

Settings = Mapping[str, object]


def section(cfg: Settings, key: str) -> Settings:
    value = cfg.get(key)
    return cast(Settings, value) if isinstance(value, dict) else {}


def machine(cfg: Settings, name: object) -> Settings:
    return section(section(cfg, "machines"), cast(str, name))


def caller(cfg: Settings, name: object) -> Settings:
    return section(section(section(cfg, "callers"), "hosts"), cast(str, name))


def platform(cfg: Settings, name: object) -> str:
    return str(machine(cfg, name).get("platform") or "darwin").lower()


def settings(cfg: Settings, key: str, defaults: Settings) -> dict[str, object]:
    return {**defaults, **{name: value for name, value in section(cfg, key).items() if not name.startswith("_")}}
