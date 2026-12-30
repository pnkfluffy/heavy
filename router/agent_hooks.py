"""Hooks into the agent system that runs the jobs (site setting agent_hooks.module).

The router works without an agent system. A site that has one names a module beside this one (or on sys.path) in
agent_hooks.module; each function below asks it and falls back when the module or the function is missing:

  task_of(row, home)     -> the agent task (int) whose work folder ran this job record, or None
  task_landed(task, home) -> the times (epoch seconds) when that task's work merged or went live; [] if unknown
  open_paths()           -> the paths that the agent system's processes hold open; without a hook
                            ImportError, so the caller can list files with lsof
  STATE                  -> the agent system's state folder relative to its home: its task database state.sqlite
                            and its gh wrapper bin/gh (dashboard/factory)

home is the passwd home of the account that runs the router. The names of the agent runner's environment
variables are the site setting agent_env (heavy.AGENT_ENV).
"""
import importlib
import re
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from types import ModuleType
from typing import Optional, Union, cast

import site_config


def module() -> Optional[ModuleType]:
    """The site's hook module, or None (agent_hooks.module empty or absent, or no readable site file)."""
    try:
        name = site_config.get("agent_hooks.module", "") or ""
    except (OSError, ValueError):
        return None
    if not name:
        return None
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*", str(name)):
        raise ImportError("agent_hooks.module %r is not a module name" % (name,))
    return importlib.import_module(str(name))


def _hook(name: str) -> object:
    hooks = module()
    return getattr(hooks, name, None) if hooks else None


def task_of(row: Mapping[str, object], home: str) -> Optional[int]:
    hook = cast("Optional[Callable[[Mapping[str, object], str], Optional[int]]]", _hook("task_of"))
    return hook(row, home) if hook else None


def task_landed(task: int, home: str) -> list[float]:
    hook = cast("Optional[Callable[[int, str], Iterable[float]]]", _hook("task_landed"))
    return list(hook(task, home)) if hook else []


def open_paths() -> Optional[Iterable[Union[str, Path]]]:
    hook = cast("Optional[Callable[[], Optional[Iterable[Union[str, Path]]]]]", _hook("open_paths"))
    if hook is None:
        raise ImportError("no agent_hooks.module open_paths")
    return hook()


def store() -> Optional[str]:
    return cast("Optional[str]", _hook("STATE"))
