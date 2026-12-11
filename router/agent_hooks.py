"""Hooks into the agent system that runs the jobs (site setting agent_hooks.module).

The router works without an agent system. A site that has one names a module beside this one (or on sys.path) in
agent_hooks.module; each function below asks it and falls back when the module or the function is missing:

  task_of(row, home)     -> the agent task (int) whose work folder ran this job record, or None
  task_landed(task, home) -> the times (epoch seconds) when that task's work merged or went live; [] if unknown
  open_paths()           -> the paths that the agent system's processes hold open (disk_guard.py); without a hook
                            ImportError, and disk_guard lists open files with lsof
  STATE                  -> the agent system's state folder relative to its home: its task database state.sqlite
                            and its gh wrapper bin/gh (dashboard/factory)

home is the current home of the account that runs the router. The names of the agent runner's environment
variables are the site setting agent_env (heavy.AGENT_ENV).
"""
import importlib
import re

import site_config


def module():
    """The site's hook module, or None (agent_hooks.module empty or absent, or no readable site file)."""
    try:
        name = site_config.get("agent_hooks.module", "") or ""
    except (OSError, ValueError):
        return None
    if not name:
        return None
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*", name):
        raise ImportError("agent_hooks.module %r is not a module name" % name)
    return importlib.import_module(name)


def _hook(name):
    hooks = module()
    return getattr(hooks, name, None) if hooks else None


def task_of(row, home):
    hook = _hook("task_of")
    return hook(row, home) if hook else None


def task_landed(task, home):
    hook = _hook("task_landed")
    return list(hook(task, home)) if hook else []


def open_paths():
    hook = _hook("open_paths")
    if hook is None:
        raise ImportError("no agent_hooks.module open_paths")
    return hook()


def store():
    return _hook("STATE")
