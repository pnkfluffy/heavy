"""Classify automatic revert gates without changing their resource asks."""
from collections.abc import Mapping
from typing import Optional, cast

import site_config

def admission_class(repo: str, task: Optional[str], lane: str, env: Mapping[str, str], config: Mapping[str, object]) -> str:
    rule = cast("Mapping[str, object]", config.get('revert_gate_priority') or {})
    if not rule.get('enabled') or repo != rule.get('repo') or lane != 'gate':
        return ''
    tag = str(env.get(cast(str, rule.get('env', site_config.get('projects.revert_gate_env'))), ''))
    return 'revert' if tag == '1' or str(task or '').startswith(cast("str | tuple[str, ...]", rule.get('task_prefix', 'auto-revert-'))) else ''
