"""The ci-cd/gate status of a commit, as the gate posted it, and any other status context of the same publisher.

Any account with write access to a repository can post any status context, so a ci-cd/gate status counts only
when its creator is the site's gate_publisher (site_config.gate_publisher). deploy.py and pipeline/merge_batch.py
read the gate through this module, and deploy.py reads the merge batch's ci-cd/batch the same way.
"""
from collections.abc import Iterable
import json
import subprocess
from typing import Optional, TypedDict, cast

CONTEXT = 'ci-cd/gate'
Status = TypedDict('Status', {'context': str, 'state': str, 'description': Optional[str], 'creator': Optional[dict[str, Optional[str]]]}, total=False)


def newest(rows: Iterable[Status]) -> Optional[Status]:
    """The newest CONTEXT row of any creator: the one GitHub's branch protection reads."""
    return next((row for row in rows if row.get('context') == CONTEXT), None)


def posted_by(row: Status, publisher: str) -> bool:
    return ((row.get('creator') or {}).get('login') or '').lower() == publisher.lower()


def publisher_state(rows: Iterable[Status], publisher: str, context: str = CONTEXT) -> Optional[str]:
    """The state of the newest `context` row that `publisher` posted (logins compare in any letter case), or None
    when it posted none. `rows` are commit statuses newest first; rows by other creators do not count."""
    return next((row.get('state') for row in rows if row.get('context') == context and posted_by(row, publisher)), None)


def read(slug: str, sha: str, publisher: str, timeout: float = 60, context: str = CONTEXT) -> Optional[str]:
    """publisher_state of the statuses of `sha` in repository `slug`. The combined status endpoint names no
    creator, so this reads the status list (newest first; the first 100). Raises OSError, SubprocessError or
    ValueError when GitHub cannot be read."""
    rows = cast(object, json.loads(subprocess.run(['gh', 'api', f'repos/{slug}/commits/{sha}/statuses?per_page=100'],
                                                  capture_output=True, text=True, timeout=timeout, check=True).stdout))
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in cast("list[object]", rows)):
        raise ValueError('the status list of %s is not a list of objects' % sha)
    return publisher_state(cast("list[Status]", rows), publisher, context)
