"""Pin each enrolled repository to its numeric GitHub ID. Run a PR head only if GitHub identifies its pusher as a site-approved account."""
from __future__ import annotations

import time
import urllib.parse
from collections.abc import Callable, Iterable, Mapping
from typing import cast, final

UNKNOWN_RETRY_S = 300       # an unknown pusher is read again after this delay, not on every pass


def valid_id(value: object) -> bool:
    return type(value) is int and value > 0


def repo_refusal(slug: str, pinned: object, repo: object) -> str | None:
    if not valid_id(pinned):
        return 'the enrollment has no repo_id for this repository'
    row = cast(Mapping[str, object], repo)
    if (cast('str | None', row.get('full_name')) or '').lower() != slug:
        return 'GitHub returned a different repository name'
    if not valid_id(repo_id := row.get('id')):
        return 'GitHub did not provide a repository ID'
    return f'GitHub repository ID {repo_id} is not the pinned repo_id {pinned}' if repo_id != pinned else None


@final
class Pushers:
    """The account that pushed each PR head. Only the gate's discovery pass uses it, so it needs no lock."""

    def __init__(self, gh: Callable[[str], object], slug: str, allowed: Iterable[str],
                 clock: Callable[[], float] = time.monotonic) -> None:
        self.gh, self.slug, self.clock = gh, slug, clock
        self.allowed = {login.lower() for login in allowed}
        self.known: dict[object, str] = {}         # head sha -> login that pushed it
        self.retry_at: dict[object, float] = {}      # head sha -> clock time of the next lookup of an unknown pusher

    def refusal(self, branch: object, sha: object) -> str | None:
        login = self.known.get(sha)
        if login is None:
            if self.clock() < self.retry_at.get(sha, 0):
                return 'pusher unknown (the last lookup failed; next lookup within 5 min)'
            login, why = self.lookup(branch, sha)
            if login is None:
                self.retry_at[sha] = self.clock() + UNKNOWN_RETRY_S
                return f'pusher unknown ({why}); the gate does not run it'
            self.known[sha] = login
            self.retry_at.pop(sha, None)
        return None if login.lower() in self.allowed else f'pusher {login!r} is not in the allow-list'

    def lookup(self, branch: object, sha: object) -> tuple[str | None, str | None]:
        """(login, None) when the newest push to the branch made `sha` its head, else (None, reason)."""
        if not isinstance(branch, str) or not isinstance(sha, str) or '' in (branch, sha):
            return None, 'GitHub did not give the head branch'
        query = urllib.parse.urlencode({'ref': 'refs/heads/' + branch, 'per_page': 1})
        try:
            rows = self.gh(f'repos/{self.slug}/activity?{query}')
        except Exception as error:      # GitHub, the network or gh itself: never run an unverified head
            return None, 'activity API: ' + str(error)[-160:]
        if not (isinstance(rows, list) and rows and isinstance(first := cast(list[object], rows)[0], dict)):
            return None, 'no push to the branch in the activity API'
        row = cast(Mapping[str, object], first)
        if row.get('after') != sha:
            return None, 'the newest push to the branch is not this head'
        login = cast(Mapping[str, object], row.get('actor') or {}).get('login')
        return (login, None) if isinstance(login, str) and login else (None, 'the push has no actor')
