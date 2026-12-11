"""Who may run code on the gate hosts.

A repository name is not an identity: a deleted repository's name can be reused. Each enrolled repository pins its
numeric GitHub ID (site file `enrolled.<project>.repo_id`), and the gate refuses the repository when GitHub's ID for
the name differs.

The PR author does not decide who wrote the head: any account with write access can push to a PR branch. The gate
reads who pushed each PR head from the repository activity API (one call per head, then cached) and runs only heads
pushed by the site's `pushers`. A pusher it cannot read is refused. A project file can change none of this.
"""
import datetime
import time
import urllib.parse

UNKNOWN_RETRY_S = 300       # an unknown pusher is read again after this delay, not on every pass


def valid_id(value):
    return type(value) is int and value > 0


def repo_refusal(slug, pinned, repo):
    """Why GitHub's answer for `slug` is not the configured repository, or None."""
    if not valid_id(pinned):
        return 'the enrollment has no repo_id for this repository'
    if (repo.get('full_name') or '').lower() != slug:
        return 'GitHub returned a different repository name'
    if not valid_id(repo.get('id')):
        return 'GitHub did not provide a repository ID'
    if repo['id'] != pinned:
        return f'GitHub repository ID {repo["id"]} is not the pinned repo_id {pinned}'
    return None


class Pushers:
    """The account that pushed each PR head. Only the gate's discovery pass uses it, so it needs no lock."""

    def __init__(self, gh, slug, allowed, clock=time.monotonic):
        self.gh, self.slug, self.clock = gh, slug, clock
        self.allowed = {login.lower() for login in allowed}
        self.known = {}         # head sha -> login that pushed it
        self.pushed_at = {}     # head sha -> when it was pushed (epoch seconds), for the gate's history
        self.retry_at = {}      # head sha -> clock time of the next lookup of an unknown pusher

    def refusal(self, branch, sha):
        """Why the gate must not run this PR head, or None."""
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

    def lookup(self, branch, sha):
        """(login, None) when the newest push to the branch made `sha` its head, else (None, reason)."""
        if not (isinstance(branch, str) and branch and isinstance(sha, str) and sha):
            return None, 'GitHub did not give the head branch'
        query = urllib.parse.urlencode({'ref': 'refs/heads/' + branch, 'per_page': 1})
        try:
            rows = self.gh(f'repos/{self.slug}/activity?{query}')
        except Exception as error:      # GitHub, the network or gh itself: never run an unverified head
            return None, 'activity API: ' + str(error)[-160:]
        row = rows[0] if isinstance(rows, list) and rows and isinstance(rows[0], dict) else None
        if row is None:
            return None, 'no push to the branch in the activity API'
        if row.get('after') != sha:
            return None, 'the newest push to the branch is not this head'
        login = (row.get('actor') or {}).get('login')
        if not (isinstance(login, str) and login):
            return None, 'the push has no actor'
        if (pushed := epoch(row.get('timestamp'))) is not None:
            self.pushed_at[sha] = pushed
        return login, None


def epoch(stamp):
    """GitHub's time (2026-12-11T09:39:07Z) as epoch seconds, or None."""
    try:
        return datetime.datetime.fromisoformat(stamp.replace('Z', '+00:00')).timestamp()
    except (AttributeError, ValueError):
        return None
