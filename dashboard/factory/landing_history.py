"""GitHub PR heads and landing history for Factory."""
from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping

from typing import cast

from model import Json, Obj, Row, must, obj, objs, raw, record, text


_LEDGER = "ledger"

OPEN_QUERY = """
query($owner: String!, $repo: String!, $branch: String!, $after: String) {
  repository(owner: $owner, name: $repo) {
    pullRequests(states: OPEN, baseRefName: $branch, first: 100, after: $after) {
      nodes { number headRefOid }
      pageInfo { hasNextPage endCursor }
    }
  }
}
"""


QUERY = """
query($owner: String!, $repo: String!, $branch: String!, $ref: String!,
      $pullAfter: String, $commitAfter: String, $pulls: Boolean!, $commits: Boolean!) {
  repository(owner: $owner, name: $repo) {
    pullRequests(baseRefName: $branch, states: MERGED, first: 100, after: $pullAfter,
                 orderBy: {field: UPDATED_AT, direction: DESC}) @include(if: $pulls) {
      nodes {
        number title createdAt mergedAt updatedAt headRefName mergeCommit { oid }
      }
      pageInfo { hasNextPage endCursor }
    }
    object(expression: $ref) @include(if: $commits) {
      ... on Commit {
        oid
        history(first: 100, after: $commitAfter) {
          nodes {
            oid committedDate messageHeadline
            parents(first: 1) { nodes { oid } }
            associatedPullRequests(first: 5) { nodes { baseRefName mergedAt } }
          }
          pageInfo { hasNextPage endCursor }
        }
      }
    }
  }
}
"""


def _graphql_args(query: str, repo: str, branch: str) -> list[str]:
    owner, name = repo.split("/", 1)
    return ["api", "graphql", "-f", "query=" + query, "-f", "owner=" + owner,
            "-f", "repo=" + name, "-f", "branch=" + branch]


def open_snapshot(gh: Callable[[list[str]], object], repo: str, branch: str) -> Row:
    args = _graphql_args(OPEN_QUERY, repo, branch)
    matches: dict[str, set[int]] = {}
    cursor = None
    while True:
        response = record(obj(gh(args + (["-f", "after=" + cursor] if cursor else []))), "data", "repository", "pullRequests")
        for row in filter(None, objs(response.get("nodes"))):
            matches.setdefault(cast(str, row["headRefOid"]), set()).add(cast(int, row["number"]))
        if not (cursor := next_cursor(response)):
            return {"heads": {sha: next(iter(prs)) for sha, prs in matches.items() if len(prs) == 1}}


def combine(sources: Iterable[str], cache: Mapping[str, Obj]) -> Row | None:
    snapshots = [cache.get(key, {}) for key in sources]
    if not any(snapshots):
        return None
    rows = {(repo.lower(), pr, row["sha"] if pr is None else None): dict(cast(Row, row), repo=repo)
            for source in snapshots for row in objs(source.get("rows"))
            for repo, pr in ((cast(str, source["repo"]), row["number"]),)}
    return {"rows": raw(sorted(rows.values(), key=_merged, reverse=True)),
            "at": min(must(source.get("at") or 0) for source in snapshots),
            "err": raw(next((err for source in snapshots if (err := source.get("err"))), None))}


def next_cursor(connection: Obj) -> str | None:
    info = obj(connection["pageInfo"])
    if not info["hasNextPage"]:
        return None
    if not (cursor := info["endCursor"]):
        raise ValueError("missing GitHub page cursor")
    return cast(str, cursor)


def _merged(row: Obj) -> float:
    return must(row["mergedAt"])


def pull_rows(connection: Obj, since: float, parse: Callable[[object], float | None],
              clean: Callable[[object], str]) -> Iterator[Row]:
    for row in objs(connection["nodes"]):
        if (at := parse(row["mergedAt"])) is not None and at >= since:
            yield {"number": raw(row["number"]), "title": clean(row["title"])[:120],
                   "createdAt": parse(row["createdAt"]), "mergedAt": at, "headRefName": raw(row.get("headRefName")),
                   "sha": raw(record(row, "mergeCommit").get("oid"))}


def _walk(pending: dict[str, Obj], direct: dict[object, Row], parent: str | None, anchor: str | None,
          branch: str, cutoff: float, parse: Callable[[object], float | None], clean: Callable[[object], str]) -> str | None:
    while parent is not None and parent != anchor and (row := pending.pop(parent, None)) is not None:
        at = must(parse(row["committedDate"]))
        if at < cutoff:
            return None
        prs = objs(record(row, "associatedPullRequests")["nodes"])
        if not any(pr["mergedAt"] and pr["baseRefName"] == branch for pr in prs):
            direct[parent] = {"number": None, "sha": parent, "createdAt": None,
                              "title": clean(row["messageHeadline"])[:120], "mergedAt": at}
        parents = objs(record(row, "parents")["nodes"])
        parent = cast(str, parents[0]["oid"]) if parents else None
    return parent


def read(gh: Callable[[list[str]], object], repo: str, branch: str, cutoff: float, now: float,
         previous: Obj, parse: Callable[[object], float | None], clean: Callable[[object], str]) -> Row:
    base = _graphql_args(QUERY, repo, branch)
    anchor, old_at, old = text(previous.get("head")), must(previous.get("at", 0)), previous.get("rows")
    anchor = anchor if anchor and must(previous.get("since", now)) <= cutoff <= old_at <= now and isinstance(old, list) else ""
    saved = objs(cast(object, old)) if anchor else []
    pull_since = max(cutoff, old_at - 60) if anchor else cutoff
    pulls = {row["number"]: cast(Row, row) for row in saved if row["number"] is not None and _merged(row) >= cutoff}
    direct: dict[object, Row] = {}
    pending: dict[str, Obj] = {}
    head = parent = None
    pull_after: str | None = ""
    commit_after: str | None = ""
    while pull_after is not None or commit_after is not None:
        args = base + ["-f", "ref=" + (head or "refs/heads/" + branch),
                       "-F", "pulls=" + str(pull_after is not None).lower(), "-F", "commits=" + str(commit_after is not None).lower()]
        cursors = (("pullAfter", pull_after), ("commitAfter", commit_after))
        args += [arg for key, cursor in cursors if cursor for arg in ("-f", f"{key}={cursor}")]
        data = record(obj(gh(args)), "data", "repository")
        if pull_after is not None:
            response = obj(data["pullRequests"])
            pulls.update((row["number"], row) for row in pull_rows(response, pull_since, parse, clean))
            cursor = next_cursor(response)
            nodes = objs(response["nodes"])
            oldest = parse(nodes[-1]["updatedAt"]) if nodes else None
            next_pull = cursor if oldest is not None and oldest >= pull_since else None
            if next_pull is not None and next_pull == pull_after:
                raise ValueError("repeated GitHub pull request cursor")
            pull_after = next_pull
        if commit_after is not None:
            target = obj(data["object"])
            target_head = cast(str, target["oid"])
            history = record(target, "history")
            if head is None:
                head = parent = target_head
            elif head != target_head:
                raise ValueError("GitHub branch head moved during pagination")
            pending.update((cast(str, row["oid"]), row) for row in objs(history["nodes"]))
            parent = _walk(pending, direct, parent, anchor or None, branch, cutoff, parse, clean)
            cursor = next_cursor(history)
            more = parent and parent != anchor
            if more and (not cursor or cursor == commit_after):
                raise ValueError("incomplete GitHub first-parent history")
            commit_after = cursor if more else None

    for row in saved if parent == anchor else ():
        if row["number"] is None and _merged(row) >= cutoff:
            direct.setdefault(row["sha"], cast(Row, row))
    merge_shas = {cast("str | None", row["sha"]) for row in pulls.values()}
    rows = [*pulls.values(), *(row for sha, row in direct.items() if sha not in merge_shas)]
    return {"head": head, "since": cutoff, "at": now, "rows": raw(sorted(rows, key=_merged, reverse=True))}


def landing_request(kind: str | None, pull: Obj, asked: Obj) -> float | None:
    if kind == "pulls":
        return cast("float | None", pull.get("createdAt"))
    key = pull["number"] if kind == _LEDGER else text(pull.get("sha"))[:12]
    source = cast("Mapping[object, float]", record(asked, kind or ""))
    return source.get(key) if key else None


def merge_row(line: str, repo: str | None, pr: Json, title: str, merged: float, opened: float | None,
              sha: Json, landing: float | None) -> Row:
    opened = opened if opened is not None and opened <= merged else None
    if landing is not None:
        landing = None if landing > merged else max(landing, opened if opened is not None else landing)
    return {"line": line, "repo": repo, "pr": pr, "title": title, "merged_at": merged,
            "opened_at": opened, "landing_at": landing, "sha": sha}


def merge_rows(now: float, cutoff: float, merged_prs: Mapping[str, Obj], app: str, app_repo: str | None,
               ledger: Iterable[tuple[float, object, Json]], titles: Mapping[int, str | None],
               kinds: Mapping[str, str], asked: Obj) -> list[Row]:
    rows: dict[tuple[str, str, object], Row] = {}
    for line, history in merged_prs.items():
        for pull in objs(history.get("rows")):
            pr, merged = raw(pull["number"]), _merged(pull)
            if pr is None or not cutoff <= merged <= now:
                continue
            repo = cast("str | None", pull.get("repo"))
            rows[line, (repo or "").lower(), pr] = merge_row(
                line, repo, pr, cast(str, pull["title"]), merged, cast("float | None", pull.get("createdAt")),
                raw(pull.get("sha")), landing_request(kinds.get(line), pull, asked))
    requested = cast("Mapping[object, float]", record(asked, _LEDGER))
    for merged, pr, sha in ledger:
        if cutoff <= merged <= now:
            rows.setdefault((app, (app_repo or "").lower(), pr), merge_row(
                app, app_repo, raw(pr), titles.get(cast(int, pr)) or "", merged, None, sha, requested.get(pr)))
    return sorted(rows.values(), key=lambda row: (-must(row["merged_at"]), text(row["line"]), cast(int, row["pr"])))
