"""Read the Factory landing ledger and alert outbox."""
from __future__ import annotations

import os
import re
import time
from collections.abc import Iterable
from os import PathLike
from typing import cast

import shape
from model import Json, Row, as_float, byte_lines, loads, median, record, stamp, ts


class _RowTail:
    def __init__(self, path: str | PathLike[str] | None) -> None:
        self.path: str | PathLike[str] | None = path
        self.off: int = 0
        self.rest: bytes = b""

    def _size(self) -> int:
        size = os.path.getsize(cast("str | PathLike[str]", self.path))
        if size < self.off:
            self.__init__(self.path)
        return size

    def _records(self, size: int, keep_partial: bool = False) -> Iterable[Row]:
        with open(cast("str | PathLike[str]", self.path), "rb") as stream:
            for end, line in byte_lines(stream, self.off, size):
                if not line.endswith(b"\n"):
                    if keep_partial:
                        self.rest += line
                    break
                self.off = end
                line, self.rest = self.rest + line, b""
                try:
                    yield cast(Row, loads(line))
                except ValueError:
                    continue
        if keep_partial:
            self.off = size


class Ledger(_RowTail):
    def __init__(self, path: str | PathLike[str] | None) -> None:
        super().__init__(path)
        self.merged: dict[object, float] = {}
        self.first_req: dict[object, float] = {}
        self.gate_done: dict[object, float] = {}
        self.reverts: dict[object, Row] = {}
        self.merge_pr: dict[str, object] = {}
        self.landed: dict[object, tuple[float, object, Json]] = {}
        self.rows: list[Row] = []
        self.totals: list[tuple[float, object, float]] = []

    def add(self, r: Row) -> None:
        pr, sha, merged, asked = (r.get(k) for k in ("pr", "mergeSha", "mergedAt", "requestedAt"))
        if sha and pr:
            self.merge_pr[cast(str, sha)[:8]] = pr
        if r.get("kind") == "revert":
            self.reverts[pr] = {k: r.get(k) for k in ("outcome", "mergedAt", "requestedAt", "gateStartedAt", "why")}
        if merged:
            when = stamp(merged)
            self.merged[pr] = max(self.merged.get(pr, 0), when)
            self.landed[pr] = when, pr, sha
        asked_at = stamp(asked) if asked else None
        if asked_at is not None:
            self.first_req[pr] = min(self.first_req.get(pr, 9e18), asked_at)
        if finished := r.get("gateFinishedAt"):
            self.gate_done[pr] = max(self.gate_done.get(pr, 0), stamp(finished))
        if asked or merged:
            self.rows.append({k: r.get(k) for k in ("pr", "kind", "mode", "requestedAt", "gateStartedAt", "gateFinishedAt", "mergedAt",
                                                     "outcome", "verdictClass", "mergeSha", "why", "call")})
        if (total := record(r, "stageSeconds").get("total")) and asked_at is not None and (profile := r.get("profile")):
            self.totals.append((asked_at, profile, as_float(total)))

    def poll(self) -> None:
        size = self._size()
        if size == self.off:
            return
        for row in self._records(size, keep_partial=True):
            try:
                self.add(row)
            except ValueError:
                continue
        self.rows = self.rows[-1500:]
        cut = time.time() - 4 * 86400
        self.totals = [t for t in self.totals if t[0] > cut and t[0]]

    def p50(self, profile: object, days: float = 3) -> float | None:
        cut = time.time() - days * 86400
        return median([t for r, p, t in self.totals if p == profile and r > cut])


class Outbox(_RowTail):
    """The CI admin alerts of the ledger land service (kind cicd): LAND BATCH RED, REVERT PR OPENED, REVERT FAILED, HELD, ..."""
    def __init__(self, path: str | PathLike[str] | None) -> None:
        super().__init__(path)
        self.rows: list[Row] = []

    def poll(self) -> None:
        for r in self._records(self._size()):
            kind, message = r.get("kind"), str(r.get("text") or "")
            if kind != "cicd" and not (kind == "message" and "LAND REVERTED" in message):
                continue
            key = str(r.get("key") or "")
            m = re.match(r"revert-intake:(\d+):", key)
            self.rows.append({"at": ts(r.get("at")), "key": key[:80], "text": shape.clean(message.partition("\n")[0])[:160],
                              "alert": r.get("alert"), "pr": r.get("pr"), "pr_ref": m.group(1) if m else None,
                              "lane": r.get("lane"), "kind": kind})
        self.rows = self.rows[-200:]
