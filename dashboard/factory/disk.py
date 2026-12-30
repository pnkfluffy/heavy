"""Sample disk busy time, available space, I/O pressure and CI's share of I/O.

The page uses host I/O wait as its main bar. NVMe busy time alone understates job stalls.
"""
from __future__ import annotations

from collections.abc import Callable
from typing import Optional, cast, final
import os
import re
import time
from pathlib import Path

from model import Row, raw

Sample = tuple[float, int, Optional[int], Optional[int]]
Pressure = dict[str, float]
Point = list[Optional[float]]

AGENTS_CG = "/sys/fs/cgroup/user.slice/user-1001.slice"   # agent (Agent and its agents)
CI_CG = "/sys/fs/cgroup/user.slice/user-1000.slice"       # provision: the CI job slice (crjobs.slice is inside it)
WINDOW_S = 60
HISTORY_S = 3600
_WHOLE = re.compile(r"^(nvme\d+n\d+|sd[a-z]+|vd[a-z]+)$")


def diskstats_ticks(text: str | None, dev: str | None = None) -> tuple[str, int] | None:
    best = None
    for line in (text or "").splitlines():
        f = line.split()
        if len(f) < 13:
            continue
        name = f[2]
        if name != dev if dev else not _WHOLE.match(name):
            continue
        try:
            ticks = int(f[12])
        except ValueError:
            continue
        if best is None or ticks > best[1]:
            best = (name, ticks)
    return best


def psi_full(text: str | None) -> Pressure | None:
    return psi_line(text, "full")


def psi_some(text: str | None) -> Pressure | None:
    return psi_line(text, "some")


def psi_line(text: str | None, kind: str) -> Pressure | None:
    fields = next((line for line in (text or "").splitlines() if line.startswith(kind + " ")), "")
    out: Pressure = {}
    for kv in fields.split()[1:]:
        key, _, value = kv.partition("=")
        if key in ("avg10", "avg60"):
            try:
                out[key] = float(value)
            except ValueError:
                continue
    return out if "avg60" in out else None


def io_bytes(text: str | None) -> int | None:
    values = re.findall(r"\b[rw]bytes=(\d+)", text or "")
    return sum(map(int, values)) if values else None


def busy_pct(t0: float, ticks0: float, t1: float, ticks1: float) -> float | None:
    if t1 <= t0 or ticks1 < ticks0:
        return None
    return round(min(100.0, 100.0 * (ticks1 - ticks0) / ((t1 - t0) * 1000.0)), 1)


def share_pct(ci0: int | None, ag0: int | None, ci1: int | None, ag1: int | None) -> int | None:
    values = ci0, ag0, ci1, ag1
    if None in values:
        return None
    c0, a0, c1, a1 = cast("tuple[int, int, int, int]", values)
    dc, da = c1 - c0, a1 - a0
    if dc < 0 or da < 0 or dc + da <= 0:
        return None
    return round(100.0 * dc / (dc + da))


def _free(path: str = "/") -> tuple[int, int] | None:
    """statvfs -> (free GB for normal users, size GB), as df shows Avail and Size; None on error."""
    try:
        v = os.statvfs(path)
    except OSError:
        return None
    return round(v.f_bavail * v.f_frsize / 1e9), round(v.f_blocks * v.f_frsize / 1e9)


def _read(path: str) -> str | None:
    try:
        return Path(path).read_text()
    except OSError:
        return None


@final
class DiskSampler:
    def __init__(self, read: Callable[[str], str | None] = _read, agents_cg: str = AGENTS_CG,
                 ci_cg: str = CI_CG, dev: str | None = None, free: Callable[[], tuple[int, int] | None] = _free) -> None:
        self.read, self.agents_cg, self.ci_cg, self.dev, self.free_fn = read, agents_cg, ci_cg, dev, free
        self.raw: list[Sample] = []
        self.psi: Pressure | None = None
        self.sys_psi: Pressure | None = None
        self.free: tuple[int, int] | None = None
        self.hist: list[Point] = []
        self.err: str | None = None

    def sample(self, now: float | None = None) -> None:
        now = time.time() if now is None else now
        d = diskstats_ticks(self.read("/proc/diskstats"), self.dev)
        if not d:
            self.err = "no disk in /proc/diskstats"
            return
        self.dev = self.dev or d[0]
        self.psi = psi_full(self.read(os.path.join(self.agents_cg, "io.pressure")))
        self.sys_psi = psi_some(self.read("/proc/pressure/io"))
        self.free = self.free_fn()
        self.raw.append((now, d[1], io_bytes(self.read(os.path.join(self.ci_cg, "io.stat"))),
                         io_bytes(self.read(os.path.join(self.agents_cg, "io.stat")))))
        self.raw = [r for r in self.raw if now - r[0] <= WINDOW_S + 15]
        self.err = None
        if self.psi and (not self.hist or now - cast(int, self.hist[-1][0]) >= 60):
            self.hist.append([round(now), self.psi["avg60"], self._minute_busy()])
        self.hist = self._history(now)

    def _history(self, now: float) -> list[Point]:
        return [point for point in self.hist if now - cast(int, point[0]) <= HISTORY_S]

    def _minute_busy(self) -> float | None:
        newest, ticks = self.raw[-1][:2]
        start = newest - WINDOW_S
        for i in range(len(self.raw) - 2, -1, -1):
            older, before = self.raw[i][:2]
            newer, after = self.raw[i + 1][:2]
            if not 0 < newer - older <= 15 or after < before:
                return None
            if older <= start:
                at_start = before + (after - before) * (start - older) / (newer - older)
                return busy_pct(start, at_start, newest, ticks)
        return None

    def snapshot(self, now: float | None = None, with_history: bool = True) -> Row | None:
        now = time.time() if now is None else now
        if not self.raw or now - self.raw[-1][0] > 60:
            return None
        window = [sample for sample in self.raw if now - sample[0] <= WINDOW_S + 5]
        psi, sys_psi = self.psi or {}, self.sys_psi or {}
        free, size = self.free or (None, None)
        out: Row = {"dev": self.dev, "busy_pct": self._minute_busy(), "ci_share_pct": None, "window_s": None,
               "stall_pct": psi.get("avg60"), "stall10_pct": psi.get("avg10"),
               "wait_pct": sys_psi.get("avg60"), "wait10_pct": sys_psi.get("avg10"),
               "free_gb": free, "size_gb": size}
        if len(window) >= 2:
            a, b = window[0], self.raw[-1]
            out["ci_share_pct"] = share_pct(a[2], a[3], b[2], b[3])
            out["window_s"] = round(b[0] - a[0])
        if with_history:
            out["history"] = raw(self._history(now))
        return out
