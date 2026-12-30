#!/usr/bin/env python3
"""Sample a Linux machine and serve it beside Mac samples received over HTTP."""

import glob
import json
import os
import socket
import threading
import time
from bisect import bisect_right
from collections import defaultdict, deque
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import suppress
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from ipaddress import IPv6Address
from itertools import count, takewhile
from pathlib import Path
from typing import Optional, TypedDict, TypeVar, cast

Pair = tuple[int, int]
CpuTimes = tuple[int, int, int, int]
Processes = dict[int, tuple[str, int, int]]
DiskTimes = dict[str, Pair]
Sample = Mapping[str, object]
Connection = tuple[int, int, Optional[int]]
Reading = TypeVar("Reading")
HIST = 120
SERIES = ("cpu", "usr", "sys", "ram", "rx", "tx", "rd", "wr")


LocalConfig = TypedDict("LocalConfig", {
    "id": str, "model": str, "core_note": str, "disk": str, "disk_number": str,
    "temperature_sensor": str, "links": dict[str, str],
})
LinkConfig = TypedDict("LinkConfig", {"address": str, "interface": str})
Config = TypedDict("Config", {
    "port": int, "bind": str, "link_local": Optional[LinkConfig], "hosts": list[tuple[str, str]],
    "local": LocalConfig, "probe": tuple[str, int],
})

def load_config() -> Config:
    here = Path(__file__).resolve().parent
    path = Path(os.environ.get("MACHINES_CONFIG", here / "site.json"))
    if "MACHINES_CONFIG" not in os.environ and not path.is_file():
        path = here / "site.example.json"
    return cast(Config, json.loads(path.read_text(encoding="utf-8")))


CONFIG = load_config()
LOCAL = CONFIG["local"]
ORDER = CONFIG["hosts"]


@dataclass
class HostSamples:
    hist: dict[str, list[float]] = field(default_factory=lambda: {name: [] for name in SERIES})
    now: Sample = field(default_factory=dict[str, object])
    seen: float = 0


blank = HostSamples
hosts = defaultdict(blank, {key: blank() for key, _ in ORDER})
lock = threading.Lock()


def record(hid: str, now: Sample) -> None:
    host = hosts[hid]
    host.now, host.seen = now, time.time()
    for name, series in host.hist.items():
        series.append(100 * cast(float, now["ram_used"]) / cast(float, now["ram_total"])
                      if name == "ram" else cast(float, now.get(name, 0)))
    for series in host.hist.values():
        del series[:-HIST]


PAGE = os.sysconf("SC_PAGE_SIZE")
CLK = os.sysconf("SC_CLK_TCK")


def read(path: str) -> str:
    with open(path) as stream:
        return stream.read()


def kernel_rows(paths: Iterable[str], rows: Callable[[str], Iterable[Reading]]) -> Iterator[Reading]:
    for path in paths:
        with suppress(Exception):
            yield from rows(path)


def cpu_times() -> list[CpuTimes]:
    lines = takewhile(lambda line: line.startswith("cpu"), read("/proc/stat").splitlines())
    rows = (list(map(int, line.split()[1:])) for line in lines)
    return [(sum(v[:8]), v[3] + v[4], v[0] + v[1], v[2] + v[5] + v[6]) for v in rows]

def meminfo() -> dict[str, int]:
    entries = (line.split(":") for line in read("/proc/meminfo").splitlines())
    return {name: int(value.split()[0]) * 1024 for name, value in entries}


def zram_used() -> int:
    return sum(kernel_rows(glob.glob("/sys/block/zram*/mm_stat"), lambda path: (int(read(path).split()[2]),)))

def pressure() -> tuple[float, int]:
    with suppress(Exception):
        line = next(line for line in read("/proc/pressure/memory").splitlines() if line.startswith("some"))
        value = float(line.split()[1].split("=")[1])
        return value, (1, 2, 4)[bisect_right((10, 40), value)]
    return 0.0, 1


def counter_pair(rows: Iterable[list[str]], left: int, right: int) -> Pair:
    values = [(int(row[left]), int(row[right])) for row in rows]
    return sum(a for a, _ in values), sum(b for _, b in values)


def net() -> Pair:
    rows = (line.split(":", 1) for line in read("/proc/net/dev").splitlines()[2:])
    return counter_pair((data.split() for name, data in rows if name.strip().startswith(("en", "wl", "eth"))), 0, 8)


def disk() -> Pair:
    rows = (line.split() for line in read("/proc/diskstats").splitlines())
    read_sectors, written_sectors = counter_pair((row for row in rows if row[2] == LOCAL["disk"]), 5, 9)
    return read_sectors * 512, written_sectors * 512

def temp() -> Optional[float]:
    def degrees(path: str) -> Iterator[float]:
        if read(path + "/name").strip() == LOCAL["temperature_sensor"]:
            yield int(read(path + "/temp1_input")) / 1000

    return next(kernel_rows(glob.glob("/sys/class/hwmon/hwmon*"), degrees), None)


def link() -> list[str]:
    def active(name: str) -> Iterable[str]:
        return (LOCAL["links"][name],) if read(f"/sys/class/net/{name}/operstate").strip() in ("up", "unknown") else ()

    return list(kernel_rows(LOCAL["links"], active))


def procs() -> Processes:
    def pid_row(pid: str) -> Iterator[tuple[int, tuple[str, int, int]]]:
        stat = read(f"/proc/{pid}/stat")
        end = stat.rindex(")")
        fields = stat[end + 2:].split()
        yield int(pid), (stat[stat.index("(") + 1:end], int(fields[11]) + int(fields[12]), int(fields[21]) * PAGE)

    return dict(kernel_rows(filter(str.isdigit, os.listdir("/proc")), pid_row))


def cg_io() -> DiskTimes:
    def counters(root: str) -> Iterator[tuple[str, Pair]]:
        prefix = LOCAL["disk_number"] + " "
        for line in read(root + "/io.stat").splitlines():
            if line.startswith(prefix):
                values = dict(field.split("=") for field in line.split()[1:])
                yield root, (int(values["rbytes"]), int(values["wbytes"]))

    roots = (root for root, dirs, files in os.walk("/sys/fs/cgroup")
             if "io.stat" in files and not any(os.path.exists(f"{root}/{name}/io.stat") for name in dirs))
    return dict(kernel_rows(roots, counters))

def cg_name(path: str) -> str:
    name = path.rsplit("/", 1)[-1].replace("\\x2d", "-")
    if name.startswith("docker-"):
        return "container " + name[7:19]
    if name == "user.slice":
        return "user sessions"
    return name.rsplit(".", 1)[0] if name.endswith((".service", ".scope", ".mount", ".slice")) else name


conn: deque[Connection] = deque(maxlen=60)


def conn_loop() -> None:
    while True:
        start = time.time()
        ok, latency = 0, None
        with suppress(Exception):
            host, port = CONFIG["probe"]
            socket.create_connection((host, port), timeout=1).close()
            ok, latency = 1, round((time.time() - start) * 1000)
        conn.append((int(start), ok, latency))
        time.sleep(max(0.5, 5 - (time.time() - start)))


ProcessReadings = tuple[Processes, float, DiskTimes]


def process_readings() -> ProcessReadings:
    return procs(), time.time(), cg_io()


def top_since(current: ProcessReadings, previous: ProcessReadings) -> dict[str, object]:
    processes, now, io = current
    previous_processes, at, previous_io = previous
    span = now - at
    rows = [(pid, name, 100 * (ticks - old[1]) / CLK / span if old and name == old[0] else 0.0, rss)
            for pid, (name, ticks, rss) in processes.items() for old in (previous_processes.get(pid),)]
    rates = ((path, max(0, r - old[0]) / span, max(0, w - old[1]) / span)
             for path, (r, w) in io.items() if (old := previous_io.get(path)) is not None)
    disks = [("", cg_name(path), round(r), round(w)) for path, r, w in rates if r + w > 0]
    return {
        "cpu": [(pid, name, round(cpu, 1)) for pid, name, cpu, _ in sorted(rows, key=lambda row: -row[2])[:15]],
        "mem": [(pid, name, rss) for pid, name, _, rss in sorted(rows, key=lambda row: -row[3])[:15]],
        "disk": sorted(disks, key=lambda row: -(row[2] + row[3]))[:15],
    }


def memory() -> dict[str, object]:
    entries = defaultdict(int, meminfo())
    total, available, free = (entries.pop(key) for key in ("MemTotal", "MemAvailable", "MemFree"))
    zram = zram_used()
    app = entries["AnonPages"] + entries["Shmem"]
    kernel = sum(entries[key] for key in ("SUnreclaim", "KernelStack", "PageTables"))
    cache = max(0, sum(entries[key] for key in ("Cached", "Buffers", "SReclaimable")) - entries["Shmem"])
    psi, level = pressure()
    return {
        "ram_used": total - available, "ram_total": total,
        "mem_parts": [("App", app), ("Kernel", kernel), ("Compressed", zram), ("Cache", cache), ("Free", free)],
        "pressure": level, "pressure_note": f"PSI {psi:.1f}%",
        "swap_used": entries["SwapTotal"] - entries["SwapFree"], "swap_total": entries["SwapTotal"],
    }

def fraction(current: CpuTimes, previous: CpuTimes, index: int) -> float:
    total = current[0] - previous[0]
    return 0 if total <= 0 else 100 * (current[index] - previous[index]) / total


def sampler() -> None:
    pc, pn, pd, pt = cpu_times(), net(), disk(), time.time()
    processes, top = process_readings(), dict[str, object](cpu=[], mem=[], disk=[])
    for tick in count(1):
        time.sleep(1)
        c, n, d, t = cpu_times(), net(), disk(), time.time()
        dt = t - pt
        cores = [round(100 - fraction(c[i], pc[i], 1), 1) for i in range(1, len(c))]
        if tick % 2 == 0:
            top, processes = top_since(sampled := process_readings(), processes), sampled
        mem, st = memory(), os.statvfs("/")
        now = {
            "host": socket.gethostname(), "model": LOCAL["model"], "os": "Linux",
            "cpu": round(100 - fraction(c[0], pc[0], 1), 1), "usr": round(fraction(c[0], pc[0], 2), 1),
            "sys": round(fraction(c[0], pc[0], 3), 1), "cores": cores, "core_types": "P" * len(cores),
            "core_note": LOCAL["core_note"], "temp": temp(), "load": os.getloadavg(),
            **mem,
            "ssd_used": (st.f_blocks - st.f_bfree) * st.f_frsize, "ssd_total": st.f_blocks * st.f_frsize,
            "rx": (n[0] - pn[0]) / dt, "tx": (n[1] - pn[1]) / dt, "rd": (d[0] - pd[0]) / dt, "wr": (d[1] - pd[1]) / dt,
            "uptime": float(read("/proc/uptime").split()[0]), "links": link(),
            "top": top, "disk_scope": "cgroup", "conn": list(conn),
        }
        with lock:
            record(LOCAL["id"], now)
        pc, pn, pd, pt = c, n, d, t


PAGE_PATH = Path(__file__).resolve().with_name("index.html")


def _quiet_log(self: BaseHTTPRequestHandler, *args: object) -> None:
    del self, args


class H(BaseHTTPRequestHandler):
    log_message: Callable[..., None] = _quiet_log

    def do_POST(self) -> None:
        status = 204
        try:
            msg = cast(dict[str, object], json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0)))))
            hid = cast(str, msg.get("id"))
            if hid in hosts and hid != LOCAL["id"]:
                with lock:
                    record(hid, cast(Sample, msg["now"]))
        except Exception:
            status = 400
        self.send_response(status)
        self.end_headers()

    def do_GET(self) -> None:
        path = self.path.split("?", 1)[0]
        if path in ("/favicon.png", "/favicon.svg"):
            body = (PAGE_PATH.parent.parent / path[1:]).read_bytes()
            ctype = "image/png" if path.endswith(".png") else "image/svg+xml"
        elif path.startswith("/api"):
            at = time.time()
            with lock:
                body = json.dumps({"hosts": [
                    {"id": key, "name": name, "online": at - host.seen < 6, "now": host.now, "hist": host.hist}
                    for key, name in ORDER for host in (hosts[key],)
                ]}).encode()
            ctype = "application/json"
        else:
            body, ctype = PAGE_PATH.read_bytes(), "text/html; charset=utf-8"
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class LinkLocalHTTPServer(ThreadingHTTPServer):
    address_family: int = socket.AF_INET6


def main() -> None:
    port = int(os.environ.get("PORT", CONFIG["port"]))
    server = ThreadingHTTPServer((CONFIG["bind"], port), H)
    if link := CONFIG["link_local"]:
        if not IPv6Address(link["address"]).is_link_local:
            raise ValueError("Machines IPv6 listener requires a link-local address")
        address = (link["address"], port, 0, socket.if_nametoindex(link["interface"]))
        threading.Thread(target=LinkLocalHTTPServer(address, H).serve_forever, daemon=True).start()
    threading.Thread(target=sampler, daemon=True).start()
    threading.Thread(target=conn_loop, daemon=True).start()
    with server:
        server.serve_forever()


if __name__ == "__main__":
    main()
