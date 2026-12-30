#!/usr/bin/env python3
"""Push this Mac's CPU, memory, SSD, and network stats to the Machines dashboard."""

import ctypes
import json
import os
import re
import subprocess
import time
from collections import defaultdict, deque
from collections.abc import Iterator
from itertools import count
from typing import Optional, Union, cast, final

from transport import Push, parse_args, post

Counter = tuple[int, int]
Cpu = tuple[int, int, int]
Connection = tuple[int, int, Optional[int]]
PendingProbe = Optional[tuple["subprocess.Popen[bytes]", float]]
_RUSAGE = (ctypes.c_uint64 * 24)()


@final
class Mach:
    def __init__(self) -> None:
        """Bind Mach processor counters and rusage_info_v2."""
        lib = self.lib = ctypes.CDLL("/usr/lib/libSystem.dylib")
        lib.mach_host_self.restype = ctypes.c_uint
        lib.host_processor_info.argtypes = [ctypes.c_uint, ctypes.c_int, ctypes.POINTER(ctypes.c_uint),
                                            ctypes.POINTER(ctypes.POINTER(ctypes.c_uint)), ctypes.POINTER(ctypes.c_uint)]
        lib.vm_deallocate.argtypes = [ctypes.c_uint, ctypes.c_size_t, ctypes.c_size_t]
        lib.proc_pid_rusage.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_void_p]
        self.host = cast(int, lib.mach_host_self())
        self.task = ctypes.c_uint.in_dll(lib, "mach_task_self_").value

    def ticks(self) -> list[Cpu]:
        n, info, size = ctypes.c_uint(), ctypes.POINTER(ctypes.c_uint)(), ctypes.c_uint()
        self.lib.host_processor_info(self.host, 2, ctypes.byref(n), ctypes.byref(info), ctypes.byref(size))
        rows = [(info[i] + info[i + 3], info[i + 1], info[i + 2]) for i in range(0, n.value * 4, 4)]
        self.lib.vm_deallocate(self.task, ctypes.cast(info, ctypes.c_void_p).value, size.value * 4)
        return rows

    def diskio(self, pid: int) -> Optional[Counter]:
        return (_RUSAGE[18], _RUSAGE[19]) if self.lib.proc_pid_rusage(pid, 2, _RUSAGE) == 0 else None


def run(*argv: str) -> str:
    return subprocess.run(argv, capture_output=True, text=True, encoding="utf-8", errors="replace").stdout


def sysctl(*names: str) -> list[str]:
    return run("/usr/sbin/sysctl", "-n", *names).strip().splitlines()


def swap_bytes(kind: str, report: str) -> Union[int, float]:
    return float(match[1]) * 1048576 if (match := re.search(kind + r" = ([\d.]+)M", report)) else 0


def mem(total: int) -> dict[str, object]:
    txt = run("/usr/bin/vm_stat")
    ps = int(cast(re.Match[str], re.search(r"page size of (\d+)", txt)).group(1))
    counters = defaultdict(int, {match[1].strip(): int(match[2])
                                 for match in re.finditer(r"^([^:\n]+):\s+(\d+)\.?$", txt, re.M)})
    app = max(0, counters["Anonymous pages"] - counters["Pages purgeable"]) * ps
    wired = counters["Pages wired down"] * ps
    compressed = counters["Pages occupied by compressor"] * ps
    level, swap = sysctl("kern.memorystatus_vm_pressure_level", "vm.swapusage")
    used = app + wired + compressed
    return {"ram_used": used, "ram_total": total,
            "mem_parts": [("App", app), ("Wired", wired), ("Compressed", compressed), ("Free", max(0, total - used))],
            "pressure": int(level), "swap_used": swap_bytes("used", swap), "swap_total": swap_bytes("total", swap)}


def io_counts() -> tuple[int, int, int, int]:
    rows = (line.split() for line in run("/usr/sbin/netstat", "-ibn").splitlines()[1:])
    interfaces = [row for row in rows if len(row) >= 11 and row[0].startswith("en") and row[2].startswith("<Link")]
    rx, tx = sum(int(row[6]) for row in interfaces), sum(int(row[9]) for row in interfaces)
    txt = run("/usr/sbin/ioreg", "-c", "IOBlockStorageDriver", "-r", "-w0", "-k", "Statistics")
    read, written = (sum(map(int, re.findall(rf'"Bytes \({kind}\)"=(\d+)', txt))) for kind in ("Read", "Write"))
    return rx, tx, read, written


def links(hardware: dict[str, str]) -> list[str]:
    if match := re.search(r"interface: (\S+)", run("/sbin/route", "-n", "get", "default")):
        name = hardware.get(match[1], match[1])
        labels = {"Wi-Fi": "Wi-Fi", "Ethernet": "Ethernet", "Thunderbolt": "Ethernet"}
        return [next((label for term, label in labels.items() if term in name), name)]
    return []


def rates(current: tuple[int, ...], previous: tuple[int, ...], span: float) -> Iterator[Union[int, float]]:
    return (max(0, (now - before) / span) for now, before in zip(current, previous))


def procs(mach: Mach, previous: dict[int, Counter], span: float) -> tuple[dict[str, object], dict[int, Counter]]:
    parts = (line.split(None, 3) for line in run("/bin/ps", "-Ao", "pid=,pcpu=,rss=,comm=").splitlines())
    rows = [(int(pid), float(cpu), int(rss) * 1024, os.path.basename(command) or command)
            for fields in parts if len(fields) == 4 for pid, cpu, rss, command in (fields,)]
    counters = {pid: io for pid, _, _, _ in rows if (io := mach.diskio(pid)) is not None}
    shared = previous.keys() & counters.keys() if span > 0 else set[int]()
    disk_rates = ((pid, name, *rates(counters[pid], previous[pid], span)) for pid, _, _, name in rows if pid in shared)
    disks = [(pid, name, round(read), round(write)) for pid, name, read, write in disk_rates if read + write > 0]
    return {
        "cpu": [(pid, name, cpu) for pid, cpu, _, name in sorted(rows, key=lambda row: -row[1])[:15]],
        "mem": [(pid, name, rss) for pid, _, rss, name in sorted(rows, key=lambda row: -row[2])[:15]],
        "disk": sorted(disks, key=lambda row: -(row[2] + row[3]))[:15],
    }, counters


def poll_probe(url: str, pending: PendingProbe, rows: deque[Connection]) -> PendingProbe:
    if pending:
        process, start = pending
        if process.poll() is None:
            if time.time() - start < 3:
                return pending
            process.kill()
            process.wait()
        raw = cast(bytes, process.stdout.read()) if process.stdout else b""
        output = raw.decode().split()
        ok = len(output) == 2 and output[0] != "000"
        rows.append((int(start), int(ok), round(float(output[1]) * 1000) if ok else None))
    if not rows or time.time() - rows[-1][0] >= 5:
        return subprocess.Popen(
            ["/usr/bin/curl", "-s", "-o", "/dev/null", "-w", "%{http_code} %{time_connect}",
             "--connect-timeout", "1", "--max-time", "2", url],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL), time.time()
    return None


def activity(current: list[Cpu], prior: list[Cpu]) -> dict[str, object]:
    changes = [(u - u0, s - s0, i - i0) for (u, s, i), (u0, s0, i0) in zip(current, prior)]
    cores = [round(100 * (u + s) / total, 1) if (total := u + s + i) > 0 else 0.0 for u, s, i in changes]
    user, kernel, idle = (sum(row[index] for row in changes) for index in range(3))
    total = max(1, user + kernel + idle)
    return {"cpu": round(100 * (user + kernel) / total, 1), "usr": round(100 * user / total, 1),
            "sys": round(100 * kernel / total, 1), "cores": cores}


def main() -> None:
    args = parse_args()
    mach = Mach()
    model = sysctl("machdep.cpu.brand_string")[0]
    total_memory = int(sysctl("hw.memsize")[0])
    try:
        performance, efficiency = map(int, sysctl("hw.perflevel0.logicalcpu", "hw.perflevel1.logicalcpu"))
    except Exception:
        performance, efficiency = int(sysctl("hw.ncpu")[0]), 0
    boot = int(cast(re.Match[str], re.search(r"sec = (\d+)", sysctl("kern.boottime")[0]))[1])
    hardware = {match[2]: match[1] for block in run("/usr/sbin/networksetup", "-listallhardwareports").split("\n\n")
                if (match := re.search(r"Hardware Port: (.+)\nDevice: (\S+)", block))}
    pending: PendingProbe = None
    connections: deque[Connection] = deque(maxlen=60)
    pc, prior_io, pt, iot = mach.ticks(), io_counts(), time.time(), time.time()
    (top, io), lk = procs(mach, {}, 0), links(hardware)
    for tick in count(1):
        time.sleep(1)
        c, current_io, t = mach.ticks(), io_counts(), time.time()
        dt = t - pt
        cpu = activity(c, pc)
        if tick % 3 == 0:
            next_io = time.time()
            top, io = procs(mach, io, next_io - iot)
            iot = next_io
        if tick % 10 == 0:
            lk = links(hardware)
        if isinstance(args, Push):
            pending = poll_probe(args.probe_url, pending, connections)
        st = os.statvfs("/System/Volumes/Data")
        now: dict[str, object] = {
            "host": os.uname().nodename, "model": model, "os": "macOS",
            **cpu,
            "core_types": "E" * efficiency + "P" * performance, "core_note": f"{efficiency}E + {performance}P",
            "temp": None, "load": list(os.getloadavg()),
            "ssd_used": (st.f_blocks - st.f_bavail) * st.f_frsize, "ssd_total": st.f_blocks * st.f_frsize,
            **dict(zip(("rx", "tx", "rd", "wr"), rates(current_io, prior_io, dt))),
            "uptime": time.time() - boot, "links": lk, "top": top, "disk_scope": "user", "conn": list(connections),
        }
        now.update(mem(total_memory))
        payload = {"id": args.host_id or "--test", "now": now}
        if isinstance(args, Push):
            post(payload, args.targets)
            pc, prior_io, pt = c, current_io, t
        else:
            print(json.dumps(payload)[:1500])
            print("loop", round(time.time() - pt, 3))
            return


if __name__ == "__main__":
    main()
