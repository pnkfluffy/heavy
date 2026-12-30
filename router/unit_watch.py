"""Event-driven systemd user service monitor: journal cursor + failed/stuck check, quiet per-owner alerts."""
from collections import defaultdict
import fnmatch, json, os, re, socket, subprocess, sys, time
from pathlib import Path
from typing import Callable, Mapping, Optional, cast

import heavy, io_state, locks, notify, site_config

PROPS = ("Id", "LoadState", "ActiveState", "SubState", "UnitFileState", "FragmentPath", "Type", "Result",
         "ExecMainStatus", "SuccessExitStatus", "InvocationID", "InactiveExitTimestamp",
         "StateChangeTimestamp", "TimeoutStartUSec", "RuntimeMaxUSec")
MID_KINDS = {
    "de5b426a63be47a7b6ac3eaac82e2f6f": "stopping",
    "9d1aaa27d60140bd96365438aad20286": "stopped",
    "7d4958e842da4a758f6c1cdc7b36dcc5": "starting",
    "39f53479d3a045ac8e11786248231fbf": "started",
    "98e322203f7a4ed290d09fe03c09fe15": "exit",
    "d9b373ed55a64feb8242e02dbe79a49c": "failed",
    "be02cf6855d2428ba40df7e9d022f03d": "failed_start",
    "5eb03494b6584870a536b337290809b3": "restart",
}
MSG_PREFIX = (
    ("Stopping ", "stopping"), ("Stopped ", "stopped"), ("Starting ", "starting"),
    ("Finished ", "finished"), ("Started ", "started"), ("Failed to start ", "failed_start"),
)
MSG_SUBSTR = (
    ("Main process exited", "exit"), ("Control process exited", "exit"),
    ("Failed with result", "failed"), ("Scheduled restart job", "restart"),
    ("Deactivated successfully", "deactivated"),
)
DUR_UNITS = {"us": 1e-6, "ms": 1e-3, "s": 1.0, "min": 60.0, "h": 3600.0, "d": 86400.0, "w": 604800.0}
DUR_RE = re.compile(r"(\d+(?:\.\d+)?)\s*(us|ms|min|s|h|d|w)\b")
NUM_FIELDS = ("last_fail", "first_fail", "last_ok", "last_start", "stopping_ts", "last_fail_alert", "last_rec_alert", "fail_count")
EMPTY_REC: dict[str, object] = {
    "fails": [], "ok_restarts": [], "fail_count": 0, "last_fail": 0.0, "first_fail": 0.0, "last_ok": 0.0,
    "last_start": 0.0, "exit_status": None, "exit_code": "", "result": "",
    "stopping_inv": "", "stopping_ts": 0.0, "stopped_inv": "", "clean_inv": "", "failed_invs": [],
    "alerted": False, "alert_kind": "", "last_fail_alert": 0.0, "last_rec_alert": 0.0,
}
Sender = Callable[[str, str], bool]
Row = Mapping[str, object]


class WatchError(RuntimeError):
    """Raised when systemctl or journalctl fails so the caller changes no state and alerts."""


def _int(val: object) -> Optional[int]:
    text = str(val).strip() if val is not None else ""
    return int(text) if text.lstrip("-").isdigit() else None


def _parse_ts(val: object) -> float:
    text = str(val or "").strip()
    return float(int(text[1:])) if text.startswith("@") and text[1:].isdigit() else 0.0


def parse_duration_s(val: object) -> Optional[float]:
    text = str(val or "").strip().lower()
    if not text or text == "infinity":
        return None
    total = sum(float(n) * DUR_UNITS[u] for n, u in DUR_RE.findall(text))
    return total if total > 0 else None


def fmt_time(ts: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M %Z", time.localtime(ts))


def owner_of(unit: str, settings: Row, fallback: str = "") -> str:
    owners = cast("Mapping[str, str]", settings["owners"])
    best = max((k for k in owners if unit.startswith(k)), key=len, default="")
    return owners[best] if best else str(settings["default_target"] or fallback)


def allowed_exits(unit: str, info: Row, settings: Row) -> set[int]:
    table = cast("Mapping[str, list[int]]", settings["allowed_exits"])
    tmpl = unit.split("@", 1)[0] + "@.service"
    return {*cast("list[int]", info.get("success_exits", ())), *table.get(unit, ()), *table.get(tmpl, ())}


def _clean_exit(result: str, status: Optional[int], allowed: set[int]) -> bool:
    return status in allowed or (result in ("", "success") and status in (None, 0))


def _cooled(last_ts: float, now: float, cooldown: float) -> bool:
    return last_ts <= 0.0 or now - last_ts >= cooldown


def parse_journal_entry(row: Row) -> Optional[dict[str, object]]:
    unit = str(row.get("USER_UNIT") or row.get("UNIT", ""))
    if not unit:
        return None
    raw_ts = row.get("__REALTIME_TIMESTAMP")
    ts = int(str(raw_ts)) / 1e6 if raw_ts is not None else float(cast(float, row.get("ts", 0.0)))
    inv = str(row.get("USER_INVOCATION_ID") or row.get("inv", ""))
    msg = str(row.get("MESSAGE") or row.get("msg", ""))
    kind = MID_KINDS.get(str(row.get("MESSAGE_ID", "")), "")
    if kind == "started" and msg.startswith("Finished "):
        kind = "finished"
    if not kind:
        kind = next((lbl for p, lbl in MSG_PREFIX if msg.startswith(p)), "")
    if not kind:
        kind = next((lbl for sub, lbl in MSG_SUBSTR if sub in msg), "")
    if not kind:
        return None
    out: dict[str, object] = {"ts": ts, "unit": unit, "inv": inv, "kind": kind}
    if kind == "exit":
        out["exit_code"], out["exit_status"] = str(row.get("EXIT_CODE", "")), _int(row.get("EXIT_STATUS"))
    elif kind in ("failed", "failed_start"):
        out["result"] = str(row.get("UNIT_RESULT", ""))
    return out


def _is_stopping(rec: dict[str, object], inv: str) -> bool:
    s_inv = str(rec["stopping_inv"])
    if s_inv:
        return not inv or inv == s_inv
    return float(cast(float, rec["stopping_ts"])) > 0.0


def _record_fail(rec: dict[str, object], ts: float, inv: str, result: str,
                 exit_code: str, exit_status: Optional[int]) -> None:
    failed_invs = cast("list[str]", rec["failed_invs"])
    fails = cast("list[float]", rec["fails"])
    dup = (bool(inv) and inv in failed_invs) or (not inv and bool(fails) and abs(ts - fails[-1]) <= 1.5)
    if not dup:
        fails.append(ts)
        rec["fail_count"] = int(cast(int, rec["fail_count"])) + 1
        if inv:
            failed_invs.append(inv)
            del failed_invs[:-12]
        rec["last_fail"] = max(float(cast(float, rec["last_fail"])), ts)
        if not float(cast(float, rec["first_fail"])):
            rec["first_fail"] = ts
    if result:
        rec["result"] = result
    if exit_code:
        rec["exit_code"] = exit_code
    if exit_status is not None:
        rec["exit_status"] = exit_status


def _count_transient(daily: dict[str, dict[str, int]], unit: str, ts: float) -> None:
    day = time.strftime("%Y-%m-%d", time.localtime(ts))
    bucket = daily.setdefault(day, {})
    bucket[unit] = int(bucket.get(unit, 0)) + 1


def _fmt_failure(unit: str, kind: str, rec: Row, stuck_s: float, limit_s: float, window: float, reminder: bool = False) -> str:
    first_ts = float(cast(float, rec["first_fail"])) or float(cast(float, rec["last_fail"]))
    period = f"{window / 60:g}m" if window % 60 == 0 else f"{window:g}s"
    if kind == "stuck":
        head = f"stuck starting {int(stuck_s // 60)}m (limit {int(limit_s // 60)}m), 1x"
        first_ts = float(cast(float, rec["last_start"])) or first_ts
    elif kind == "exit0":
        restarts = cast("list[float]", rec["ok_restarts"])
        head = f"exit 0 restarts, {len(restarts)}x in {period}"
        first_ts = restarts[0] if restarts else first_ts
    else:
        code = _int(rec["exit_status"])
        res = str(rec["result"] or "failed")
        prefix = "signal" if rec["exit_code"] == "killed" else "exit"
        status = f"{prefix} {code} ({res})" if code is not None else res
        if reminder:
            cnt = max(1, int(cast(int, rec["fail_count"])), len(cast("list[float]", rec["fails"])))
            head = f"{status}, {cnt} failures"
        else:
            head = f"{status}, {max(1, len(cast('list[float]', rec['fails'])))}x in {period}"
    when = f"since {fmt_time(first_ts)}" if reminder else f"first {fmt_time(first_ts)}"
    return f"- {unit}: {head}, {when}; journalctl --user -u {unit} -n 20"


def _apply_events(unit: str, unit_events: list[Row], rec: dict[str, object], is_oneshot: bool,
                  allowed: set[int], hold: float, window: float, now: float,
                  daily: dict[str, dict[str, int]]) -> None:
    for ev in sorted(unit_events, key=lambda item: float(cast(float, item["ts"]))):
        ts = float(cast(float, ev["ts"]))
        if now - ts > window:
            continue
        kind = str(ev["kind"])
        inv = str(ev.get("inv", ""))
        if kind == "stopping":
            rec["stopping_inv"], rec["stopping_ts"] = inv, max(ts, 1.0)
        elif kind == "stopped":
            if _is_stopping(rec, inv):
                rec["stopped_inv"] = inv or str(rec["stopped_inv"])
            rec["stopping_inv"], rec["stopping_ts"] = "", 0.0
        elif kind in ("starting", "started"):
            rec["last_start"] = max(float(cast(float, rec["last_start"])), ts)
            rec["stopped_inv"] = ""
            if not inv or inv != str(rec["stopping_inv"]):
                rec["stopping_inv"], rec["stopping_ts"] = "", 0.0
        elif kind == "finished":
            lf, prev_ok = float(cast(float, rec["last_fail"])), float(cast(float, rec["last_ok"]))
            rec["last_ok"] = max(prev_ok, ts)
            if not rec["alerted"] and lf > prev_ok and 0 <= ts - lf < hold:
                _count_transient(daily, unit, lf)
                rec["first_fail"] = 0.0
        elif kind == "deactivated":
            if is_oneshot and inv not in cast("list[str]", rec["failed_invs"]) and not _is_stopping(rec, inv):
                rec["last_ok"] = max(float(cast(float, rec["last_ok"])), ts)
        elif kind in ("exit", "failed", "failed_start"):
            if _is_stopping(rec, inv):
                rec["stopped_inv"] = inv or str(rec["stopped_inv"])
                continue
            if inv and inv == str(rec["clean_inv"]):
                continue
            ecode = str(ev.get("exit_code", rec["exit_code"]))
            estatus = _int(ev.get("exit_status")) if kind == "exit" else (_int(rec["exit_status"]) if inv in cast("list[str]", rec["failed_invs"]) else None)
            res = str(ev.get("result", "")) or ("signal" if ecode == "killed" else ("exit-code" if estatus not in (None, 0) else "success"))
            if _clean_exit(res, estatus, allowed):
                if inv:
                    rec["clean_inv"] = inv
            else:
                _record_fail(rec, ts, inv, res, ecode, estatus)
        elif kind == "restart":
            if inv not in cast("list[str]", rec["failed_invs"]) and not _is_stopping(rec, inv) and inv != str(rec["stopped_inv"]):
                cast("list[float]", rec["ok_restarts"]).append(ts)


def _update_unit(unit: str, info_opt: Optional[Row], unit_events: list[Row], prev: Optional[dict[str, object]],
                 settings: Row, now: float, boot_ts: float,
                 daily: dict[str, dict[str, int]]) -> tuple[Optional[dict[str, object]], Optional[tuple[str, str, float, float]]]:
    window = float(cast(float, settings["fail_window_s"]))
    hold = float(cast(float, settings["fail_hold_s"]))
    rec_hold = float(cast(float, settings["recovery_hold_s"]))
    cooldown = float(cast(float, settings["cooldown_s"]))
    info: Row = info_opt or {}
    allowed = allowed_exits(unit, info, settings)

    rec: dict[str, object] = {**EMPTY_REC, **(prev or {})}
    rec["fails"] = [float(t) for t in cast("list[float]", rec["fails"]) if now - float(t) <= window]
    rec["ok_restarts"] = [float(t) for t in cast("list[float]", rec["ok_restarts"]) if now - float(t) <= window]
    rec["failed_invs"] = list(cast("list[str]", rec["failed_invs"]))

    is_oneshot = info.get("kind") == "oneshot"
    active, sub = str(info.get("active", "")), str(info.get("sub", ""))
    _apply_events(unit, unit_events, rec, is_oneshot, allowed, hold, window, now, daily)

    stuck_s = 0.0
    limit_s = float(cast(float, info.get("timeout_start_s") or info.get("runtime_max_s") or settings["oneshot_default_limit_s"]))
    if active == "failed":
        inv = str(info.get("invocation", ""))
        res, estatus = str(info.get("result") or "exit-code"), _int(info.get("exit_status"))
        if not _is_stopping(rec, inv) and (not inv or inv != str(rec["stopped_inv"])) and not _clean_exit(res, estatus, allowed):
            _record_fail(rec, float(cast(float, info.get("state_ts", 0.0))) or now, inv, res, "", estatus)
    elif is_oneshot and active == "activating" and sub == "start":
        start_ts = float(cast(float, info.get("inactive_exit_ts", 0.0))) or float(cast(float, rec["last_start"]))
        if start_ts > 0 and now - start_ts > limit_s:
            stuck_s, rec["last_start"] = now - start_ts, start_ts

    running_daemon = not is_oneshot and active == "active" and sub == "running"
    fails, ok_restarts = cast("list[float]", rec["fails"]), cast("list[float]", rec["ok_restarts"])
    lf, lo = float(cast(float, rec["last_fail"])), float(cast(float, rec["last_ok"]))
    boot_ready = now - boot_ts >= float(cast(float, settings["boot_grace_s"]))
    last_fa = float(cast(float, rec["last_fail_alert"]))

    if not rec["alerted"]:
        if running_daemon and lf > lo and now - lf >= hold:
            rec["last_ok"] = lo = now
            rec["first_fail"] = 0.0
            _count_transient(daily, unit, lf)
        t_unrec = lf > lo and now - lf >= hold
        trigger = ("stuck" if stuck_s > 0 else "exit0" if len(ok_restarts) >= int(cast(int, settings["exit0_restart_count"]))
                   else "repeated" if len(fails) >= int(cast(int, settings["fail_burst_count"]))
                   else "unrecovered" if t_unrec else "")
        if trigger and boot_ready and _cooled(last_fa, now, cooldown):
            return rec, ("failed", trigger, stuck_s, limit_s)
        recent_alert = not _cooled(max(last_fa, float(cast(float, rec["last_rec_alert"]))), now, cooldown)
        keep = bool(fails or ok_restarts or recent_alert or rec["stopped_inv"] or rec["stopping_ts"])
        return (rec, None) if keep else (None, None)

    disabled = info.get("file_state") in ("disabled", "masked")
    retired = info_opt is None or (disabled and active == "inactive")
    no_recent_fail = lf == 0.0 or now - lf >= rec_hold
    no_recent_loop = rec["alert_kind"] != "exit0" or not ok_restarts or now - ok_restarts[-1] >= rec_hold
    good_run = lo > lf and (rec["alert_kind"] != "stuck" or active != "activating")
    clean_now = active != "failed" and stuck_s == 0.0 and no_recent_fail and no_recent_loop
    if clean_now and (retired or good_run or running_daemon):
        if _cooled(float(cast(float, rec["last_rec_alert"])), now, cooldown):
            note = "disabled" if retired else (f"active ({sub})" if running_daemon else "ran clean")
            return rec, ("recovered", note, 0.0, 0.0)
    rem_s = float(cast(float, settings.get("reminder_s", 86400)))
    still_bad = (not clean_now and active in ("failed", "activating", "active") and not disabled
                 and not rec["stopped_inv"] and not rec["stopping_ts"])
    if still_bad and boot_ready and rem_s > 0 and now - last_fa >= rem_s:
        return rec, ("reminder", str(rec["alert_kind"]), stuck_s, limit_s)
    return rec, None


def evaluate(units: Mapping[str, Row], events: list[Row], state: dict[str, object], settings: Row, now: float, *,
             boot_at: Optional[float] = None, host: str = "", fallback_target: str = "",
             send: Optional[Sender] = None) -> list[tuple[str, str, str]]:
    """Advance event-driven unit state by one tick. -> [(target, kind, text)] delivered."""
    tracked = cast("dict[str, dict[str, object]]", state.setdefault("units", {}))
    daily = cast("dict[str, dict[str, int]]", state.setdefault("daily_transient", {}))
    by_unit: dict[str, list[Row]] = defaultdict(list)
    for ev in events:
        by_unit[str(ev["unit"])].append(ev)

    pending: dict[str, dict[str, list[tuple[str, str, dict[str, object], float, float]]]] = {
        "failed": defaultdict(list), "reminder": defaultdict(list)}
    pending_rec: dict[str, list[tuple[str, str]]] = defaultdict(list)
    ignores, boot_ts = cast("list[str]", settings["ignore"]), (-1e9 if boot_at is None else boot_at)

    for unit in sorted(set(units) | set(tracked) | set(by_unit)):
        if any(fnmatch.fnmatchcase(unit, pat) for pat in ignores):
            tracked.pop(unit, None)
            continue
        new_rec, notice = _update_unit(unit, units.get(unit), by_unit[unit], tracked.get(unit),
                                       settings, now, boot_ts, daily)
        if new_rec is None:
            tracked.pop(unit, None)
        else:
            tracked[unit] = new_rec
        if notice:
            target = owner_of(unit, settings, fallback_target)
            if notice[0] == "recovered":
                pending_rec[target].append((unit, notice[1]))
            else:
                pending[notice[0]][target].append((unit, notice[1], cast("dict[str, object]", new_rec), notice[2], notice[3]))

    sent: list[tuple[str, str, str]] = []
    window = float(cast(float, settings["fail_window_s"]))
    label = host or socket.gethostname()
    for kind_lbl, verb, is_rem in (("failed", "failed", False), ("reminder", "still failing", True)):
        for target, items in sorted(pending[kind_lbl].items()):
            head = f"Services {verb} on {label} ({len(items)}):" if len(items) > 1 else f"Service {verb} on {label}:"
            lines = [head] + [_fmt_failure(u, trig, rec, st, lim, window, is_rem) for u, trig, rec, st, lim in sorted(items)]
            text = "\n".join(lines)
            if send is None or send(target, text):
                sent.append((target, kind_lbl, text))
                for unit, trig, _, _, _ in items:
                    tracked[unit].update(alerted=True, alert_kind=trig, last_fail_alert=now)

    for target, items in sorted(pending_rec.items()):
        head = f"Services recovered on {label} ({len(items)}):" if len(items) > 1 else f"Service recovered on {label}:"
        text = head + "\n" + "\n".join(f"- {u}: {note}" for u, note in sorted(items))
        if send is None or send(target, text):
            sent.append((target, "recovered", text))
            for unit, _ in items:
                tracked[unit].update(alerted=False, alert_kind="", fail_count=0, first_fail=0.0, last_fail=0.0,
                                     fails=[], ok_restarts=[], last_rec_alert=now)
    return sent


def _run_cmd(argv: list[str], timeout: int) -> str:
    try:
        proc = subprocess.run(argv, capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.SubprocessError) as err:
        raise WatchError(f"{argv[0]} failed: {err}") from err
    if proc.returncode != 0:
        raise WatchError(f"{argv[0]} exit {proc.returncode}: {proc.stderr.strip()[:120]}")
    return proc.stdout


def discover_units(unit_dir: Path, *, extra_units: Optional[set[str]] = None) -> dict[str, dict[str, object]]:
    """Query systemd for watched user services. Raises WatchError on systemctl failure."""
    extras: set[str] = extra_units or set()
    names: set[str] = set(extras)
    if unit_dir.is_dir():
        names.update(p.name for p in unit_dir.iterdir() if p.name.endswith(".service") and "@." not in p.name)
    listed = _run_cmd(["systemctl", "--user", "list-units", "--type=service", "--all",
                       "--no-pager", "--no-legend", "--plain"], 15)
    for line in listed.splitlines():
        tok = line.split(None, 1)[0]
        if "@" in tok:
            names.add(tok)
    if not names:
        return {}
    raw = _run_cmd(["systemctl", "--user", "show", "--timestamp=unix", "--no-pager",
                    *(f"--property={p}" for p in PROPS), *sorted(names)], 20)
    prefix, out = str(unit_dir) + os.sep, {}
    for block in raw.strip().split("\n\n"):
        row = dict(line.split("=", 1) for line in block.splitlines() if "=" in line)
        uid = row.get("Id", "")
        if uid and row.get("LoadState") != "masked" and (row.get("FragmentPath", "").startswith(prefix) or uid in extras):
            exits = [c for tok in row.get("SuccessExitStatus", "").split() if (c := _int(tok)) is not None]
            out[uid] = {
                "active": row.get("ActiveState", ""), "sub": row.get("SubState", ""),
                "file_state": row.get("UnitFileState", ""), "kind": row.get("Type", ""),
                "result": row.get("Result", ""), "exit_status": _int(row.get("ExecMainStatus")),
                "success_exits": exits, "invocation": row.get("InvocationID", ""),
                "inactive_exit_ts": _parse_ts(row.get("InactiveExitTimestamp")),
                "state_ts": _parse_ts(row.get("StateChangeTimestamp")),
                "timeout_start_s": parse_duration_s(row.get("TimeoutStartUSec")),
                "runtime_max_s": parse_duration_s(row.get("RuntimeMaxUSec")),
            }
    return out


def _cursor_valid(base: list[str], cursor: str, since: float) -> bool:
    try:
        row = json.loads(_run_cmd([*base, "--cursor", cursor, "-n", "+1"], 10))
    except (WatchError, ValueError):
        return False
    return (isinstance(row, dict) and row.get("__CURSOR") == cursor
            and int(str(row.get("__REALTIME_TIMESTAMP", 0))) / 1e6 >= since)


def read_journal(cursor: str, since: float, units: Mapping[str, object]) -> tuple[list[dict[str, object]], str, bool]:
    """Read systemd user journal events since cursor (or since epoch). Returns (events, new_cursor, fell_back)."""
    probe_base = ["journalctl", "--user", "_COMM=systemd", "-o", "json", "--no-pager"]
    fell_back = bool(cursor) and not _cursor_valid(probe_base, cursor, since)
    args = ["--after-cursor", cursor] if (cursor and not fell_back) else ["--since", f"@{int(max(0.0, since))}"]
    stdout = _run_cmd([*probe_base, "--show-cursor", *args], 20)

    events: list[dict[str, object]] = []
    new_cursor = "" if fell_back else cursor
    for line in stdout.splitlines():
        if line.startswith("-- cursor: "):
            new_cursor = line[len("-- cursor: "):].strip()
            continue
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if isinstance(row, dict):
            new_cursor = str(row.get("__CURSOR", new_cursor))
            parsed = parse_journal_entry(row)
            if parsed and str(parsed["unit"]) in units and float(cast(float, parsed["ts"])) >= since:
                events.append(parsed)
    return events, new_cursor, fell_back


def _valid_state(raw: object) -> bool:
    if not isinstance(raw, dict):
        return False
    units = raw.get("units", {})
    if (not isinstance(units, dict) or not isinstance(raw.get("cursor", ""), str)
            or not isinstance(raw.get("cursor_ts", 0), (int, float))
            or not isinstance(raw.get("daily_transient", {}), dict)):
        return False
    return all(
        isinstance(r, dict)
        and all(isinstance(r.get(k, []), list) for k in ("fails", "ok_restarts", "failed_invs"))
        and all(isinstance(r.get(k, 0.0), (int, float)) for k in NUM_FIELDS)
        for r in units.values()
    )


def _load_state(path: Path) -> tuple[dict[str, object], str]:
    if not path.exists():
        return {}, "missing state file"
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as err:
        return {}, f"unreadable state file ({type(err).__name__})"
    if not _valid_state(raw):
        return {}, "invalid state file shape"
    return cast("dict[str, object]", raw), ""


def mark_alerted(unit: str, reason: str, *, state_path: Optional[str] = None, now: Optional[float] = None) -> None:
    path = Path(state_path or os.path.join(heavy.DATA, "unit-watch.json"))
    path.parent.mkdir(parents=True, exist_ok=True)
    with locks.held(str(path) + ".lock"):
        state, _ = _load_state(path)
        ts = time.time() if now is None else now
        cast("dict[str, object]", state.setdefault("units", {}))[unit] = {
            **EMPTY_REC, "fail_count": 1, "first_fail": ts, "last_fail": ts, "result": reason,
            "alerted": True, "alert_kind": "self", "last_fail_alert": ts}
        io_state.write_json(str(path), state)


def tick(router_cfg: Row, *, state_path: Optional[str] = None, now: Optional[float] = None,
         dry: bool = False, extra_units: Optional[set[str]] = None) -> list[tuple[str, str, str]]:
    settings = cast("Optional[Row]", site_config.get("unit_alerts", None))
    alerts_cfg = cast("Optional[Row]", router_cfg.get("mini_alerts"))
    if sys.platform != "linux" or not settings or not settings.get("enabled") or not alerts_cfg or alerts_cfg.get("enabled") is False:
        return []
    path = Path(state_path or os.path.join(heavy.DATA, "unit-watch.json"))
    path.parent.mkdir(parents=True, exist_ok=True)
    with locks.attempt(str(path) + ".lock") as lock:
        if lock is None:
            return []
        cur = time.time() if now is None else now
        state, rebuild_reason = _load_state(path)
        window = float(cast(float, settings["fail_window_s"]))
        cursor, cursor_ts = str(state.get("cursor", "")), float(cast(float, state.get("cursor_ts", 0.0)))
        if not rebuild_reason and (not cursor or cur - cursor_ts > window):
            rebuild_reason, cursor = "missing or stale cursor", ""
        units = discover_units(Path(site_config.REAL_HOME) / ".config/systemd/user", extra_units=extra_units)
        events, new_cursor, fell_back = read_journal(cursor, cur - window, units)
        if fell_back:
            rebuild_reason = "journal cursor rebuilt"
        alerts = dict(alerts_cfg)
        ncfg = {**alerts, **cast("Row", alerts.setdefault("notify", {}))}
        fallback_target = str(alerts.setdefault("topic", ""))
        default_target = str(settings["default_target"] or fallback_target)
        uptime = Path("/proc/uptime")
        boot_at = cur - float(uptime.read_text().split()[0]) if uptime.is_file() else None
        checked_write = False

        def _send(target: str, text: str) -> bool:
            nonlocal checked_write
            if not checked_write:
                io_state.write_json(str(path), state)
                checked_write = True
            return notify.send("event", text, target, ncfg).delivered

        sender: Sender = (lambda _t, _m: True) if dry else _send
        sent: list[tuple[str, str, str]] = []
        if rebuild_reason:
            for rec in cast("dict[str, dict[str, object]]", state.get("units", {})).values():
                rec["fails"], rec["ok_restarts"], rec["failed_invs"] = [], [], []
            if not state.get("rebuild_notified"):
                notice = f"unit-watch rebuilt from last {int(window // 60)}m on {socket.gethostname()} ({rebuild_reason})."
                if sender(default_target, notice):
                    sent.append((default_target, "notice", notice))
                    state["rebuild_notified"] = True
        else:
            state.pop("rebuild_notified", None)
        sent.extend(evaluate(units, events, state, settings, cur, boot_at=boot_at,
                             fallback_target=fallback_target, send=sender))
        state["cursor"], state["cursor_ts"] = new_cursor, cur
        if not dry:
            io_state.write_json(str(path), state)
        return sent
