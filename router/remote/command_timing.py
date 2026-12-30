"""Publish elapsed command and setup time from the host's monotonic clock."""
from collections.abc import Generator, Mapping
from contextlib import contextmanager, suppress
import json
import os
from pathlib import Path
import time
from typing import Callable, Optional, TypedDict, cast, final


COMMAND_TIMING_MARK = "# Command timing helper embedded by Heavy."
JOB_TIMING_FIELDS = ("command_s", "setup_s", "setup_phases", "reconnect_command_s")
CommandTiming = TypedDict("CommandTiming", {"setup_started": float, "setup_ended": Optional[float], "started": Optional[float],
                                            "ended": Optional[float], "active": Optional[tuple[str, float]], "phases": dict[str, float]})


def embed_command_timing(source: str) -> str:
    if source.count(COMMAND_TIMING_MARK) != 1:
        raise ValueError("expected one command timing helper marker")
    return source.replace(COMMAND_TIMING_MARK, Path(__file__).read_text(), 1)


def command_timing_path(base: str, job: str, detached: object) -> str:
    if detached:
        return os.path.join(base, "jobs", job + ".remote", "command-timing.json")
    return os.path.join(base, "results", job + ".command-timing.json")


def write_timing(path: str, data: Mapping[str, object]) -> None:
    with open(path + ".new", "w") as stream:
        json.dump(data, stream)
    os.replace(path + ".new", path)


def write_dependency_timing(path: str, durations: Mapping[str, object], log: Callable[[str], object]) -> None:
    try:
        write_timing(path, {key: round(value, 3) if isinstance(value, float) else value for key, value in durations.items()})
    except OSError as error:
        log("dependency timing unavailable: %s" % error)


@final
class RunnerCommandClock:
    def __init__(self, base: str, header: Mapping[str, object]) -> None:
        self.path = (command_timing_path(base, cast(str, header["job_id"]), header.get("detached"))
                     if header.get("command_timing") else None)
        self.setup_started = time.monotonic()
        self.started = self.ended = self.setup_ended = self.active = None
        self.phases: dict[str, float] = {}
        self.save()

    def save(self) -> None:
        if self.path is None:
            return
        with suppress(OSError):
            write_timing(self.path, dict(setup_started=self.setup_started, setup_ended=self.setup_ended,
                                         started=self.started, ended=self.ended, active=self.active, phases=self.phases))

    @contextmanager
    def phase(self, name: str, totals: Optional[dict[str, float]] = None) -> Generator[None, None, None]:
        started = time.monotonic()
        self.active = (name, started)
        self.save()
        try:
            yield
        finally:
            self.phases[name] = time.monotonic() - started
            self.active = None
            if totals is not None:
                totals[name] = self.phases[name]
            self.save()

    def start(self) -> None:
        self.started = self.setup_ended = time.monotonic()
        self.save()

    def finish(self) -> None:
        if self.setup_ended is None:
            self.setup_ended = time.monotonic()
        elif self.started is not None and self.ended is None:
            self.ended = time.monotonic()
        else:
            return
        self.save()


def command_timing_sample(path: str, finished: bool = False) -> Optional[dict[str, object]]:
    try:
        with open(path) as stream:
            state = cast(CommandTiming, json.load(stream))
    except (OSError, ValueError):
        return None
    now = time.monotonic()
    setup = dict(state["phases"])
    if state["active"]:
        name, started = state["active"]
        setup[name] = max(0, now - started)
    setup["runner_setup_s"] = max(0, (state["setup_ended"] or now) - state["setup_started"] - sum(setup.values()))
    started, ended = state["started"], state["ended"]
    return dict(command_s=max(0, (ended or now) - started) if started is not None else None,
                running=started is not None and ended is None and not finished, setup_phases=setup)
