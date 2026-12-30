"""Launch arguments and HTTP transport for the Mac sampler."""

import argparse
import json
import subprocess
from collections.abc import Mapping, Sequence
from typing import Literal, NamedTuple, Optional, Union, cast


class Preview(NamedTuple):
    host_id: Optional[str]
    targets: list[str]
    probe_url: Optional[str]
    test: Literal[True] = True


class Push(NamedTuple):
    host_id: str
    targets: list[str]
    probe_url: str
    test: Literal[False] = False


def parse_args(argv: Optional[Sequence[str]] = None) -> Union[Preview, Push]:
    parser = argparse.ArgumentParser(description="Send Mac samples to the Machines dashboard.")
    parser.add_argument("host_id", nargs="?", metavar="HOST_ID", help="Machine ID from the dashboard config")
    parser.add_argument("targets", nargs="*", metavar="PUSH_URL", help="Dashboard push URLs in fallback order")
    parser.add_argument("--probe-url", help="HTTP URL for the internet reachability probe")
    parser.add_argument("--test", action="store_true", help="Print one sample locally and exit")
    args = vars(parser.parse_args(argv))
    host, probe = cast(Optional[str], args["host_id"]), cast(Optional[str], args["probe_url"])
    targets = cast(list[str], args["targets"])
    if args["test"]:
        return Preview(host, targets, probe)
    if host and targets and probe:
        return Push(host, targets, probe)
    parser.error("HOST_ID, at least one PUSH_URL, and --probe-url are required")


def post(payload: Mapping[str, object], targets: list[str]) -> None:
    """Use system curl so launchd's local network privacy rules permit a push."""
    data = json.dumps(payload).encode()
    for index, url in enumerate(targets):
        response = subprocess.run(
            ["/usr/bin/curl", "-s", "-o", "/dev/null", "-w", "%{http_code}", "--max-time", "2",
             "-H", "Content-Type: application/json", "--data-binary", "@-", url],
            input=data, capture_output=True)
        if response.stdout.strip() == b"204":
            targets[:index + 1] = [url, *targets[:index]]
            return
