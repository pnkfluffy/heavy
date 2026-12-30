"""Alerts through one interface: send(channel, text, target, settings) -> Receipt.

channel  "event": a logged event; an adapter may skip a text that it already delivered to the target.
         "direct": a direct message to the configured recipient (for example the watcher's stall alert).
target   where the alert goes: a string that the adapter reads (a room, a channel name, an address). Its form is
         the adapter's; check_target() tests it against the site setting notify.target_pattern and the adapter.

The adapter is settings["adapter"], else the site setting notify.adapter (config/site.json):
  stdout   one JSON line {"channel", "target", "text"} on standard output; always delivered.
  webhook  POST of the same JSON object to settings["url"] (settings["headers"], settings["timeout_s"] = 20);
           delivered on an HTTP 2xx answer.
  argv     settings["argv"]: a command; "{channel}", "{target}" and "{text}" in each argument are replaced. Delivered
           on exit 0 (put "--" before a bare "{text}" when the command takes options); with settings["reply"] == "json-ok" its standard output must also be a JSON object with
           "ok": true. settings["cwd"], settings["timeout_s"] = 20.
  <name>   any other name is a Python module beside this one (or on sys.path) with
           send(channel, text, target, settings) -> Receipt and, optionally, check_target(target, settings) -> an
           error message or None. A site keeps its own delivery in such a module.

settings["data"], when set, is a JSON value that travels with the text: the stdout line and the webhook body get it
as "data", and the argv adapter replaces "{json}" with it. settings["env"] adds environment variables to the argv
command.

A failure to deliver (also a missing adapter, a redirect or a broken HTTP answer) is a Receipt with delivered False; the caller keeps the alert and tries
again. Only a wrong channel name (a code error) raises ValueError.
"""
import http.client
import importlib
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import ModuleType
from typing import Optional, cast

import site_config

CHANNELS = ("event", "direct")
TIMEOUT_S = 20
PLACEHOLDER = re.compile(r"\{channel\}|\{target\}|\{text\}|\{json\}")
Settings = Mapping[str, object]


@dataclass(eq=False)
class Receipt:
    """The result of one send: delivered (bool), the adapter and channel, and a short detail."""
    delivered: bool
    adapter: Optional[str]
    channel: str
    detail: str = ""

    def __post_init__(self) -> None:
        self.delivered = bool(self.delivered)

    def __bool__(self) -> bool:
        return self.delivered


def adapter_name(settings: Optional[Settings] = None) -> Optional[str]:
    """settings["adapter"], else the site setting notify.adapter, else None (no adapter: nothing is delivered)."""
    name = (settings or {}).get("adapter")
    return cast("Optional[str]", name or site_config.get("notify.adapter", None) or None)


def target_pattern() -> Optional[str]:
    """The site's form of a target (a regular expression the whole target must match), or None."""
    return cast("Optional[str]", site_config.get("notify.target_pattern", None) or None)


def _module(name: str) -> ModuleType:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*", name):
        raise ImportError("notify adapter %r is not a module name" % name)
    return importlib.import_module(name)


def check_target(target: object, settings: Optional[Settings] = None) -> Optional[str]:
    """None when the adapter can send to target, else the reason."""
    if not isinstance(target, str) or not target.strip():
        return "the target must be a non-empty string"
    if "\n" in target or "\r" in target:
        return "the target must be one line"
    pattern = target_pattern()
    if pattern and not re.fullmatch(pattern, target):
        return "the target %r does not have the site's form %s" % (target, pattern)
    name = adapter_name(settings)
    if name is None:
        return "no notify adapter: set the site setting notify.adapter"
    if name in BUILTIN:
        return None
    try:
        module = _module(name)
    except ImportError as error:
        return "notify adapter %s cannot be loaded: %s" % (name, error)
    check = cast("Optional[Callable[[str, Settings], Optional[str]]]", getattr(module, "check_target", None))
    return check(target, settings or {}) if check else None


def send(channel: str, text: str, target: Optional[str], settings: Optional[Settings] = None) -> Receipt:
    """Deliver text on channel to target with the adapter of settings (see the module text) -> Receipt. An OSError or
    ValueError while the adapter and the target are read means no readable site file."""
    if channel not in CHANNELS:
        raise ValueError("unknown notify channel %r (one of %s)" % (channel, ", ".join(CHANNELS)))
    settings = settings or {}
    try:
        name = adapter_name(settings)
        problem = check_target(target, settings)
    except (OSError, ValueError) as error:
        return Receipt(False, None, channel, "site settings: " + failure(error))
    if problem or name is None or target is None:
        return Receipt(False, name, channel, problem or "")
    try:
        if name in BUILTIN:
            return BUILTIN[name](channel, text, target, settings)
        receipt = cast("Callable[..., object]", _module(name).send)(channel, text, target, settings)
    except (ImportError, OSError, ValueError, subprocess.SubprocessError, http.client.HTTPException) as error:
        return Receipt(False, name, channel, failure(error))
    return receipt if isinstance(receipt, Receipt) else Receipt(bool(receipt), name, channel)


def failure(error: BaseException) -> str:
    """The detail of a caught error without its text: errors quote the URL, the headers and the argv of the
    settings, which hold the site's tokens, and callers print the detail."""
    if isinstance(error, urllib.error.HTTPError):
        return "HTTPError: HTTP %d" % error.code
    return "%s: not delivered" % type(error).__name__


def payload(channel: str, text: str, target: str, data: object = None) -> dict[str, object]:
    out: dict[str, object] = {"channel": channel, "target": target, "text": text}
    if data is not None:
        out["data"] = data
    return out


def _seconds(settings: Settings) -> float:
    return float(cast(float, settings.get("timeout_s", TIMEOUT_S)))


def _stdout(channel: str, text: str, target: str, settings: Settings) -> Receipt:
    sys.stdout.write(json.dumps(payload(channel, text, target, settings.get("data")), sort_keys=True) + "\n")
    sys.stdout.flush()
    return Receipt(True, "stdout", channel)


_NO_REDIRECT = urllib.request.OpenerDirector()
for _handler in (urllib.request.ProxyHandler(), urllib.request.UnknownHandler(), urllib.request.HTTPHandler(),
                 urllib.request.HTTPSHandler(), urllib.request.HTTPDefaultErrorHandler(),
                 urllib.request.HTTPErrorProcessor()):
    _NO_REDIRECT.add_handler(_handler)


def _webhook(channel: str, text: str, target: str, settings: Settings) -> Receipt:
    """POST the payload through _NO_REDIRECT, which has no redirect handler: a redirect would resend the POST as a
    GET without the body, so it is an HTTPError of its status instead. Its UnknownHandler makes a proxy of another
    scheme (socks5://) a URLError, as urlopen does, so the POST never goes to that proxy as to an HTTP proxy."""
    url = settings.get("url")
    if not isinstance(url, str) or not re.match(r"https?://", url):
        return Receipt(False, "webhook", channel, "settings.url must be an http(s) URL")
    headers = {"Content-Type": "application/json"}
    headers.update(cast("dict[str, str]", settings.get("headers") or {}))
    request = urllib.request.Request(url, data=json.dumps(payload(channel, text, target, settings.get("data"))).encode(),
                                     headers=headers, method="POST")
    with cast(http.client.HTTPResponse, _NO_REDIRECT.open(request, timeout=_seconds(settings))) as answer:
        status = answer.status
    return Receipt(status in range(200, 300), "webhook", channel, "HTTP %d" % status)


def _argv(channel: str, text: str, target: str, settings: Settings) -> Receipt:
    argv = settings.get("argv")
    items = cast("list[object]", argv) if isinstance(argv, list) else []
    parts = [part for part in items if isinstance(part, str)]
    if not parts or len(parts) < len(items):
        return Receipt(False, "argv", channel, "settings.argv must be a list of strings")
    values = {"{channel}": channel, "{target}": target, "{text}": text, "{json}": json.dumps(settings.get("data"))}
    command = [PLACEHOLDER.sub(lambda match: values[match.group(0)], part) for part in parts]
    env = settings.get("env")
    result = subprocess.run(command, cwd=cast("Optional[str]", settings.get("cwd")),
                            env=dict(os.environ, **cast("dict[str, str]", env)) if env else None, capture_output=True,
                            text=True, timeout=_seconds(settings), stdin=subprocess.DEVNULL)
    if result.returncode != 0:
        return Receipt(False, "argv", channel, "exit %d" % result.returncode)
    if settings.get("reply") == "json-ok":
        reply = cast(object, json.loads(result.stdout))
        if not isinstance(reply, dict) or cast("Settings", reply).get("ok") is not True:
            return Receipt(False, "argv", channel, "reply without ok: true")
    return Receipt(True, "argv", channel)


BUILTIN = {"stdout": _stdout, "webhook": _webhook, "argv": _argv}
