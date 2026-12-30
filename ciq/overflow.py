"""Decide when the queue may use an overflow provider.

The queue asks one question per pass of a job: may this job go to an overflow provider now, and with which funding
source? This module answers it from the policy block `overflow_providers` (in force: the block with each provider's
funding list and availability from its plugin, `in_force`) and the pass facts that ciq.py records (Queue.overflow_facts,
the rows of overflow-passes.jsonl). The plugins are loaded by the last section of this module (read_plugin); it holds no
provider and no account name: names in texts and ids come from the config.

The rule (everything above the section "plugin loading (I/O)") does no I/O and reads no clock: the caller passes
`now`. The last section loads the provider plugins (read_plugin); the queue calls it in a worker thread.
Python 3.9, standard library only.

Policy block (policy.json `overflow_providers`):
    order [provider id, ...],
    providers {id: {plugin {module, path}, config (the plugin's private config file), label,
                    limits {day_starts {open_at, close_under, sample_max_age_s} | None}}},
    rules [{provider, shapes, lanes {lane: seconds | None}, when {local_refusals}, job}]
    providers.<id>.limits.owned_first {lanes, per_task, reserve, home_slice, home_busy_max} (owned_first(); the CI admin):
        in its lanes a provider is overflow only. A caller that excluded every host leaves no full host, the home
        host's measured room is local room for a portable job, one caller task holds at most per_task leases (None:
        no cap) and a funding source must keep more than `reserve` (its unit) for the other lanes.
A provider never makes a paid start: only a funding source whose receipt check asks price 0 funds a go.
In force each provider also has `funding` (the plugin's describe(config)["funding"]) and, when its plugin gives no
valid answer, `unavailable` (the short reason): the provider then gives no go (fail closed).

Facts (one pass of one job; the same dict as an `overflow_pass` row of overflow-passes.jsonl):
    job, lane, shape, submitted, due, urgent, capable (the provider ids for which the client built a lease client),
    turn (the local turns),
    rule (a refusal of a host is a policy rule), home_fallback, hosts {host: reason or None; `avoid`: the caller
    excluded the host}, has_hosts,
    <sample.fact> [account, remaining, at] or None for each funding source (e.g. `included`), window {open, why};
    for a job of the owned_first lanes: portable, task (the caller task or None), task_leases (the other jobs of
    the task on a lease or with a go of the last HOLD_S), home_room (home_room(), None when not measured).
"""
import asyncio
import importlib.util
import json
import os
import ciq_site
import re
import socket
import stat
import sys
import time

LINES = ("cpu", "mem", "disk", "class", "copy")
CLOSED = ("inel", "closed")
ID = re.compile(r"[a-z][a-z0-9_]{0,40}\Z")     # a provider id (it names log events, hosts and status keys)
LEASE_ID = re.compile(r"(?:[a-f0-9-]{36}|github:[1-9]\d{0,19})\Z")
TASK = re.compile(r"-w[0-9]+-j([0-9]+)-[0-9a-f]{8}\.scope\Z")
OWNED_FIRST = {"lanes": ["work"], "per_task": 2, "reserve": 0, "home_slice": None, "home_busy_max": 0.75}
HOME_FRESH_S, HOME_WINDOW_S = 10.0, 30.0


def number(value):
    """A finite number >= 0, or None (as ciq.number)."""
    if isinstance(value, bool):
        return None
    try:
        value = float(value)
    except (OverflowError, TypeError, ValueError):
        return None
    return value if value == value and 0 <= value < float("inf") else None


def _threshold(value):
    return number(value) if isinstance(value, (int, float)) else None


# ---- the policy block -----------------------------------------------------------------------------------------
def check_block(block):
    """Why the policy block `overflow_providers` cannot be used (a short text), or None. Without a usable block no
    job gets an overflow go (fail closed)."""
    if not isinstance(block, dict) or not [key for key in block if not str(key).startswith("_")]:
        return "no overflow provider configured"
    providers, order = block.get("providers"), block.get("order")
    if not isinstance(providers, dict) or not isinstance(order, list):
        if "engine" in block or "shadow" in block:
            return "policy overflow_providers has the old shape (no providers and order)"
        return "policy overflow_providers needs providers and order"
    if not order:
        return "no overflow provider configured"
    for provider in order:
        if not isinstance(provider, str) or not ID.match(provider):
            return "bad provider id in overflow_providers.order"
        if not isinstance(providers.get(provider), dict):
            return "provider %s of overflow_providers.order has no settings" % provider
    if block.get("paid_starts", "never") != "never":
        return 'overflow_providers.paid_starts must be "never"'      # a policy cannot turn paid starts on
    if not isinstance(block.get("rules", []), list):
        return "overflow_providers.rules must be a list"
    for provider in order:
        limits = providers[provider].get("limits")
        if limits is not None and not isinstance(limits, dict):
            return "bad overflow_providers.providers.%s.limits" % provider
        if not good_owned_first((limits or {}).get("owned_first", {})):
            return "bad overflow_providers.providers.%s.limits.owned_first" % provider
    return None


def good_owned_first(rule):
    """limits.owned_first holds only known keys, each of its type."""
    if not isinstance(rule, dict):
        return False
    given = {key: value for key, value in rule.items() if not str(key).startswith("_")}
    one = dict(OWNED_FIRST, **given)
    per_task, reserve, busy = one["per_task"], one["reserve"], one["home_busy_max"]
    return (set(given) <= set(OWNED_FIRST)
            and isinstance(one["lanes"], list) and all(isinstance(lane, str) for lane in one["lanes"])
            and (per_task is None or type(per_task) is int and per_task >= 1)
            and type(reserve) in (int, float) and number(reserve) is not None
            and (one["home_slice"] is None or isinstance(one["home_slice"], str))
            and type(busy) in (int, float) and 0 < busy <= 1)


def owned_first(overflow, provider=None):
    """The provider's limits.owned_first over the defaults OWNED_FIRST (check_block refuses a bad one)."""
    settings = (overflow.get("providers") or {}).get(provider or first_provider(overflow)) or {}
    rule = (settings.get("limits") or {}).get("owned_first") or {}
    return dict(OWNED_FIRST, **{key: value for key, value in rule.items() if key in OWNED_FIRST})


def caller_task(origin):
    """The task id of an agent caller scope (heavy's caller_scope: <agent>-w<worker>-j<task>-<8 hex>.scope)."""
    match = TASK.search(origin) if isinstance(origin, str) else None
    return int(match.group(1)) if match else None


def check_funding(funding):
    """Why a plugin's funding list cannot be used, or None. Each source needs an id, an account, a receipt check and
    an availability sample. No paid start: the receipt check of every source must ask a price
    that is exactly the number 0 (heavy's rule, router providers/plugin.check_funding); one source that may cost
    money makes the whole provider unavailable."""
    if not isinstance(funding, list) or not funding:
        return "no funding source"
    for source in funding:
        if not isinstance(source, dict):
            return "a funding source is not an object"
        if not (isinstance(source.get("id"), str) and source["id"] and isinstance(source.get("account"), str)
                and source["account"]):
            return "a funding source has no id or account"
        if not isinstance(source.get("receipt", {}), dict) or not isinstance(source.get("sample"), dict):
            return "funding source %s has no receipt check or sample" % source["id"]
        if not isinstance(source["sample"].get("fact"), str) or not source["sample"]["fact"]:
            return "funding source %s names no sample fact" % source["id"]
        if not free(source):
            return "funding source %s may cost money" % source["id"]
        if "need_gt" in source["sample"] and _threshold(source["sample"]["need_gt"]) is None:
            return "funding source %s has an invalid need_gt threshold" % source["id"]
    if len({source["id"] for source in funding}) != len(funding):
        return "funding source ids must be unique"       # Queue.overflow_go hands heavy the source by its id
    return None


def in_force(block, states):
    """The block in force: the policy block with each provider's funding list from its plugin and, when the plugin
    gave no valid answer, `unavailable` (why). states: {provider: {"funding": list or None, "why": text or None}}
    (ciq.Queue.plugins); a provider with no state yet is unavailable. Pure; the policy block is not changed."""
    out = dict(block)
    providers = {}
    for provider, settings in (block.get("providers") or {}).items():
        settings = dict(settings) if isinstance(settings, dict) else {}
        state = (states or {}).get(provider) or {}
        why = state.get("why") if state else "no answer from the plugin yet"
        funding = state.get("funding")
        if why is None:
            why = check_funding(funding)
        if why is None:
            settings["funding"] = funding
            settings.pop("unavailable", None)
        else:
            settings["funding"] = []
            settings["unavailable"] = str(why)[:160]
        providers[provider] = settings
    out["providers"] = providers
    return out


def first_provider(overflow):
    """The only provider that can give a go: a go never moves to the next provider of the order."""
    return (overflow.get("order") or [None])[0]


def day_rule(settings):
    """limits.day_starts of a provider's settings as (open_at, close_under, sample_max_age_s), or None."""
    rule = ((settings or {}).get("limits") or {}).get("day_starts")
    if not isinstance(rule, dict):
        return None
    on, off, age = (number(rule.get(key)) for key in ("open_at", "close_under", "sample_max_age_s"))
    return 40.0 if on is None else on, 15.0 if off is None else off, 300.0 if age is None else age


def fresh(at, now, age):
    """A count dated `at` is in its age at `now`: not from the future, not older than `age`, a finite number."""
    at = number(at)
    return at is not None and 0 <= now - at <= age


def label(overflow, provider):
    """The provider's name in texts: its `label`, else the id with a capital letter."""
    settings = (overflow.get("providers") or {}).get(provider) or {}
    return str(settings.get("label") or provider[:1].upper() + provider[1:])


def unavailable_text(overflow, provider):
    settings = (overflow.get("providers") or {}).get(provider) or {}
    why = settings.get("unavailable")
    return "%s overflow plugin unavailable: %s" % (label(overflow, provider), why) if why else None


# ---- the rule -------------------------------------------------------------------------------------------------
def rule_for(facts, overflow):
    """The first rule whose lanes hold the job's lane and one of whose shape texts is in the job's shape."""
    shape = facts.get("shape") or ""
    for one in overflow.get("rules") or ():
        lanes = one.get("lanes") or {}
        if facts.get("lane") not in lanes and "*" not in lanes:
            continue
        shapes = one.get("shapes")
        if shapes is None or any(isinstance(text, str) and text and text in shape for text in shapes):
            return one
    return None


def cpu_gate_facts(facts, overflow, placement, rotation_at):
    """Record no local room on this pass and when a batch job first had access to placement."""
    provider = first_provider(overflow) if overflow else None
    enabled = provider and isinstance(placement, dict) and placement.get(provider + "_overflow", True) is True
    facts["local_capacity_wait"] = bool(enabled and not (facts["turn"] or facts["usable"]))
    if facts["lane"] == "batch":
        submitted = facts["submitted"]
        facts["batch_eligible_at"] = max(submitted, rotation_at) if rotation_at is not None else submitted


def due(facts, overflow):
    """The lane delay starts at submission or, for measured batch placement, at eligibility."""
    one = rule_for(facts, overflow)
    if one is None:       # the lane's seconds hold for a job that no rule takes too (its facet `due` stays the same)
        one = next((rule for rule in overflow.get("rules") or () if facts.get("lane") in (rule.get("lanes") or {})), None)
    lanes = (one or {}).get("lanes") or {}
    value = lanes.get(facts.get("lane"), lanes.get("*")) if one else None
    value = number(value)
    submitted = facts["submitted"]
    delay = facts["due"] - submitted if value is None else value
    return facts.get("batch_eligible_at", submitted) + delay


def funding_sample(facts, source, now):
    """The remaining amount of one funding source from a fresh sample, or None. The source's `sample.fact` names the
    pass fact that holds [account, remaining, at] for it; the account must be the source's own."""
    rule = source.get("sample") if isinstance(source.get("sample"), dict) else {}
    sample = facts.get(rule.get("fact")) if isinstance(rule.get("fact"), str) else None
    max_age = number(rule.get("max_age_s"))
    if not (isinstance(sample, (list, tuple)) and len(sample) == 3 and max_age):
        return None
    account, remaining, at = sample
    if account != source.get("account") or not isinstance(at, (int, float)) or not 0 <= now - at <= max_age:
        return None
    return remaining


def free(source):
    """The global rule: no paid start, so a source funds only when its receipt check asks for price 0."""
    check = source.get("receipt") if isinstance(source, dict) else None
    return isinstance(check, dict) and _threshold(check.get("price")) == 0


def funding(facts, overflow, provider, now):
    """(funding source, None) for the first source of the provider's ordered list that is free and available, or
    (None, the refusal text)."""
    sources = ((overflow.get("providers") or {}).get(provider) or {}).get("funding") or []
    rule = owned_first(overflow, provider)
    reserve = _threshold(rule["reserve"]) if facts.get("lane") in rule["lanes"] else 0.0
    if reserve is None:
        return None, "%s overflow has an invalid reserve threshold" % label(overflow, provider)
    for source in sources:
        if not isinstance(source, dict) or not free(source):
            return None, "%s overflow funding source %s may cost money" % (label(overflow, provider), source.get("id") if isinstance(source, dict) else "?")
        sample = source.get("sample")
        if isinstance(sample, dict) and "need_gt" in sample and _threshold(sample["need_gt"]) is None:
            return None, "%s overflow funding source %s has an invalid need_gt threshold" % (label(overflow, provider), source.get("id") or "?")
    if facts.get("local_capacity_wait") is True:
        sources = [source for source in sources if source.get("kind") == "included"]
    kept = None
    for source in sources:
        remaining = _threshold(funding_sample(facts, source, now))
        need = _threshold((source.get("sample") or {}).get("need_gt", 0)) if isinstance(source.get("sample"), dict) else 0.0
        if remaining is not None and remaining > need:
            if remaining > reserve:
                return source, None
            kept = kept or source
    first = kept or next((one for one in sources if isinstance(one, dict)), None)
    if first is None:
        return None, "%s overflow has no funding source" % label(overflow, provider)
    named = "%s %s %s" % (str(first.get("account") or "")[:1].upper() + str(first.get("account") or "")[1:],
                          first.get("kind"), (first.get("sample") or {}).get("unit", "hours"))
    if kept:
        return None, "%s overflow keeps %g %s for the lanes outside %s" % (
            label(overflow, provider), reserve, named, ", ".join(rule["lanes"]))
    return None, "%s overflow needs fresh positive %s" % (label(overflow, provider), named)


QUEUE_MONEY = object()    # money default: the queue's own money checks; else the why of a plug's quote (None = take)


def limit(facts, overflow, now, mode="order", money=QUEUE_MONEY):
    """A limit that keeps the job off the provider now, as a text, or None. The names in the texts come from the
    config (the provider's label, the funding source's account). money: QUEUE_MONEY, or the why of a plug's `quote` in
    place of the money checks (None when it takes)."""
    provider = first_provider(overflow)
    if provider is None:
        return "no overflow provider"
    name = label(overflow, provider)
    settings = (overflow.get("providers") or {}).get(provider) or {}
    gone = unavailable_text(overflow, provider) if money is QUEUE_MONEY else None
    if gone:
        return gone
    if rule_for(facts, overflow) is None:
        return "%s is not for this project or lane now" % name
    if mode != "order":
        return "%s overflow needs queue order" % name
    rule = owned_first(overflow, provider)
    leases = number(facts.get("task_leases")) or 0
    if facts.get("lane") in rule["lanes"] and rule["per_task"] is not None and leases >= rule["per_task"]:
        return "%s overflow already holds %d leases of task %s (per_task %d)" % (
            name, leases, facts.get("task"), rule["per_task"])
    if money is not QUEUE_MONEY:
        return money
    _, refusal = funding(facts, overflow, provider, now)
    if refusal:
        return refusal
    limits = settings.get("limits") or {}
    window = facts.get("window") or {}
    if isinstance(limits.get("day_starts"), dict) and not window.get("open"):
        return "%s day window: %s" % (name, window.get("why"))
    return None


def explicit_limit(facts, overflow, now, provider=None):
    """The money checks of the queue for a job that asks the provider itself (an
    explicit provider-only job, a proof-set shard): the plugin's answer, a free funding source with a fresh sample
    and the day window. No lane, shape or local-host rule: those jobs ask for the provider on purpose. provider: the
    id that the caller names (default: the first of the order; a configured provider out of the order is refused).
    -> text or None. Pure."""
    if provider in (overflow.get("providers") or {}) and provider not in (overflow.get("order") or ()):
        return "%s is not in overflow_providers.order" % label(overflow, provider)
    if provider is None or provider not in (overflow.get("order") or ()):
        provider = first_provider(overflow)
    if provider is None:
        return "no overflow provider"
    gone = unavailable_text(overflow, provider)
    if gone:
        return gone
    _, refusal = funding(facts, overflow, provider, now)
    if refusal:
        return refusal
    limits = ((overflow.get("providers") or {}).get(provider) or {}).get("limits") or {}
    window = facts.get("window") or {}
    if isinstance(limits.get("day_starts"), dict) and not window.get("open"):
        return "%s day window: %s" % (label(overflow, provider), window.get("why"))
    return None


def at_line(facts, overflow):
    """Every local host report is a line refusal or a closed/ineligible host (the rule's `when.local_refusals`)."""
    one = rule_for(facts, overflow) or {}
    allowed = set((one.get("when") or {}).get("local_refusals") or LINES + CLOSED)
    return all(reason in allowed for reason in (facts.get("hosts") or {}).values())


def owned_room(facts, overflow):
    """Local room that the owned_first rule counts for a job of its lanes, as a text, or None: every host that the
    client reported is one that the caller excluded, or the job is portable and the home host has measured room."""
    if facts.get("lane") not in owned_first(overflow)["lanes"]:
        return None
    hosts = facts.get("hosts") or {}
    if hosts and all(reason == "avoid" for reason in hosts.values()):
        return "the caller excluded every host that can run the job: an excluded host is not a full host"
    if facts.get("portable") is True and facts.get("home_room") is True:
        return "the home host has measured room for portable work"
    return None


def owned_facts(job, jobs, overflow, home, now, home_host=None):
    """The pass facts of the owned_first rule for a queue job (ciq.Job) of its lanes: task_leases counts the other
    jobs of its caller task on a lease of a provider or with a go of the last HOLD_S; home_room reads the home
    readings (home_track) for a portable job, unless the client reported home_host refused for another cause than
    its CPU or memory (an exclusion, a rule, a closed host)."""
    rule = owned_first(overflow)
    if job.lane not in rule["lanes"]:
        return {}
    leases = sum(1 for other in jobs if other is not job and job.task is not None and other.task == job.task and (
        other.state in (overflow.get("providers") or {}) or other.go_at is not None and now - other.go_at < HOLD_S))
    report = job.hosts.get(home_host)
    barred = isinstance(report, dict) and not report.get("fit") and report.get("why") not in ("cpu", "mem")
    room = home_room(home, job.cpu, job.mem_gb, rule["home_busy_max"], now) if job.portable and not barred else None
    return {"portable": job.portable, "task": job.task, "task_leases": leases, "home_room": room}


def home_room(readings, cpu, mem_gb, busy_max, now):
    """The home host has room for a job of `cpu` cores and `mem_gb`: host CPU busy under busy_max with `cpu` cores
    idle, and the slice (home_read) leaves `cpu` cores of its quota and `mem_gb` under its memory high line. The
    first and the last of the readings measure; None without two readings or when the last is older than
    HOME_FRESH_S."""
    if not readings or len(readings) < 2 or now - readings[-1]["at"] > HOME_FRESH_S:
        return None
    old, new = readings[0], readings[-1]
    span, total = new["at"] - old["at"], new["total"] - old["total"]
    if span <= 0 or total <= 0:
        return None
    busy = (new["busy"] - old["busy"]) / total
    used = (new["usage_s"] - old["usage_s"]) / span
    return (busy < busy_max and new["cores"] * (1 - busy) >= cpu
            and (new["quota"] is None or used + cpu <= new["quota"])
            and (new["high_gb"] is None or new["mem_gb"] + (mem_gb or 0) <= new["high_gb"]))


def capable(facts, provider):
    """The client built a lease client for this provider (heavy's report key overflow_capable)."""
    ids = facts.get("capable")
    return bool(provider) and isinstance(ids, (list, tuple)) and provider in ids


class Decision(dict):
    """go, provider, funding, account, why, facets {eligible, limit, due_in_s, at_line}."""


def decide(facts, overflow, now, mode="order", money=QUEUE_MONEY):
    """The answer for one pass. mode: the queue's policy mode (off, shadow, order); money: as limit(). Pure."""
    provider = first_provider(overflow)
    eligible = capable(facts, provider)
    why_limit = limit(facts, overflow, now, mode, money) if eligible else None
    can = eligible and why_limit is None
    turn = list(facts.get("turn") or ())
    time_due = due(facts, overflow)
    line = at_line(facts, overflow)
    immediate = facts.get("local_capacity_wait")
    owned = owned_room(facts, overflow)
    if immediate is not None:
        go = bool(can and immediate and not turn and not facts.get("usable"))
        if go and owned:
            go, why = False, owned
        elif go and now < time_due and not facts.get("urgent"):
            go, why = False, "not late for its lane yet"
        elif go:
            why = "included capacity and no local room"
        elif not can:
            why = why_limit or "the job cannot run on %s" % label(overflow, provider or "?")
        else:
            why = "a local host has room"
    else:
        ready = not turn and not facts.get("rule") and not facts.get("home_fallback") and not owned and line
        go = bool(can and ready and now >= time_due)
        if turn:
            why = "a mini can take the job"
        elif not can:
            why = why_limit or "the job cannot run on %s" % label(overflow, provider or "?")
        elif facts.get("rule"):
            why = "a refusal is a rule, not a full mini"
        elif owned:
            why = owned
        elif not ready:
            why = "eligible host capacity lines not confirmed"
        elif now < time_due:
            why = "not late for its lane yet"
        else:
            why = "late by %.0fs and no mini gives a turn" % (now - time_due)
    source = funding(facts, overflow, provider, now)[0] if go and money is QUEUE_MONEY else None
    return Decision(go=go, provider=provider if go else None, funding=(source or {}).get("id") if go else None,
                    account=(source or {}).get("account") if go else None, why=why,
                    facets={"eligible": eligible, "limit": why_limit, "due_in_s": round(time_due - now, 1),
                            "at_line": line})


def refused(why, due_in_s, line=False):
    """The answer when no block is in force or the pass facts are missing: no go (fail closed)."""
    return Decision(go=False, provider=None, funding=None, account=None, why=why,
                    facets={"eligible": False, "limit": why, "due_in_s": due_in_s, "at_line": line})


# ---- receipts ---------------------------------------------------------------------------------------------------
def receipt(value, sources):
    """The logged fields of a lease receipt, or {} when it matches no receipt check of the provider's funding
    sources. A check holds price 0 (no paid start) and the values that the receipt must carry (account, funding)."""
    if not isinstance(value, dict):
        return {}
    lease_id, price = value.get("lease_id"), value.get("next_start_dollars")
    if not isinstance(lease_id, str) or not LEASE_ID.match(lease_id):
        return {}
    if type(price) not in (int, float) or price != 0:
        return {}
    for source in sources or ():
        if not free(source):
            continue
        if all(value.get(key) == want for key, want in source["receipt"].items() if key != "price"):
            text = lambda key: str(value[key])[:40] if isinstance(value.get(key), str) else None
            return {"lease_id": lease_id, "account": text("account"), "funding": text("funding"),
                    "next_start_dollars": price}
    return {}


def dumps(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


# =================================================================================================================
# ---- plugin loading (I/O) -----------------------------------------------
# =================================================================================================================
PLUGIN_DOC = """Plugin loading: the loader of overflow provider plugins.

A provider of policy.json `overflow_providers.providers.<id>` names its plugin:
    "plugin": {"module": "<name>", "path": "<folder>"}      module kind: <folder>/<name>.py or the package
                                                             <folder>/<name>/, imported from that folder only
                                                             (never from sys.path, never this folder)
    (v1 has no endpoint kind: a block with "endpoint" is unavailable. Future work: an HTTP endpoint with a total
    deadline per call, loopback only or a token, and no redirects.)
    "config": "<file>"                                       the plugin's private config (JSON; account names live
                                                             only there); module kind only
Module API v1: API = 1; describe(config) -> {"api": 1, "funding": [source, ...], ...};
availability(config, now) -> {"facts": {<sample.fact>: [account, remaining, at] | None}, "day_starts":
{"free": n, "at": epoch} | None, "error": None | text}. `config` is the parsed private config plus "_path".

Any error (no folder, module or config, bad JSON, an exception, a wrong shape, api != 1, an `error` text) makes the
provider unavailable: read_plugin() returns its short reason and the queue gives no overflow go (fail closed). read_plugin() runs in
a worker thread of the queue (Server loop), never on the event loop. Python 3.9, standard library only."""
API = 1
NAME = re.compile(r"[a-z][a-z0-9_]{0,40}\Z")
HERE = os.path.dirname(os.path.realpath(__file__))
REAL_HOME = ciq_site.REAL_HOME
_MODULES = {}            # file -> (stamp, module): a changed file is loaded again


class Unavailable(Exception):
    """The plugin gave no valid answer; str() is the short reason."""


def expand(path):
    """~ is the passwd home (a service's $HOME may be another folder)."""
    path = str(path)
    if path == "~" or path.startswith("~/"):
        return os.path.join(REAL_HOME, path[2:])
    return path


def short(error):
    text = str(error).strip().splitlines()[0] if str(error).strip() else ""
    return ("%s: %s" % (type(error).__name__, text) if text else type(error).__name__)[:120]


def _stamp(paths):
    out = []
    for path in sorted(paths):
        try:
            info = os.stat(path)
        except OSError:
            continue
        out.append((path, info.st_mtime_ns, info.st_size))
    return tuple(out)


def load_module(plugin):
    """The plugin module of the module kind, imported from its own folder only: <path>/<module>.py, or the package
    <path>/<module>/__init__.py (its own relative imports work). It is registered under a private name
    (overflow_plugin_<module>), never under its own name, so that no other import finds it."""
    name, folder = plugin.get("module"), plugin.get("path")
    if not isinstance(name, str) or not NAME.match(name):
        raise Unavailable("bad plugin module name")
    if not isinstance(folder, str) or not folder:
        raise Unavailable("plugin has no path")
    folder = os.path.realpath(expand(folder))
    if folder == HERE:
        raise Unavailable("plugin path is the queue's own folder")
    package = os.path.join(folder, name)
    if os.path.isfile(os.path.join(package, "__init__.py")):
        path, search = os.path.join(package, "__init__.py"), [package]
        stamp = _stamp(os.path.join(package, one) for one in os.listdir(package) if one.endswith(".py"))
    elif os.path.isfile(os.path.join(folder, name + ".py")):
        path, search = os.path.join(folder, name + ".py"), None
        stamp = _stamp([path])
    else:
        raise Unavailable("no plugin module %s in %s" % (name, plugin.get("path")))
    cached = _MODULES.get(path)
    if cached is not None and cached[0] == stamp:
        return cached[1]
    private = "overflow_plugin_" + name
    for key in [key for key in sys.modules if key == private or key.startswith(private + ".")]:
        del sys.modules[key]                  # a changed plugin is loaded again with its submodules
    spec = importlib.util.spec_from_file_location(private, path, submodule_search_locations=search)
    if spec is None or spec.loader is None:
        raise Unavailable("plugin module cannot be loaded")
    module = importlib.util.module_from_spec(spec)
    sys.modules[private] = module
    try:
        spec.loader.exec_module(module)
    except Exception as error:
        sys.modules.pop(private, None)
        raise Unavailable("plugin import failed: " + short(error))
    if getattr(module, "API", None) != API:
        raise Unavailable("plugin API is not %d" % API)
    _MODULES[path] = (stamp, module)
    return module


def load_config(settings):
    path = settings.get("config")
    if not isinstance(path, str) or not path:
        raise Unavailable("no plugin config")
    full = expand(path)
    try:
        with open(full, encoding="utf-8") as stream:
            config = json.load(stream)
    except OSError:
        raise Unavailable("plugin config %s cannot be read" % path)
    except ValueError:
        raise Unavailable("plugin config %s is not JSON" % path)
    if not isinstance(config, dict):
        raise Unavailable("plugin config is not an object")
    return dict(config, _path=full)


def check_describe(found):
    if not isinstance(found, dict):
        raise Unavailable("describe gave no object")
    if found.get("api") != API:
        raise Unavailable("describe api is not %d" % API)
    if not isinstance(found.get("funding"), list):
        raise Unavailable("describe gave no funding list")
    return found


def sample(value):
    """[account, remaining, at] or None."""
    if value is None:
        return None
    if (isinstance(value, (list, tuple)) and len(value) == 3 and isinstance(value[0], str)
            and all(isinstance(part, (int, float)) and not isinstance(part, bool) for part in value[1:])):
        return [value[0], value[1], value[2]]
    raise Unavailable("availability gave a bad sample")


def check_availability(found):
    if not isinstance(found, dict):
        raise Unavailable("availability gave no object")
    if found.get("error"):
        raise Unavailable("availability: " + str(found["error"])[:100])
    facts = found.get("facts")
    if not isinstance(facts, dict):
        raise Unavailable("availability gave no facts")
    facts = {str(key): sample(value) for key, value in facts.items()}
    day = found.get("day_starts")
    if day is not None:
        if not (isinstance(day, dict) and all(isinstance(day.get(key), (int, float)) and not isinstance(day.get(key), bool)
                                              for key in ("free", "at"))):
            raise Unavailable("availability gave bad day_starts")
        day = (day["free"], day["at"])
    return facts, day


def read_plugin(settings, now=None):
    """One reading of a provider's plugin: {"funding": list or None, "facts": {...}, "day_starts": (free, at) or None,
    "why": None or the short reason why the provider is unavailable}. Never raises."""
    now = time.time() if now is None else now
    try:
        if not isinstance(settings, dict):
            raise Unavailable("no provider settings")
        plugin = settings.get("plugin")
        if not isinstance(plugin, dict):
            raise Unavailable("no plugin")
        if "endpoint" in plugin:
            # v1 has module plugins only. The endpoint kind is future work: it needs a total
            # deadline per call, loopback only or a token, and no redirects first.
            raise Unavailable("endpoint plugins are not supported (v1: module plugins only)")
        module = load_module(plugin)
        config = load_config(settings)
        try:
            described = module.describe(config)
        except Exception as error:
            raise Unavailable("describe failed: " + short(error))
        described = check_describe(described)
        try:
            found = module.availability(config, now)
        except Exception as error:
            raise Unavailable("availability failed: " + short(error))
        facts, day = check_availability(found)
        return {"funding": json.loads(json.dumps(described["funding"])), "facts": facts, "day_starts": day,
                "why": None}
    except Unavailable as error:
        return {"funding": None, "facts": {}, "day_starts": None, "why": str(error)}
    except Exception as error:
        return {"funding": None, "facts": {}, "day_starts": None, "why": "plugin error: " + short(error)}


def home_read(path, now, stat="/proc/stat"):
    """One reading of the home host: the CPU seconds, CPU quota (cores) and memory of the slice's cgroup v2 folder
    `path`, and the busy and total CPU time and the CPU count of the host (`stat`, not the process's CPU count). None
    when a file cannot be read. Never raises."""
    def text(name):
        with open(os.path.join(path, name)) as stream:
            return stream.read().split()
    try:
        fields = text("cpu.stat")
        stat_fields = dict(zip(fields[::2], fields[1::2]))
        quota, period = (text("cpu.max") + ["100000"])[:2]
        high = text("memory.high")[0]
        with open(stat) as stream:
            ticks = [int(part) for part in stream.readline().split()[1:]]
            cores = sum(1 for line in stream if re.match(r"cpu[0-9]", line))
        return {"at": now, "usage_s": int(stat_fields["usage_usec"]) / 1e6,
                "quota": None if quota == "max" else int(quota) / int(period),
                "mem_gb": int(text("memory.current")[0]) / 2 ** 30,
                "high_gb": None if high == "max" else int(high) / 2 ** 30,
                "busy": sum(ticks[:8]) - sum(ticks[3:5]), "total": sum(ticks[:8]), "cores": cores}
    except (OSError, ValueError, KeyError, IndexError, ZeroDivisionError):
        return None


def home_track(readings, block, now, stat="/proc/stat"):
    """The readings of the last HOME_WINDOW_S with one more of the home_slice of the policy block's owned_first
    (none without one, or with a block that check_block refuses): the queue keeps them for home_room()."""
    path = owned_first(block)["home_slice"] if check_block(block) is None else None
    if not path:
        return []
    one = home_read(path, now, stat)
    kept = [reading for reading in readings or () if now - reading["at"] <= HOME_WINDOW_S]
    return kept + [one] if one else kept


READ_S = 10.0       # a plugin read that takes longer makes its provider unavailable until a read ends in time


async def read_within(reads, provider, settings, wait=READ_S):
    """read_plugin in a worker thread with a deadline. reads: {provider: its last read}. A read still running from an
    earlier call is not started again and not waited for, so a hung plugin holds one thread and never the caller's
    loop. -> read_plugin's answer."""
    pending = reads.get(provider)
    hung = pending is not None and not pending.done()
    if not hung:
        pending = reads[provider] = asyncio.get_running_loop().run_in_executor(None, read_plugin, settings)
    try:
        return await asyncio.wait_for(asyncio.shield(pending), 0 if hung else wait)
    except asyncio.TimeoutError:
        why = "an earlier plugin read is still running" if hung else "plugin read took more than %g s" % wait
        return {"funding": None, "facts": {}, "day_starts": None, "why": why}


# =================================================================================================================
# ---- the quote shadow ------------------------------------------
# =================================================================================================================
SHADOW_DOC = """The queue asks an outside runner plug `quote` for each eligible job with no local turn and records
where the plug's answer gives another go or why than the queue's own money checks. It decides nothing: decide()
with the queue's own money checks stays the answer. The asks run in a worker thread (Shadow.tick), never on the event
loop and never in report().

The wire is the contract's, re-implemented here in a few lines (the export has no class for a vendored copy of
heavy's router/outside.py): one Unix socket of this uid in the plug folder, one request line, one reply line in one
total deadline. `quote` is the answer of `offer` without a ticket: the plug holds no place and writes nothing, so the
shadow's asks cannot fill the plug's running cap. The shadow never asks `offer`. A plug older than `quote` answers
`unknown op`: no answer for that job, counted as `unknown`, no strike, no row. A queue with its own CIQ_DIR (a test,
or a second queue) looks for plugs in CIQ_DIR/plugs. Only ciq.py serve without CIQ_DIR uses
the host plug folder."""
PLUG_FOLDER = (os.path.join(REAL_HOME, "Library", "Caches", "heavy", "plugs") if sys.platform == "darwin"
               else "/run/user/%d/heavy/plugs" % os.getuid())
QUOTE_WHY_MAX = 160
QUOTE_S = 0.5             # the contract's total deadline of one quote
BATCH_S = 5.0             # a batch of asks stops after this, the rest wait for the next batch
EVERY_S = 20.0            # one batch at most this often; an answer is fresh for the plug's valid_s (20 s)
STRIKES, STRIKE_S, REST_S = 3, 300.0, 300.0        # 3 slow or invalid answers in 300 s: no ask for 300 s
HOLD_S = 90.0             # a queue go counts in `holding` this long (contract section 3)


class PlugAnswer(Exception):
    """No usable answer: kind absent (no plug) or unknown (a plug without quote), no strike; slow or invalid, a
    strike."""

    def __init__(self, kind, why):
        Exception.__init__(self, why)
        self.kind = kind


def plug_path(folder):
    """The socket of the first plug in the folder (folder 0700 and socket both of this uid, no symlink), or None."""
    if not folder:
        return None
    try:
        info = os.lstat(folder)
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            return None
        for name in sorted(os.listdir(folder)):
            path = os.path.join(folder, name)
            one = os.lstat(path)
            if name.endswith(".sock") and name[:1].isalnum() and stat.S_ISSOCK(one.st_mode) and one.st_uid == os.getuid():
                return path
    except OSError:
        return None
    return None


def ask_quote(path, request, timeout_s=QUOTE_S):
    """One `quote`. -> (take, why) of a valid reply; a paid take is a no (heavy's free-only rule). Raises PlugAnswer."""
    deadline = time.monotonic() + timeout_s

    def left():
        rest = deadline - time.monotonic()
        if rest <= 0:
            raise socket.timeout()
        return rest
    conn = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    data = b""
    try:
        conn.settimeout(left())
        try:
            conn.connect(path)
        except socket.timeout:
            raise
        except OSError as error:
            raise PlugAnswer("absent", "plug absent: " + type(error).__name__)
        conn.settimeout(left())
        conn.sendall(json.dumps(dict(request, v=1, op="quote"), separators=(",", ":")).encode() + b"\n")
        while b"\n" not in data and len(data) <= 1 << 20:
            conn.settimeout(left())
            chunk = conn.recv(65536)
            if not chunk:
                break
            data += chunk
    except socket.timeout:
        raise PlugAnswer("slow", "plug slow")
    except OSError as error:
        raise PlugAnswer("invalid", "plug reply invalid: " + type(error).__name__)
    finally:
        conn.close()
    try:
        reply = json.loads(data.split(b"\n", 1)[0])
    except ValueError:
        raise PlugAnswer("invalid", "plug reply invalid: not JSON")
    shape = {"take": bool, "why": (str, type(None)), "cost": str, "class": (str, type(None))}
    if not isinstance(reply, dict) or type(reply.get("v")) is not int or reply["v"] != 1:
        raise PlugAnswer("invalid", "plug reply invalid: v")
    if "error" in reply:
        unknown = str(reply["error"]).startswith("unknown op")
        raise PlugAnswer("unknown" if unknown else "invalid", "plug reply invalid: error")
    for key, kind in shape.items():
        if not isinstance(reply.get(key), kind):
            raise PlugAnswer("invalid", "plug reply invalid: quote." + key)
    if not all(type(reply.get(key)) in (int, float) and number(reply[key]) is not None for key in ("eta_s", "valid_s")):
        raise PlugAnswer("invalid", "plug reply invalid: quote.eta_s or quote.valid_s")
    if reply["cost"] not in ("free", "paid"):
        raise PlugAnswer("invalid", "plug reply invalid: quote.cost")
    if reply["take"] and reply["cost"] != "free":
        return False, "paid offer refused: outside_runners.allow_paid is false"
    return reply["take"], None if reply["take"] else (reply["why"] or "")[:QUOTE_WHY_MAX]


def ask_all(path, asks, strikes, timeout_s=QUOTE_S, budget_s=BATCH_S):
    """One batch in a worker thread: [(job, kind, take, why, seconds)], kind ok|absent|unknown|slow|invalid|skipped.
    It stops
    asking when the plug reaches STRIKES (strikes: those still in the window) or after budget_s."""
    out, began = [], time.monotonic()
    for job, request in asks:
        if strikes >= STRIKES or time.monotonic() - began >= budget_s:
            out.append((job, "skipped", None, None, 0.0))
            continue
        at = time.monotonic()
        try:
            take, why = ask_quote(path, request, timeout_s)
            out.append((job, "ok", take, why, time.monotonic() - at))
        except PlugAnswer as error:
            strikes += error.kind in ("slow", "invalid")
            out.append((job, error.kind, None, str(error), time.monotonic() - at))
    return out


SHAPE = re.compile(r"[0-9][0-9a-f.\-]*")


def shadow_class(go, why, plug_go, plug_why):
    """The difference of one pass between the queue's answer and the answer with the plug's quote, or None."""
    one, two = (bool(go), SHAPE.sub("N", str(why))), (bool(plug_go), SHAPE.sub("N", str(plug_why)))
    return None if one == two else "%s %s | plug %s %s" % ("go" if one[0] else "no", one[1], "go" if two[0] else "no",
                                                            two[1])


class Shadow:
    """The state of the quote shadow in the queue process. Only the event loop calls its methods; the worker thread
    runs ask_all() on a copy of the asks."""

    def __init__(self, folder=None, clock=time.time):
        self.folder, self.clock = folder, clock
        self.want = {}            # job -> (request, facts, block, mode, decision, at) of its last pass that asks
        self.future = None
        self.batch = {}           # job -> want entry of the batch in flight
        self.started, self.first, self.holding = 0.0, 0, {}
        self.strikes, self.rest_until, self.logged = [], 0.0, {}
        self.counts = {"asks": 0, "take": 0, "no": 0, "absent": 0, "unknown": 0, "slow": 0, "invalid": 0,
                       "skipped": 0, "resting": 0, "busy": 0, "differences": 0, "batch_s_max": 0.0, "quote_s_max": 0.0,
                       "batch_s_last": 0.0, "by_class": {}}

    def note(self, job, facts, block, mode, decision, now):
        """A pass of a job: it asks when the job can run on the provider and has no local turn. Never raises."""
        try:
            self._note(job, facts, block, mode, decision, now)
        except Exception:                   # the shadow never stops a pass
            self.want.pop(getattr(job, "id", None), None)

    def _note(self, job, facts, block, mode, decision, now):
        provider = first_provider(block)
        if not (capable(facts, provider) and not facts.get("turn")):
            self.want.pop(job.id, None)
            return
        request = {"job": job.id, "lane": job.lane, "kind": job.kind or job.cls, "project": job.project,
                   "age_s": round(max(0.0, now - job.submitted), 1), "needs": {"whole_host": False},
                   "local_room": facts.get("local_capacity_wait") is not True}
        self.want[job.id] = (request, facts, block, mode, decision, now)

    def tick(self, loop, jobs, providers):
        """Every queue tick (2 s): take the answers of a finished batch, start the next one when due. Never waits and
        never raises. -> the rows to log."""
        try:
            return self._tick(loop, jobs, providers)
        except Exception as error:          # the shadow never stops the queue
            return [{"t": self.clock(), "ev": "outside_shadow_error", "error": repr(error)[:200]}]

    def _tick(self, loop, jobs, providers):
        now = self.clock()
        rows = []
        if self.future is not None and self.future.done():
            try:
                rows = self.collect(self.future.result(), now)
            except Exception as error:      # the shadow never stops the queue
                rows = [{"t": now, "ev": "outside_shadow_error", "error": repr(error)[:200]}]
            self.future = None
        for job in [one for one in self.want if (jobs.get(one) is None or jobs[one].state != "waiting")]:
            self.want.pop(job, None)
        if now - self.started < EVERY_S or not self.want:
            return rows
        if self.future is not None:
            self.counts["busy"] += 1
            return rows
        self.started = now
        self.strikes = [at for at in self.strikes if now - at < STRIKE_S]
        path = plug_path(self.folder)
        if path is None:
            self.counts["absent"] += len(self.want)
            return rows
        if now < self.rest_until:
            self.counts["resting"] += len(self.want)
            return rows
        holders = {job.id for job in jobs.values() if job.state in providers or
                   (job.go_at is not None and now - job.go_at < HOLD_S)}
        self.batch = dict(self.want)
        names = list(self.batch)
        self.first = self.first % len(names)
        names = names[self.first:] + names[:self.first]         # a slow plug does not starve the same jobs
        self.holding = {job: len(holders - {job}) for job in names}
        asks = [(job, dict(self.batch[job][0], holding=self.holding[job])) for job in names]
        self.future = loop.run_in_executor(None, ask_all, path, asks, len(self.strikes))
        return rows

    def collect(self, results, now):
        rows = []
        took = 0.0
        self.first += sum(1 for one in results if one[1] != "skipped")
        for job, kind, take, why, seconds in results:
            took += seconds
            self.counts["quote_s_max"] = round(max(self.counts["quote_s_max"], seconds), 4)
            if kind != "ok":
                self.counts[kind] += 1
                if kind in ("slow", "invalid"):
                    self.strikes.append(now)
                continue
            self.counts["asks"] += 1
            self.counts["take" if take else "no"] += 1
            request, facts, block, mode, decision, at = self.batch[job]
            if why is not None:
                why = why[:QUOTE_WHY_MAX]
            plug = decide(facts, block, at, mode, money=why)
            difference = shadow_class(decision["go"], decision["why"], plug["go"], plug["why"])
            if difference is None:
                self.logged.pop(job, None)
                continue
            self.counts["differences"] += 1
            by = self.counts["by_class"]
            if difference in by or len(by) < 20:
                by[difference] = by.get(difference, 0) + 1
            if self.logged.get(job) != difference:
                self.logged[job] = difference
                rows.append({"t": now, "ev": "outside_shadow", "job": job, "lane": request["lane"],
                             "go": decision["go"], "why": decision["why"], "plug_go": plug["go"],
                             "plug_why": plug["why"], "holding": self.holding.get(job)})
        if len([at for at in self.strikes if now - at < STRIKE_S]) >= STRIKES:
            self.rest_until = now + REST_S
        self.counts["batch_s_last"] = round(took, 4)
        self.counts["batch_s_max"] = round(max(self.counts["batch_s_max"], took), 4)
        if len(self.logged) > 20000:
            self.logged.clear()
        return rows

    def status(self):
        return dict(self.counts, by_class=dict(self.counts["by_class"]), waiting_asks=len(self.want),
                    rest_until=round(self.rest_until, 1) if self.rest_until else None)
