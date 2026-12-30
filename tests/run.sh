#!/bin/sh
# The full test suite: router, deploy tool, queue, CI engine, pre-merge gate, watcher helpers and the dashboard.
# A checkout without its own config runs on the templates (config/*.example.json).
set -eu
cd "$(dirname "$0")/.."
ciq_pythonpath=${PYTHONPATH-}
export PYTHONPATH="$PWD/tests${PYTHONPATH:+:$PYTHONPATH}"
# The copies go when the run ends: a checkout's config/site.json would replace the site of ~/.config/compute.
made=
for name in config/routing config/site config/system; do
  [ -f "$name.json" ] || { cp "$name.example.json" "$name.json"; made="$made $name.json"; }
done
COMPUTE_SITE_CONFIG=$(mktemp)
trap 'rm -f "$COMPUTE_SITE_CONFIG" $made' EXIT
trap 'exit 130' INT TERM
export COMPUTE_SITE_CONFIG
python3 - > "$COMPUTE_SITE_CONFIG" <<'SITE'
import json
import sys
from pathlib import Path

sys.path.insert(0, "router")
import system_config

site = system_config.site(json.loads(Path("config/site.example.json").read_text()), "config/site.example.json")
roles = json.loads(Path("tests/site-roles.json").read_text())
for section, values in roles.items():
    site[section].update(values)
print(json.dumps(site))
SITE
[ -f ciq/testdata/site.json ] || { cp "$COMPUTE_SITE_CONFIG" ciq/testdata/site.json; made="$made ciq/testdata/site.json"; }
python3 -m py_compile dashboard/machines/stats.py
python3 - "$ciq_pythonpath" <<'RUN'
import os
import re
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from glob import glob

jobs = min(os.cpu_count() or 1, 8)
path = os.environ["PYTHONPATH"]
# Default to the bundled sample policy so results do not depend on host state.
ciq = {"PYTHONPATH": sys.argv[1], "CIQ_POLICY": os.environ.get("CIQ_POLICY") or "testdata/policy.json"}
groups = [
    ("tests", ".", ["-s", "tests"], {}),
    ("router/test", ".", ["-s", "router/test"], {"PYTHONPATH": "router:" + path}),
    ("ciq", "ciq", [], ciq),
    ("pipeline/tests", ".", ["-s", "pipeline/tests", "-t", "pipeline"], {}),
    ("dashboard/machines", ".", ["-s", "dashboard/machines"], {}),
    ("dashboard/factory", ".", ["-s", "dashboard/factory"], {}),
    ("gh-tools", ".", ["-s", "gh-tools"], {}),
]


def run(name, argv, folder=".", env=None):
    started = time.monotonic()
    done = subprocess.run(argv, cwd=folder, env=dict(os.environ, PYTHON_COLORS="0", **(env or {})), stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, errors="replace")
    return name, done, time.monotonic() - started


started = time.monotonic()
failed, total = [], 0
with ThreadPoolExecutor(jobs) as pool:
    running = []
    for tests, folder, options, env in groups:
        files = sorted(glob(tests + "/test_*.py"))
        # A package can contain additional suites that only discovery will find.
        if not files or glob(tests + "/*/__init__.py"):
            files = [tests + "/test_*.py"]
        for file in files:
            argv = ["python3", "-m", "unittest", "discover", *options, "-p", os.path.basename(file)]
            running.append(pool.submit(run, file, argv, folder, env))
    if shutil.which("node"):
        running.append(pool.submit(run, "watcher/*.test.mjs", ["node", "--test", *sorted(glob("watcher/*.test.mjs"))]))
    else:
        print("node not found: watcher tests skipped", flush=True)
    for future in as_completed(running):
        name, done, seconds = future.result()
        code = done.returncode
        summary = re.search(r"^Ran (\d+) tests? in .*\n\s*OK( \(.*\))?\s*\Z", done.stderr, re.M)
        count = int(summary.group(1)) if summary else 0
        total += count
        if code == 0 and (count or not name.endswith(".py")):
            print("ok   %s: %d tests, %.1f s" % (name, count, seconds) if summary else "ok   %s\n%s" % (name, done.stdout),
                  flush=True)
        else:
            failed.append(name)
            print("FAIL %s: exit %d, %.1f s\n%s%s" % (name, code, seconds, done.stdout, done.stderr), flush=True)
print("%d test files, %d Python tests passed in them, %d failed files, %.0f s with JOBS=%d%s" % (
    len(running), total, len(failed), time.monotonic() - started, jobs,
    ": FAILED " + " ".join(sorted(failed)) if failed else ""))
sys.exit(1 if failed else 0)
RUN
