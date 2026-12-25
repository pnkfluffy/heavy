#!/bin/sh
# The full test suite: router, deploy tool, queue, CI engine, pre-merge gate, watcher helpers and the Machines page.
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
[ -f ciq/testdata/site.json ] || cp "$COMPUTE_SITE_CONFIG" ciq/testdata/site.json
python3 -m unittest discover -s tests -p 'test_*.py'
PYTHONPATH="router:$PYTHONPATH" python3 -m unittest discover -s router/test -p 'test_*.py'
# Default to the bundled sample policy so results do not depend on host state.
(cd ciq && PYTHONPATH="$ciq_pythonpath" CIQ_POLICY="${CIQ_POLICY:-testdata/policy.json}" python3 -m unittest discover -p 'test_*.py')
python3 -m unittest discover -s pipeline/tests -t pipeline -p 'test_*.py'
python3 -m unittest discover -s gh-tools -p 'test_*.py'
python3 -m py_compile dashboard/machines/stats.py
(cd dashboard/factory && python3 -m unittest test_live_logs test_gate_stats test_gate_cost test_live_jobs test_host_probes)
if command -v node >/dev/null 2>&1; then
  node --test watcher/*.test.mjs
else
  echo "node not found: watcher tests skipped"
fi
