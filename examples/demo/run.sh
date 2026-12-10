#!/bin/sh
set -eu

case "${1-}" in
  "") mode=story ;;
  --json) mode=json ;;
  *)
    printf '%s\n' 'usage: sh examples/demo/run.sh [--json]' >&2
    exit 2
    ;;
esac

cd "$(dirname "$0")/../.."
root=$(pwd -P)
export COMPUTE_SITE_CONFIG="$root/config/site.example.json"

python3 - "$mode" "$root/examples/demo" <<'PY'
import json
import subprocess
import sys

mode, demo = sys.argv[1:]
raw = mode == "json"


def cli(*args):
    run = subprocess.run([sys.executable, "pipeline/cli.py", *args], capture_output=True, text=True)
    if raw or run.returncode:
        sys.stdout.write(run.stdout)
        sys.stderr.write(run.stderr)
    if run.returncode:
        sys.exit(run.returncode)
    return run.stdout


def say(line):
    if not raw:
        print(line, flush=True)


def names(rows):
    return ", ".join(row["id"] for row in rows)


say("Heavy demo 1: the PR gate and the post-merge batch of a sample project (examples/demo).")
cli("validate", "--tree", demo, "--project", "demo")
say("1. Validate: examples/demo/.ci/factory.json is a valid config for project demo.")
gate = json.loads(cli("plan", "gate", "--tree", demo))
say("2. Plan the gate: %d check (%s) needs about %d s of its %d s budget. A PR lands only if it passes."
    % (len(gate["steps"]), names(gate["steps"]), gate["seconds"], gate["budgetSeconds"]))
batch = json.loads(cli("plan", "batch", "--tree", demo))
say("3. Plan the batch: %d suite (%s) runs after each merge, with a %d s limit."
    % (len(batch["suites"]), names(batch["suites"]), batch["suites"][0]["timeoutSeconds"]))
with open(demo + "/.ci/factory.json", encoding="utf-8") as stream:
    config = json.load(stream)


def run(step, commands):
    for command in commands:
        say("%s on this machine: %s" % (step, " ".join(command["run"])))
        sys.stdout.flush()
        subprocess.run(command["run"], check=True, cwd=demo)


run("4. Run the gate", config["gate"]["checks"])
if not raw:
    subprocess.run([sys.executable, "examples/demo/preview.py", demo], check=True)
run("5. Run the batch", config["batch"]["suites"])
say("Done: Heavy checked, planned and ran both stages here. Nothing was posted and nothing left this machine.")
say("Next: sh examples/demo/batch.sh  (a bad merge is caught, bisected and reverted)")
PY
