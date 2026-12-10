# Configuration reference

The [README](../README.md#configuration) lists the configuration files. This page has the details that a first run
does not need.

## Larger fleets

`system.json` also sets the primary host, plugs, and release hosts (`deploy: true`). `ciq/deploy.conf` names the
repository and branch accepted by the queue deploy script. Template: `ciq/deploy.conf.example`.

## Config lookup order

A routing or site file reads the `system.json` in its own directory.

- **Routing config:** installed `~/.config/compute/routing.json` (or `system.json` there alone), then
  `COMPUTE_ROUTING_CONFIG`, then `config/routing.json` in the checkout. When an installed file exists, Heavy ignores
  the environment variable.
- **Site config:** `COMPUTE_SITE_CONFIG`, then `config/site.json` in the checkout, then `~/.config/compute/site.json`.

Once `system.json` exists, `heavy config show` prints the effective routing config, one leaf per line, and
`heavy config sources` adds the layer of each. Before that, both exit 1.

## Alerts and agent hooks (optional)

- **Alerts:** `router/mini_watch.py` reports a host down, drive and Docker incidents, and a stalled watcher through
  `router/notify.py`. `site.json` `notify.adapter` picks `stdout`, `webhook` (with `url`), `argv` (a command template
  of `{channel}`, `{target}` and `{text}`), or your own module with `send()` and `check_target()`. `routing.json`
  `mini_alerts` holds its settings and target.
- **Agent hooks:** An agent system running jobs plugs in through `site.json` `agent_hooks.module`
  (`router/agent_hooks.py`) and `agent_env` (its environment variable names). Without them, the router has less
  context for failed-output cleanup.
- **Gate credentials:** The pre-merge gate uses the `gh` login and Git credentials from `site.json` `paths.gate_home`
  (default: passwd home). `gate_publisher` in `system.json` must match that login: `deploy.py` and the merge batch
  count only `ci-cd/gate` statuses posted by that account.

## Caller state and output files

- `~/.cache/heavy/` (under the passwd home, mode 0700): probe, gate and busy caches, slot locks, and queue markers.
  `heavy` refuses it if it is a symlink or another user's folder. `HEAVY_STATE_DIR` overrides it.
- `~/.local/share/compute-router/`: job log, proof records ([Security](../README.md#security)), and staging.
- An environment path outside the work tree (such as `E2E_REPORT_DIR=/abs/path`) becomes a scratch folder on the
  host. Heavy copies it back only if it is under the start directory, your private `$TMPDIR`,
  `~/.local/share/compute-router/output/` (or `HEAVY_OUTPUT_DIR`), or a `sync.env_output_roots` folder.
- A snapshot folder without `.git` can seed from its source work tree's Git objects:
  `heavy seed-marker DIR --worktree WT [--commit SHA]` writes `DIR/.heavy-seed.json`. Any folder without its own
  marker gets a full copy.

## Environment variables of the PR gate and the dashboard

- `PR_GATE_HEAVY` (default `~/.local/bin/heavy`), `PR_GATE_GH` and `PR_GATE_REPO` override the `heavy` and `gh`
  paths and the repository of a manual `gh-tools/pr_gate.py tick`.
- `dashboard/factory/server.py` reads `PORT` for `--port` and `CIF_BIND` for `--host`.
