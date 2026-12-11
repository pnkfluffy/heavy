# Configuration

Fleet configuration lives in `~/.config/compute/` under the passwd home:

- `system.json`: the fleet settings. `heavy host add` and `heavy project add` fill `hosts`, `projects`, `pushers` and `gate_publisher`. Larger fleets also set the primary host, plugs, and release hosts (`deploy: true`). Schema: `config/system.schema.json`. Four-host template: `config/system.example.json`.
- `routing.json` (optional): lanes, admission thresholds, cleanup caps, and provider settings. An omitted key uses its default (`config/defaults.json`, else the code default). Template: `config/routing.example.json`.
- `site.json` (optional): site-specific values. Without it, Heavy uses the neutral values of `config/site.example.json` with the keys of `system.json`.
- `.ci/factory.json`: lives in each repository and defines its gate checks.
- `ciq/deploy.conf`: the repository and branch accepted by the queue deploy script. Template: `ciq/deploy.conf.example`.

## Config lookup order

A routing or site file reads the `system.json` in its own directory.

- **Routing config:** installed `~/.config/compute/routing.json` (or `system.json` there alone), then `COMPUTE_ROUTING_CONFIG`, then `config/routing.json` in the checkout. When an installed file exists, Heavy ignores the environment variable.
- **Site config:** `COMPUTE_SITE_CONFIG`, then `config/site.json` in the checkout, then `~/.config/compute/site.json`.

## Alerts and agent hooks (optional)

- **Alerts:** `router/mini_watch.py` reports a host down, drive and Docker incidents, and a stalled watcher through `router/notify.py`. `site.json` `notify.adapter` picks `stdout`, `webhook` (with `url`), `argv` (a command template of `{channel}`, `{target}` and `{text}`), or your own module with `send()` and `check_target()`. `routing.json` `mini_alerts` holds its settings and target.
- **Agent hooks:** An agent system running jobs plugs in through `site.json` `agent_hooks.module` (`router/agent_hooks.py`) and `agent_env` (its environment variable names). Without them, the router has less context for failed-output cleanup.
- **Gate credentials:** The pre-merge gate uses the `gh` login and Git credentials from `site.json` `paths.gate_home` (default: passwd home). `gate_publisher` in `system.json` must match that login: `deploy.py` and the merge batch count only `ci-cd/gate` statuses posted by that account.

## Caller state and output files

- `~/.cache/heavy/` (under the passwd home, mode 0700): probe, gate and busy caches, slot locks, and queue markers. `heavy` refuses it if it is a symlink or another user's folder. `HEAVY_STATE_DIR` overrides it.
- `~/.local/share/compute-router/`: job log, proof records ([Security](../README.md#security)), and staging.
- An environment path outside the work tree (such as `E2E_REPORT_DIR=/abs/path`) becomes a scratch folder on the host. Heavy copies it back only if it is under the start directory, your private `$TMPDIR`, `~/.local/share/compute-router/output/` (or `HEAVY_OUTPUT_DIR`), or a `sync.env_output_roots` folder.
- A snapshot folder without `.git` can seed from its source work tree's Git objects: `heavy seed-marker DIR --worktree WT [--commit SHA]` writes `DIR/.heavy-seed.json`. Any folder without its own marker gets a full copy.

## Outside runners (optional)

`heavy` can send a job to an outside runner, a machine lent for one job, when every eligible host is full and the queue agrees. It reaches one only through a plug, another project's service on a local Unix socket ([router/outside.py](../router/outside.py), [contract cases](../tests/fixtures/outside-cases.json)). By default no plug is named, so jobs run on your own hosts only. `heavy` accepts only free offers unless `outside_runners.allow_paid` is true in `site.json`.
