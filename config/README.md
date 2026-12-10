# Configuration reference

The [Configuration](../README.md#configuration) section of the main README lists the config files. This page has the details that a first setup does not need.

## Config lookup order

A routing or site file reads the `system.json` in its own directory.

- **Routing config:** installed `~/.config/compute/routing.json` (or `system.json` there alone), then `COMPUTE_ROUTING_CONFIG`, then `config/routing.json` in the checkout. When an installed file exists, Heavy ignores the environment variable.
- **Site config:** `COMPUTE_SITE_CONFIG`, then `config/site.json` in the checkout, then `~/.config/compute/site.json`.

## Alerts and agent hooks (optional)

- **Alerts:** `router/mini_watch.py` (host down, drive and Docker incidents, stalled watcher) routes through `router/notify.py` via `send(channel, text, target)` on the `event` and `direct` channels. Pick the adapter in `site.json` `notify.adapter` (`stdout`, `webhook` with `url`, `argv` with a command template using `{channel}`, `{target}`, and `{text}`, or your own module exporting `send()` and `check_target()`). `routing.json` `mini_alerts.notify` holds adapter settings and `mini_alerts.topic` sets the target. `notify.target_pattern` constrains target format. The watcher uses `watcher/notify.mjs`.
- **Agent hooks:** An agent system running jobs plugs in through `site.json` `agent_hooks.module` (`router/agent_hooks.py`: reports the task of a job folder, when its work landed, and which files its processes hold open) and `agent_env` (its environment variable names). Without them, the router behaves the same with less context for failed-output cleanup.
- **Gate credentials:** The pre-merge gate uses the `gh` login and Git credentials from `site.json` `paths.gate_home` (default: passwd home). `gate_publisher` in `system.json` must match that login: `deploy.py` and the merge batch count only `ci-cd/gate` statuses posted by that account.

## Caller state and output files

- `~/.cache/heavy/` (under the passwd home, regardless of `$HOME`): probe, gate, and busy caches, copy-in slot locks, and queue markers shared across all `heavy` processes of the user. Created with mode 0700; `heavy` refuses to use it if it is a symlink or owned by another user. Override with `HEAVY_STATE_DIR` (absolute path).
- `~/.local/share/compute-router/`: job log, proof records (`-e` variable names and a digest, never the values), and staging.
- Environment paths outside the work tree (for example `E2E_REPORT_DIR=/abs/path`) are handed to the job as a scratch folder on the host. Heavy copies them back only when the path is under the directory where `heavy` started, the caller's `$TMPDIR` (only when it is a real directory owned by this user with no group or world write access), `~/.local/share/compute-router/output/` (override with `HEAVY_OUTPUT_DIR`), or a folder listed in `sync.env_output_roots` (absolute paths, default none).
- Snapshot folders without `.git` can seed from the Git objects of their source work tree: `heavy seed-marker DIR --worktree WT [--commit SHA]` writes `DIR/.heavy-seed.json`. Heavy only uses markers it wrote for that folder; any other folder gets a full copy.

## Outside runners (optional)

`heavy` can send a job to an outside runner (a machine it does not own, lent for one job) when every eligible host is at capacity and the queue gives the go-ahead. It talks to outside runners only through a plug: a service from another project serving a Unix socket on the same host. See [router/outside.py](../router/outside.py) and its contract cases in [tests/fixtures/outside-cases.json](../tests/fixtures/outside-cases.json). Heavy's config names no plug by default. With no plug socket, or with a slow, broken, or resting plug, jobs run on your own hosts only. `heavy` accepts only free offers unless `outside_runners.allow_paid` is true in `site.json`.
