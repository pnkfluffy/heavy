# Configuration reference

The [README](../README.md#configuration) lists the configuration files. This page has the details that a first run
does not need.

## Wire your own repo

Heavy reads one file per repository, `.ci/factory.json`. This is the smallest one:

```json
{
  "version": 2, "project": "myapp", "type": "direct",
  "gate": {"checks": [{"id": "test", "run": ["make", "test"]}]}
}
```

Put your own test command in `run`. Two dry runs in the Heavy checkout read the file and run no check:

```sh
python3 pipeline/cli.py validate --tree ~/code/myapp
python3 pipeline/cli.py plan gate --tree ~/code/myapp
```

For a post-merge batch, set `"type": "batch"` and add `batch.suites`, as in
[examples/demo/.ci/factory.json](../examples/demo/.ci/factory.json). The [config
schema](../pipeline/engine/schema/factory.v2.schema.json) describes every key.

The 3 commands of the README's own-repo path:

- **`heavy <cmd>`** needs no host, SSH, GitHub or config file, and exits with the command's code. The `[heavy]` line
  goes to stderr, and `-q` leaves it out. Once you add a host, the same line runs on your least busy machine.
- **`heavy project add -- <cmd>`** needs a Git repository. It writes `.ci/factory.json`, a gate with that command as
  its one check, and keeps a file that exists.
- **`heavy gate`** runs every check of `gate.checks` in the work tree as it is. It exits 0 for `gate green`, 1 for
  `gate red`, and 2 if no check ran.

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
- An environment path outside the work tree (such as `E2E_REPORT_DIR=/abs/path`) becomes a scratch folder on the host.
  Heavy copies it back only if it is under the start directory, your private `$TMPDIR`,
  `~/.local/share/compute-router/output/` (or `HEAVY_OUTPUT_DIR`), or a `sync.env_output_roots` folder.
- A snapshot folder without `.git` can seed from its source work tree's Git objects: `heavy seed-marker DIR --worktree
  WT [--commit SHA]` writes `DIR/.heavy-seed.json`. Any folder without its own marker gets a full copy.
