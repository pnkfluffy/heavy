<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/logo/heavy-lockup-dark-512.png">
  <source media="(prefers-color-scheme: light)" srcset="assets/logo/heavy-lockup-light-512.png">
  <img src="assets/logo/heavy-lockup-light-512.png" alt="Heavy" width="256" height="80">
</picture>

## CI for machines you already own.

Heavy runs tests, builds and agent jobs from any Git repository on your own machines, two at home or a team's rack, over SSH.

### Quick start

**The demos need only Git, Python 3.10+ and a POSIX shell.** No SSH, account or cloud. The PR gate uses GitHub and `gh`; `heavy <cmd>` does not.

```sh
git clone https://github.com/pnkfluffy/heavy.git && cd heavy
sh examples/demo/run.sh
sh examples/demo/batch.sh
```

<img src="https://github.com/pnkfluffy/heavy/releases/download/media/demo-bisect-revert.gif" height="360" alt="Heavy dashboard catching a broken merge in the post-merge batch, bisecting the culprit, and reverting it while new PRs keep landing">

*A broken merge caught in the post-merge batch, bisected automatically, and reverted while new PRs keep landing.*

**Status: v0, no support promise.** Every PR runs 2,073 tests on Linux and on macOS. [Changelog](CHANGELOG.md).

I built Heavy for my own machines. Config and interfaces can still change. Apache-2.0, so change any part of it.

**After the demos, run your own command.** The install is one link from the checkout into your `PATH`. Heavy is Python standard library and POSIX `sh`, with nothing to build.

```sh
mkdir -p "$HOME/.local/bin" && ln -sf "$PWD/router/heavy.py" "$HOME/.local/bin/heavy"
heavy git status
```

`heavy <your test command>` works in any folder. Until you add a machine, Heavy says so and runs the command on this machine.

**Platforms.** Linux and macOS. Windows through WSL2 and Linux on ARM64 are not in CI, but Heavy has nothing to compile.

## What Heavy does

- **Runs each job on your least busy machine.** `heavy npm test` picks a host from live CPU, memory and disk, syncs the work tree over SSH and rsync, and streams the output back.
- **Runs jobs in parallel.** Jobs run at the same time across hosts, and a host takes jobs until its memory or disk limit, with no fixed count. The PR gate checks every open PR at once, and the optional queue (`ciq`) adds CPU-based admission. Heavy does not cache build outputs between jobs.
- **Gates PRs fast, runs full suites after merge.** A short gate lands the PR; the post-merge batch runs the long suites.
- **Finds and reverts a bad merge.** When the batch is red, Heavy bisects it and reverts the culprit.
- **Works with any Git host.** `heavy <cmd>`, both demos and `pipeline/cli.py batch` need no GitHub.
- **Keeps you in control.** A job runs as the SSH user of its host, with your own SSH keys, and `heavy host add` never accepts a host key for you. See [Security and terms](#security).

**Next steps.** [Live dashboard replay](#2-live-dashboard-replay-2-minutes) (2 minutes). [Add your own machine](#3-add-your-own-machine-5-minutes) (5 minutes) with `heavy host add`.

## Quick start in detail

### 1. Offline demo (1 minute)

Run both demos from the checkout:

- `sh examples/demo/run.sh` validates the sample project, plans the gate, and runs its checks. Look for `gate passed`. `--json` prints the raw plans.
- `sh examples/demo/batch.sh` plants a red merge, bisects it, and reverts it. Look for `hook: event=reverted` and `batch passed`. `--proof DIR` keeps its proof report.
- `heavy demo` runs the first demo from any folder.

#### Wire your own repo

Heavy reads one file per repository, `.ci/factory.json`. This is the smallest one, a gate with one check:

```json
{
  "version": 2, "project": "myapp", "type": "direct",
  "gate": {"checks": [{"id": "test", "run": ["make", "test"]}]}
}
```

Put your own test command in `run`, then check the file and see the gate plan, still with no SSH:

```sh
python3 pipeline/cli.py validate --tree ~/code/myapp
python3 pipeline/cli.py plan gate --tree ~/code/myapp
```

`heavy project add -- CMD` (below) writes this file for you. For a post-merge batch with bisect and revert, set `"type": "batch"` and add `batch.suites`. [examples/demo/.ci/factory.json](examples/demo/.ci/factory.json) is a full example, and the [config schema](pipeline/engine/schema/factory.v2.schema.json) describes every key. Run `python3 pipeline/cli.py batch --help` to run a batch on your own repository.

### 2. Live dashboard replay (2 minutes)

```sh
sh examples/demo/dashboard.sh
```

Open `http://127.0.0.1:43003/`. You see a sample fleet with jobs at each station. The page serves a recorded answer (`CIF_REPLAY` mode) and reads no live data. Press Ctrl-C to stop. The [Dashboard](#dashboard) section starts the same page on your own fleet.

### 3. Add your own machine (5 minutes)

Until you add a machine, `heavy <cmd>` runs the command on this machine as you, with one notice line. This step adds this machine, machines on your LAN, or both as hosts that Heavy reaches over SSH, and gates GitHub PRs.

Plain LAN SSH works directly with `user@<host>.local` or `user@<LAN IP>`. Tailscale or WireGuard is optional; you only need a VPN when your machines sit on different networks (for example, a laptop you take outside).

1. Install Git 2.40 or later, rsync 3.1 or later, the OpenSSH client and server, `/usr/bin/python3`, and the GitHub CLI (`gh`) on this machine. Turn on the SSH server (macOS: System Settings > General > Sharing > Remote Login; Ubuntu: `sudo apt install openssh-server`). Each job host needs SSH, Git, rsync 3.1 or later, and `/usr/bin/python3`. On macOS, install Homebrew rsync.
2. Make sure SSH to every job host works without a prompt. Heavy reaches this machine over SSH too, at `localhost`. If you do not have a key yet, run `ssh-keygen` and add the public key to `~/.ssh/authorized_keys` on each job host. Make sure `~/.ssh/config` exists (an empty file is fine).
3. Link Heavy from this checkout, add your hosts, and run a job. `~/.local/bin` must be on your `PATH`.

   ```sh
   heavy_src=$PWD
   mkdir -p "$HOME/.local/bin"
   ln -sf "$heavy_src/router/heavy.py" "$HOME/.local/bin/heavy"
   heavy host add                       # this machine
   heavy host add mini me@mini.local    # a machine on the LAN
   cd ~/code/myapp
   heavy npm test                       # runs on the best host
   ```

`heavy host add` probes the host with one `ssh -o BatchMode=yes` call and never auto-accepts host keys. If any check fails (promptless SSH, `uname`, `/usr/bin/python3`, Git, or rsync 3.1), it prints one `fix:` line and writes nothing. When all checks pass, it saves the host to `~/.config/compute/system.json`. With no argument, it adds this machine as `local` at `localhost`. Running the command again re-checks the host and prints `already added`. Changing the address for an existing name requires `--replace`. Pass `--offers browser` to mark a host for browser jobs (`pw`).

Heavy needs no other config file or environment variable. It picks a host from live CPU, memory, and disk readings, syncs the work tree into `~/compute-router.noindex`, streams command output back, and copies back the results you request. Run `heavy where <cmd>` to see which host Heavy would pick without running anything. Heavy installs Node and npm dependencies on the host only when a project declares its Node version (`.node-version`, `.nvmrc`, or `package.json` `engines.node`). Running `heavy project add -- npm test` below writes `.node-version` if the project does not name one.

#### Gate a GitHub PR

Enroll a repository and start the gate. Run these commands in the same shell as step 3.3, inside a checkout of your GitHub repository:

```sh
cd ~/code/myapp
heavy project add -- npm test
git add .ci/factory.json             # and .node-version, if project add wrote it
git commit -m "Add the Heavy gate"
git push
gh auth setup-git
python3 "$heavy_src/gh-tools/pr_gate.py" run
```

What `heavy project add` does:

- Reads the repository from `git remote get-url origin` (or accepts `OWNER/REPO`), fetches its numeric ID and default branch via `gh`, and writes the entry to `projects` in `~/.config/compute/system.json`.
- Writes your `gh` login to `pushers` and `gate_publisher` when the file has none, and prints both. It never overwrites an existing list or publisher.
- With `-- CMD`, writes a starter `.ci/factory.json` with that command as the single gate check when the checkout does not have one. For a Node command, it adds the install step matching your lock file (`npm ci` for `package-lock.json`) and writes `.node-version` from `node --version` if no Node version is declared. If the CI engine rejects the generated config, it writes nothing and prints why. Commit the new files: the gate reads `.ci/factory.json` at the tip of the PR's base branch.

`gh auth setup-git` lets Git fetch private repositories using your `gh` login. `pr_gate.py run` checks open PRs every 60 seconds and posts the `ci-cd/gate` status. Use `pr_gate.py tick --pr N` for a single pass and `pr_gate.py status N` to inspect recorded status. `systemd/cr-pr-gate.service` is an example service unit for the loop.

The gate works on both public and private repositories. Each enrolled project pins `repo_id` (the numeric GitHub repository ID), and both the PR base and head must belong to that repository. Both the PR author and the account that pushed the PR head must be listed in `pushers`. See [PR gate trust](SECURITY.md#pr-gate-trust).

To enable a post-merge batch, set `"type": "batch"` and `batch.suites` in `.ci/factory.json`. In v0, run batches manually with `python3 "$heavy_src/pipeline/cli.py" batch --repo ~/code/myapp` (see `batch --help`).

| Environment variable | Value |
|---|---|
| `PR_GATE_HEAVY` | Path to the Heavy executable. Default `~/.local/bin/heavy` in the account home. |
| `PR_GATE_GH` | GitHub CLI command or path. Default `gh`. |
| `PR_GATE_REPO` | Enrolled `owner/repo` for a manual tick. Default is the repository of the site's `deploy.origin`, else the first enrolled one. |

#### Two devices: code on one, run CI on the other

Device A is where you write code. Device B is an always-on Mac mini or Linux box.

- **Device A** runs `heavy <cmd>`. Add Device B with `heavy host add deviceb me@deviceb.local`. Heavy syncs the work tree to Device B over SSH, runs the build or test there, and streams output back.
- **Device B** runs CI. Run step 3.3 and `heavy project add` on Device B, then start `pr_gate.py run` there so PR gates keep running when Device A sleeps.
- When jobs from Device A and gates on Device B share Device B, add [`ciq`](#share-the-fleet-between-many-agents-optional-ciq) on Device B.

### Share the fleet between many agents (optional `ciq`)

Add the queue when more than one caller or coding agent sends jobs to the same hosts. `ciq` gives each waiting job a turn by lane and age. Run it on one controller host:

```sh
mkdir -p ~/.local/share/ciq && ln -sfn "$PWD/ciq" ~/.local/share/ciq/current
python3 ~/.local/share/ciq/current/ciq.py mode order
python3 ~/.local/share/ciq/current/ciq.py serve &
sleep 2 && python3 ~/.local/share/ciq/current/ciq.py status
```

Then write `~/.config/compute/routing.json` with one key:

```json
{"version": 1, "local_fallback": false}
```

Any omitted key keeps its built-in default from `config/defaults.json`, and the never-sync lists stay active. With this enabled, Heavy only admits a job on a configured host after the queue grants it a turn. If `ciq` stops, jobs wait and `heavy where` prints `ciq required by local_fallback false` with the reason. Use `ciq/units/ciq.service` (systemd) or `ciq/org.example.ciq.plist` (launchd) to keep the queue running.

## Cost

GitHub lists its hosted runners at $0.006 per minute for Linux 2-core and $0.062 for macOS ([pricing](https://docs.github.com/en/billing/reference/actions-runner-pricing), December 2026). Heavy adds no per-minute charge: a job on your own machine costs its power.

## Dashboard

The web dashboard shows your hosts, active jobs, and PR status in a browser. Start it on the machine running the gate:

```sh
python3 "$heavy_src/dashboard/factory/server.py"
```

Open `http://127.0.0.1:43002/`. Use `--port PORT` (default `43002`, or the `PORT` variable) and `--host ADDR` (default `127.0.0.1`, or `CIF_BIND` when set) to listen elsewhere; `--help` lists both. It reads your fleet from `~/.config/compute/system.json`. The **Factory** tab displays the live PR gate and merge batch flow shown in the GIF above. Tab 3, **Time river**, plots every finished job on a timeline (host, start, end, and result) from `~/.local/share/compute-router/jobs.log`, where `heavy` appends one line per job.

On a machine where Heavy has not run a job yet, the page stays empty and the server says so at start. The [dashboard replay](#2-live-dashboard-replay-2-minutes) shows a sample fleet instead.

## Tests

Run the test suite from the checkout root with Python 3.10 or later. It uses sample config and a disposable site file for multi-host tests:

```sh
sh tests/run.sh
```

Install Node.js 22 or later to include the watcher tests. The script skips them when Node.js is absent.

## What it needs

- **Caller and job hosts:** SSH, Git, rsync 3.1 or later, and `/usr/bin/python3`.
- **macOS:** Install Homebrew rsync. Heavy checks `/opt/homebrew/bin/rsync` before `/usr/bin/rsync` on the caller, and SSH must find Homebrew rsync on each macOS job host.
- **GitHub PR gate:** A GitHub repository and the `gh` CLI.
- **Node.js projects:** Heavy manages Node.js for projects with `.node-version`, `.nvmrc`, `package.json` `engines.node`, or a project config that sets `node`. On a cache miss, the runner downloads Node from `nodejs.org` with `curl`. Set `install.node_cache_only: true` in routing config to require a preloaded runtime instead.
- **Shell-only projects:** Only need SSH and the job's own commands. The queue, dashboards, provider adapters, and notifier adapters are optional. [tests/test_core_boundary.py](tests/test_core_boundary.py) checks this dependency boundary.

## Architecture

```mermaid
flowchart LR
    Project["Project CI config"] --> Pipeline["Pipeline: validate, plan gate and batch"]
    Pipeline --> Caller["Caller runs planned commands"]
    Caller --> Router["Heavy router"]
    Router <-->|"admission and host samples"| Queue["Optional queue (ciq)"]
    Router -->|"SSH: send work and run"| Fleet["Your job hosts"]
    Router -->|"overflow"| Providers["Optional providers"]
    Fleet -->|"host samples"| Dashboard["Machines dashboard"]
```

- [Router](router/) probes hosts, picks a job host, and streams output from the remote runner.
- [Queue](ciq/) tracks waiting jobs, lane order, and host holds.
- [Pipeline](pipeline/) validates a project config and produces dry plans. See the [config schema](pipeline/engine/schema/factory.v2.schema.json).
- [Dashboard](dashboard/machines/) shows CPU, memory, network, and disk use.
- Optional providers supply overflow capacity; setup depends on the provider.

## Configuration

Fleet configuration lives in `~/.config/compute/` under the passwd home:

- `system.json`: the fleet settings file. `heavy host add` and `heavy project add` populate `hosts`, `projects` (repository, repository ID, branch), `pushers`, and `gate_publisher` (the login that posts `ci-cd/gate`). Larger fleets also configure the primary host (which deploys), plugs, and hosts that receive releases from `deploy.py --hosts` (`deploy: true`). Schema: `config/system.schema.json`. Four-host template: `config/system.example.json`.
- `routing.json` (optional): lanes, admission thresholds, cleanup caps, and provider settings. Any omitted key uses its built-in default (`config/defaults.json`, else the code default). Template: `config/routing.example.json`.
- `site.json` (optional): site-specific values. Without it, Heavy uses the neutral values from `config/site.example.json` alongside the keys in `system.json`. `tests/test_site_config.py` checks that a site file and the template share the same keys.
- `.ci/factory.json`: lives in each repository and defines its gate checks (the pre-merge gate has no separate config file of its own).
- `ciq/deploy.conf`: the repository and branch accepted by the queue deploy script. Template: `ciq/deploy.conf.example`.

### Config lookup order

A routing or site file reads the `system.json` in its own directory.

- **Routing config:** installed `~/.config/compute/routing.json` (or `system.json` there alone), then `COMPUTE_ROUTING_CONFIG`, then `config/routing.json` in the checkout. When an installed file exists, Heavy ignores the environment variable.
- **Site config:** `COMPUTE_SITE_CONFIG`, then `config/site.json` in the checkout, then `~/.config/compute/site.json`.

### Alerts and agent hooks (optional)

- **Alerts:** `router/mini_watch.py` (host down, drive and Docker incidents, stalled watcher) routes through `router/notify.py` via `send(channel, text, target)` on the `event` and `direct` channels. Pick the adapter in `site.json` `notify.adapter` (`stdout`, `webhook` with `url`, `argv` with a command template using `{channel}`, `{target}`, and `{text}`, or your own module exporting `send()` and `check_target()`). `routing.json` `mini_alerts.notify` holds adapter settings and `mini_alerts.topic` sets the target. `notify.target_pattern` constrains target format. The watcher uses `watcher/notify.mjs`.
- **Agent hooks:** An agent system running jobs plugs in through `site.json` `agent_hooks.module` (`router/agent_hooks.py`: reports the task of a job folder, when its work landed, and which files its processes hold open) and `agent_env` (its environment variable names). Without them, the router behaves the same with less context for failed-output cleanup.
- **Gate credentials:** The pre-merge gate uses the `gh` login and Git credentials from `site.json` `paths.gate_home` (default: passwd home). `gate_publisher` in `system.json` must match that login: `deploy.py` and the merge batch count only `ci-cd/gate` statuses posted by that account.

### Caller state and output files

- `~/.cache/heavy/` (under the passwd home, regardless of `$HOME`): probe, gate, and busy caches, copy-in slot locks, and queue markers shared across all `heavy` processes of the user. Created with mode 0700; `heavy` refuses to use it if it is a symlink or owned by another user. Override with `HEAVY_STATE_DIR` (absolute path).
- `~/.local/share/compute-router/`: job log, proof records (`-e` variable names and a digest, never the values), and staging.
- Environment paths outside the work tree (for example `E2E_REPORT_DIR=/abs/path`) are handed to the job as a scratch folder on the host. Heavy copies them back only when the path is under the directory where `heavy` started, the caller's `$TMPDIR` (only when it is a real directory owned by this user with no group or world write access), `~/.local/share/compute-router/output/` (override with `HEAVY_OUTPUT_DIR`), or a folder listed in `sync.env_output_roots` (absolute paths, default none).
- Snapshot folders without `.git` can seed from the Git objects of their source work tree: `heavy seed-marker DIR --worktree WT [--commit SHA]` writes `DIR/.heavy-seed.json`. Heavy only uses markers it wrote for that folder; any other folder gets a full copy.

### Outside runners (optional)

`heavy` can send a job to an outside runner (a machine it does not own, lent for one job) when every eligible host is at capacity and the queue gives the go-ahead. It talks to outside runners only through a plug: a service from another project serving a Unix socket on the same host. See [router/outside.py](router/outside.py) and its contract cases in [tests/fixtures/outside-cases.json](tests/fixtures/outside-cases.json). Heavy's config names no plug by default. With no plug socket, or with a slow, broken, or resting plug, jobs run on your own hosts only. `heavy` accepts only free offers unless `outside_runners.allow_paid` is true in `site.json`.

## Security

Heavy runs the commands that its caller gives it. It does not sandbox a job.

- **With no machine added.** `heavy <cmd>` runs the command on this machine as the current user, with no SSH and no sandbox. It prints one notice line first.
- **With hosts.** A job runs on the host that Heavy picks, as the SSH login user of that host. The job can do anything that user can do.
- **Transport and keys.** Heavy reaches every host, `localhost` too, with the system `ssh` client, your own keys and your `~/.ssh/config`. Files go by rsync over SSH. Heavy never accepts a host key for you.
- **No sandbox.** Heavy uses no container and no namespace isolation. On Linux, it puts a job in a systemd user scope only to stop the job cleanly. A Docker job is equivalent to root on its host.
- **Secrets.** By default, Heavy does not sync `.env` files or private key files (`*.pem`, `id_rsa*`, `id_ed25519*`) to a host. Proof records keep the names of `-e` variables and a digest, never the values.
- **PR gate.** The gate runs a PR only when the PR comes from the pinned repository, not a fork, and both its author and the account that pushed it are in `pushers`. Only a `ci-cd/gate` status that `gate_publisher` posts counts.
- **Local services.** The queue (`ciq`) listens only on a Unix socket. The dashboard binds to `127.0.0.1` by default and has no login.

Read [SECURITY.md](SECURITY.md) before you give anyone access.

### Terms

- **CI.** Running the checks of a project automatically on each change. In Heavy, the gate runs before a merge and the batch runs after it.
- **Gate.** The short check that runs on a PR before it merges. It posts the `ci-cd/gate` status.
- **Batch.** The long suites that run on the branch tip after merges. One batch covers every landing since the last green commit.
- **Bisect.** The search through those landings for the one that turned a test red.
- **Revert.** A commit that undoes that landing. It lands only if every batch suite passes on it.
- **Host.** A machine that Heavy runs jobs on over SSH. `heavy host add` lists it under `hosts` in `~/.config/compute/system.json`.
- **Caller.** The machine and the process that run `heavy <cmd>` and send the job.
- **Queue (`ciq`).** An optional service that orders waiting jobs by lane and age and gives each one a turn on a host.

## Contributing

Bug reports and general fixes are welcome; an agent reviews and merges them.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
