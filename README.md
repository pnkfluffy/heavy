<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/logo/heavy-lockup-dark-512.png">
  <source media="(prefers-color-scheme: light)" srcset="assets/logo/heavy-lockup-light-512.png">
  <img src="assets/logo/heavy-lockup-light-512.png" alt="Heavy" width="256" height="80">
</picture>

## CI for machines you already own.

Heavy runs your tests, builds and agent jobs on machines you own, two at home or a team's rack, over SSH. No cloud needed.

### Quick start

**Needs only Git, Python 3.10 or later and a POSIX shell.** No SSH, cloud or account. The PR gate needs GitHub; jobs do not.

```sh
git clone https://github.com/pnkfluffy/heavy.git && cd heavy
sh examples/demo/run.sh
sh examples/demo/batch.sh
```

**1 min:** look for `gate passed`, then `batch passed`. **2 min:** [add this machine](#3-add-this-machine-2-minutes), no SSH needed. **5 min:** [add more and gate PRs](#4-add-another-machine-and-gate-prs-5-minutes).

<img src="https://github.com/pnkfluffy/heavy/releases/download/media/demo-bisect-revert.gif" height="360" alt="Heavy dashboard catching a broken merge in the post-merge batch, bisecting the culprit, and reverting it while new PRs keep landing">

*A broken merge caught in the post-merge batch, bisected automatically, and reverted while new PRs keep landing.*

**Status: v0, no support promise.** I built Heavy for my own machines. Config and interfaces can still change. Every PR runs 2,077 Python tests on Linux and again on macOS. Apache-2.0, so change any part of it to fit your fleet.

**Install.** Clone, then link one file onto your `PATH` ([step 3](#3-add-this-machine-2-minutes)). Heavy is Python standard library plus POSIX `sh`, with nothing to build. WSL2 and ARM64 Linux are not in CI. `main` is ahead of the only tag, `v0.1.0` ([changelog](CHANGELOG.md)).

**Cost.** GitHub lists its hosted runners at $0.006 per minute for Linux 2-core and $0.062 for macOS ([pricing](https://docs.github.com/en/billing/reference/actions-runner-pricing), December 2026). Heavy adds no per-minute charge: a job costs its power.

## What Heavy does

- **Runs each job on your least busy machine.** `heavy npm test` picks a host from live CPU, memory and disk, syncs the work tree over SSH and rsync, and streams the output back.
- **Runs many jobs at once.** Jobs run in parallel across hosts, as many per host as its memory and disk limits allow, and the optional queue adds CPU-based admission. Heavy does not cache build outputs between jobs.
- **Gates PRs fast, then finds and reverts a bad merge.** A short gate lands the PR. The post-merge batch runs the long suites; when it is red, Heavy bisects it and reverts the culprit.
- **Fits any repository.** `heavy <cmd>` and the demos work in any folder or Git repository, GitLab included. The PR gate uses GitHub and `gh`.
- **Keeps you in control.** Jobs use your own SSH keys, and `heavy host add` never accepts a host key for you. See [what runs where](#security).

**Next steps.** [Add this machine](#3-add-this-machine-2-minutes) with no SSH server. SSH is needed only for [other machines and the PR gate](#4-add-another-machine-and-gate-prs-5-minutes).

## Quick start in detail

### 1. Offline demo (1 minute)

Both demos run on this machine.

The first validates the sample project, plans the gate, and runs its checks. The second plants a red merge, bisects it, and reverts it.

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

`heavy project add -- CMD` (below) writes this file for you. Demo options: `run.sh --json` shows the raw plans, and `batch.sh --proof DIR` keeps its proof report in `DIR`; it also runs a handback hook (look for `hook: event=reverted`). After you link `heavy` (step 3), `heavy demo` runs the first demo from any folder. For a post-merge batch with bisect and revert, set `"type": "batch"` and add `batch.suites`. [examples/demo/.ci/factory.json](examples/demo/.ci/factory.json) is a full example, and the [config schema](pipeline/engine/schema/factory.v2.schema.json) describes every key. Run `python3 pipeline/cli.py batch --help` to run a batch on your own repository.

### 2. Live dashboard replay (2 minutes)

```sh
sh examples/demo/dashboard.sh
```

Open `http://127.0.0.1:43002/`. You see a sample fleet with jobs at each station. The page serves a recorded answer (`server.py --sample`) and reads no live data. Press Ctrl-C to stop. The [Dashboard](#dashboard) section starts the same page on your own fleet.

<a id="3-add-your-own-machine-5-minutes"></a>

### 3. Add this machine (2 minutes)

This step needs no SSH server. Link Heavy from this checkout, add the machine you are on, and run your own command in your own folder. `~/.local/bin` must be on your `PATH`.

```sh
heavy_src=$PWD
mkdir -p "$HOME/.local/bin"
ln -s "$PWD/router/heavy.py" "$HOME/.local/bin/heavy"
heavy host add                       # this machine
cd ~/code/myapp
heavy npm test                       # any command of yours
```

`heavy host add` checks this machine over SSH at `localhost`. When the check passes, it saves this machine as the host `local`, and Heavy reaches it over SSH like any other host. When no SSH server answers, or another check fails, it adds this machine as a **local-only host** and exits 0. On a local-only host:

- `heavy <cmd>` runs the command on this machine, in the folder you are in, as you. It uses no SSH, makes no copy of the work tree, and does not sandbox the command. The exit code is the command's.
- `heavy status` and `heavy where <cmd>` say that this machine is the only host, in local-only mode.
- SSH is needed only for other machines and the PR gate. Run `heavy host add` again and it prints each failed check as a `fix:` line. Fix those and run it once more to switch this machine to SSH. Adding any host over SSH ends local-only mode.

Before you add a machine, `heavy <cmd>` runs the command here in the same way, after one `[heavy]` notice line on stderr. `heavy -q <cmd>` and `heavy --local <cmd>` print no notice.

### 4. Add another machine and gate PRs (5 minutes)

This step needs SSH. It runs `heavy <cmd>` on this machine, a home LAN, or both, and gates GitHub PRs.

Plain LAN SSH works directly with `user@<host>.local` or `user@<LAN IP>`. Tailscale or WireGuard is optional; you only need a VPN when your machines sit on different networks (for example, a laptop you take outside).

1. Install Git 2.40 or later, rsync 3.1 or later, the OpenSSH client and server, `/usr/bin/python3`, and the GitHub CLI (`gh`) on this machine. Turn on the SSH server (macOS: System Settings > General > Sharing > Remote Login; Ubuntu: `sudo apt install openssh-server`). Each job host needs SSH, Git, rsync 3.1 or later, and `/usr/bin/python3`. On macOS, install Homebrew rsync.
2. Make sure SSH to every job host works without a prompt. Heavy reaches this machine over SSH too, at `localhost`. If you do not have a key yet, run `ssh-keygen` and add the public key to `~/.ssh/authorized_keys` on each job host. Make sure `~/.ssh/config` exists (an empty file is fine).
3. Add your hosts and run a job, in the same shell as step 3.

   ```sh
   heavy host add                       # this machine, over SSH now
   heavy host add mini me@mini.local    # a machine on the LAN
   cd ~/code/myapp
   heavy npm test                       # runs on the best host
   ```

`heavy host add` probes the host with one `ssh -o BatchMode=yes` call and never auto-accepts host keys. If any check of a named host fails (promptless SSH, `uname`, `/usr/bin/python3`, Git, or rsync 3.1), it prints one `fix:` line for each and writes nothing. When all checks pass, it saves the host to `~/.config/compute/system.json`. With no argument, it adds this machine as `local` at `localhost`; only on a machine with no Heavy config does a failed check make it a local-only host (step 3). Running the command again re-checks the host and prints `already added`. Changing the address for an existing name requires `--replace`. Pass `--offers browser` to mark a host for browser jobs (`pw`).

Heavy needs no other config file or environment variable. It picks a host from live CPU, memory, and disk readings, syncs the work tree into `~/compute-router.noindex`, streams command output back, and copies back the results you request. Run `heavy where <cmd>` to see which host Heavy would pick without running anything. Heavy installs Node and npm dependencies on the host only when a project declares its Node version (`.node-version`, `.nvmrc`, or `package.json` `engines.node`). Running `heavy project add -- npm test` below writes `.node-version` if the project does not name one.

#### Gate a GitHub PR

Enroll a repository and start the gate. This needs a host added over SSH (step 4), a GitHub repository and a `gh` login. Run these commands in the same shell as step 3, inside a checkout of your GitHub repository:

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
- **Device B** runs CI. Run steps 3 and 4 and `heavy project add` on Device B, then start `pr_gate.py run` there so PR gates keep running when Device A sleeps.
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

- **Platforms:** Linux and macOS, tested in CI on every PR. Windows through WSL2 and Linux on ARM64 are not in CI. Heavy has nothing to compile.
- **Caller and job hosts:** SSH, Git, rsync 3.1 or later, and `/usr/bin/python3`. A local-only host needs only `/usr/bin/python3`.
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

`heavy` runs the commands its caller gives it on your hosts. Read [SECURITY.md](SECURITY.md) before giving anyone access. What runs where:

- **As whom.** A job runs on one of your hosts as the SSH login user of that host. It can do anything that user can.
- **Over what.** Heavy reaches every host, `localhost` too, with the system `ssh` client, your own keys and your `~/.ssh/config`, and it never answers a prompt. Files travel by rsync over the same SSH connection.
- **Host keys.** Heavy never accepts a host key for you. An unknown key fails `heavy host add` with a `fix:` line.
- **No sandbox.** Heavy does not isolate a job in a container or a namespace. On Linux it puts the job in a systemd user scope, only to stop it cleanly.
- **Local-only host.** A local-only host runs each command on this machine as the current user, with no SSH and no sandbox, the same as `heavy --local <cmd>`. It opens no port and writes nothing under `~/.ssh`.
- **PR gate.** The gate runs a PR head only when the repository's GitHub ID equals the pinned `repo_id`, the base and head are in that repository (no forks), the author is in `pushers`, and a `pushers` account pushed the head.
- **Secrets.** Proof records keep the names of `-e` variables and a digest, never the values. Heavy does not sync `.env`, key, or credential files by default.
- **Listeners.** The queue listens only on a Unix socket. The dashboard binds to `127.0.0.1` by default and has no authentication.

## Terms

- **CI.** Running a project's checks automatically on each change. In Heavy, that is the gate before a merge and the batch after it.
- **Gate (PR gate).** The short check that runs on each eligible pull request before it merges, and posts the `ci-cd/gate` status.
- **Batch (post-merge batch).** The long suites, run on the branch tip for every landing since the last green commit.
- **Bisect.** The search through those landings for the one that turned a test red.
- **Revert.** A commit that undoes that landing. It lands only if every batch suite passes on it.
- **Host.** A machine that Heavy runs jobs on over SSH, listed under `hosts` in `~/.config/compute/system.json`. A **local-only host** is this machine, used without SSH.
- **Queue (`ciq`).** An optional service that orders waiting jobs by lane and age.

## Contributing

Bug reports and general fixes are welcome; an agent reviews and merges them.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
