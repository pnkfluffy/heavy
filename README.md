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

**1 min:** run the 3 lines; `sh examples/demo/run.sh` prints `gate passed`. **2 min:** [run your own command](#run-your-own-command-2-minutes), no SSH needed. **5 min:** [add machines and gate PRs](#add-machines-and-gate-prs-5-minutes).

<img src="https://github.com/pnkfluffy/heavy/releases/download/media/demo-bisect-revert.gif" height="360" alt="Heavy dashboard catching a broken merge in the post-merge batch, bisecting the culprit, and reverting it while new PRs keep landing">

*A broken merge caught in the post-merge batch, bisected automatically, and reverted while new PRs keep landing.*

**Status: v0, no support promise.** I built Heavy for my own machines. Config and interfaces can still change. Every PR runs 2,077 Python tests on Linux (`ubuntu-latest`) and again on macOS (`macos-latest`, arm64). Apache-2.0. Fixes are welcome, and `sh tests/run.sh` runs the suite.

## What Heavy does

- **Runs each job on your least busy machine.** `heavy npm test` picks a host from live CPU, memory and disk, syncs the work tree over SSH and rsync, and streams the output back.
- **Runs many jobs at once.** Jobs run in parallel across your hosts. The PR gate checks open PRs in parallel and can split a PR's tests over up to 8 jobs.
- **Gates PRs fast, then finds and reverts a bad merge.** A short gate lands the PR. The post-merge batch runs the long suites; when it is red, Heavy bisects it and reverts the culprit.
- **Fits any repository.** `heavy <cmd>` runs any command (`cargo test`, `make`) in any folder or Git repository, GitLab included. The PR gate uses GitHub and `gh`.
- **Adds no per-minute charge.** GitHub lists hosted runners at $0.006 (Linux 2-core) and $0.062 (macOS) a minute ([pricing](https://docs.github.com/en/billing/reference/actions-runner-pricing), December 2026).
- **Has nothing to compile.** Heavy is Python standard library plus POSIX `sh`.
- **Keeps you in control.** A job runs as your SSH user on a host you added, with no sandbox. Heavy never accepts a host key for you, and the PR gate runs only PRs from accounts you list. See [what runs where](#security) and [what Heavy does not do](#what-heavy-does-not-do).

## Your own repository

### Run your own command (2 minutes)

Start in the Heavy checkout:

```sh
mkdir -p ~/.local/bin && ln -sf "$PWD/router/heavy.py" ~/.local/bin/heavy && export PATH="$PATH:$HOME/.local/bin"
heavy host add
cd ~/code/myapp         # your folder
heavy npm test          # your test command
```

Keep the `export` in your shell profile.

With no SSH server here, `heavy host add` adds this machine as a **local-only host**: `heavy <cmd>` runs the command here as you, with no SSH and no sandbox.

With a second machine, the same command runs on the least busy one.

### Add machines and gate PRs (5 minutes)

This step needs SSH.

Plain LAN SSH works with `user@<host>.local` or `user@<LAN IP>`. You need Tailscale or WireGuard only when your machines sit on different networks.

1. Install Git 2.40 or later, rsync 3.1 or later, the OpenSSH client and server, `/usr/bin/python3`, and the GitHub CLI (`gh`) on this machine. Turn on the SSH server (macOS: System Settings > General > Sharing > Remote Login; Ubuntu: `sudo apt install openssh-server`). Each job host needs SSH, Git, rsync 3.1 or later, and `/usr/bin/python3`. On macOS, install Homebrew rsync.
2. Make sure SSH to every job host works without a prompt. Heavy reaches this machine over SSH too, at `localhost`. If you do not have a key yet, run `ssh-keygen` and add the public key to `~/.ssh/authorized_keys` on each job host. Make sure `~/.ssh/config` exists (an empty file is fine).
3. Add your hosts and run a job.

   ```sh
   heavy host add                       # this machine, over SSH now
   heavy host add mini me@mini.local    # a machine on the LAN
   cd ~/code/myapp
   heavy npm test                       # runs on the best host
   ```

`heavy host add` probes the host with one `ssh -o BatchMode=yes` call. If a check of a named host fails (promptless SSH, `uname`, `/usr/bin/python3`, Git, or rsync 3.1), it prints one `fix:` line for each and writes nothing. With no argument, it adds this machine as `local` at `localhost`; only on a machine with no Heavy config does a failed check make it a local-only host. Run `heavy host add` again on a local-only host and it prints each failed check as a `fix:` line. Fix those and run it once more to switch this machine to SSH. Any host added over SSH ends local-only mode. `heavy help all` lists every command and option.

Heavy needs no other config file or environment variable. It syncs the work tree into `~/compute-router.noindex` on the host and copies back the results you request. A host takes as many jobs as its memory and disk limits allow, and the optional queue adds CPU-based admission. `heavy where <cmd>` shows which host Heavy would pick, and runs nothing.

Before you add a machine, `heavy <cmd>` runs nothing and prints the next step, and `heavy --local <cmd>` runs one command here without adding anything. On a local-only host, `heavy <cmd>` prints only the command's output and exits with its code.

#### Wire your own repo

Heavy reads one file per repository, `.ci/factory.json`. This is the smallest one, a gate with one check:

```json
{
  "version": 2, "project": "myapp", "type": "direct",
  "gate": {"checks": [{"id": "test", "run": ["make", "test"]}]}
}
```

Put your own test command in `run`, or run `heavy project add -- <cmd>` in your repository to write the file. Then check the file in the Heavy checkout, still with no SSH:

```sh
python3 pipeline/cli.py validate --tree ~/code/myapp
python3 pipeline/cli.py plan gate --tree ~/code/myapp
```

Both commands are dry runs. `validate` checks the file, `plan gate` prints the plan, and neither runs a check. The PR gate runs the checks, and it needs GitHub and a host added over SSH.

[examples/demo/.ci/factory.json](examples/demo/.ci/factory.json) is a full example, and the [config schema](pipeline/engine/schema/factory.v2.schema.json) describes every key. Demo options: `run.sh --json` shows the raw plans, and `batch.sh --proof DIR` keeps its proof report in `DIR`; it also runs a handback hook (look for `hook: event=reverted`). `heavy demo` runs the first demo from any folder.

#### Gate a GitHub PR

This step needs a host added over SSH, a GitHub repository and a `gh` login. Enroll the repository inside its checkout:

```sh
cd ~/code/myapp
heavy project add -- npm test
git add .ci/factory.json             # and .node-version, if project add wrote it
git commit -m "Add the Heavy gate"
git push
gh auth setup-git
```

Then start the gate in the Heavy checkout:

```sh
python3 gh-tools/pr_gate.py run
```

What `heavy project add` does:

- Reads the repository from `git remote get-url origin` (or accepts `OWNER/REPO`), fetches its numeric ID and default branch via `gh`, and writes the entry to `projects` in `~/.config/compute/system.json`.
- Writes your `gh` login to `pushers` and `gate_publisher` when the file has none, and prints both. It never overwrites an existing list or publisher.
- With `-- CMD`, writes a starter `.ci/factory.json` with that command as the single gate check when the checkout has none. For a Node command, it adds the install step for your lock file (`npm ci` for `package-lock.json`) and writes `.node-version` from `node --version` if no Node version is declared. If the CI engine rejects the generated config, it writes nothing and prints why. Commit the new files: the gate reads `.ci/factory.json` at the tip of the PR's base branch.

`gh auth setup-git` lets Git fetch private repositories using your `gh` login. `pr_gate.py run` checks open PRs every 60 seconds and posts the `ci-cd/gate` status. `pr_gate.py tick --pr N` runs a single pass, and `pr_gate.py status N` shows the recorded status. `systemd/cr-pr-gate.service` is an example service unit for the loop.

The gate works on both public and private repositories. [Security](#security) and [PR gate trust](SECURITY.md#pr-gate-trust) say which PRs it runs.

To enable a post-merge batch with bisect and revert, set `"type": "batch"` and `batch.suites` in `.ci/factory.json`. In v0, run batches manually in the Heavy checkout with `python3 pipeline/cli.py batch --repo ~/code/myapp` (see `batch --help`).

Three environment variables change the gate's defaults: `PR_GATE_HEAVY` (the Heavy executable, default `~/.local/bin/heavy` in the account home), `PR_GATE_GH` (the GitHub CLI, default `gh`), and `PR_GATE_REPO` (the enrolled `owner/repo` of a manual tick, default the repository of the site's `deploy.origin`, else the first enrolled one).

#### Two machines: code on one, run CI on the other

Machine A is where you write code. Machine B is an always-on Mac mini or Linux box.

- **On Machine A**, add Machine B with `heavy host add machineb me@machineb.local`. `heavy <cmd>` then syncs the work tree to Machine B over SSH, runs the command there, and streams the output back.
- **On Machine B**, run both steps above and `heavy project add`, then start `pr_gate.py run`. PR gates then keep running when Machine A sleeps.
- When jobs from Machine A and gates share Machine B, add [`ciq`](#share-the-fleet-between-many-agents-optional-ciq) on Machine B.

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

With this key, Heavy only admits a job on a configured host after the queue grants it a turn. If `ciq` stops, jobs wait and `heavy where` prints `ciq required by local_fallback false` with the reason. Use `ciq/units/ciq.service` (systemd) or `ciq/org.example.ciq.plist` (launchd) to keep the queue running.

## Dashboard

The dashboard shows your hosts, active jobs, and PR status in a browser. Start it in the Heavy checkout, on the machine running the gate:

```sh
python3 dashboard/factory/server.py
```

Open `http://127.0.0.1:43002/`. On a new machine the page says `Empty fleet: Heavy has logged no job on this machine yet (the demos and local-only runs are not logged).` Add `--sample` to the command to see a fleet at once: a recorded sample fleet on the same port, with no live data. Press Ctrl-C to stop.

The page reads your fleet from `~/.config/compute/system.json`. The **Factory** tab displays the live PR gate and merge batch flow shown in the GIF above. Tab 3, **Time river**, plots every finished job on a timeline from `~/.local/share/compute-router/jobs.log`, where `heavy` appends one line per job. `--help` lists `--port` and `--host` to listen elsewhere (`PORT` and `CIF_BIND` also set them).

## What Heavy does not do

- **No build-output cache.** Heavy keeps no build outputs between jobs. The PR gate does reuse a verdict when the same command already ran on the same trees.
- **No split of a batch suite.** A batch suite runs as one job on one host. The `tests` step of the PR gate does split test files, over up to 8 jobs.
- **No PR gate outside GitHub.** The PR gate needs GitHub and `gh`. `heavy <cmd>`, the demos, the dry runs and `pipeline/cli.py batch` work with any Git host.
- **No sandbox.** A job can do anything that its user on the host can do ([Security](#security)).
- **No support promise.** Heavy is v0, and `main` is ahead of the only tag, `v0.1.0` ([changelog](CHANGELOG.md)).

## What it needs

- **Platforms:** Linux and macOS, tested in CI on every PR. Windows through WSL2 and Linux on ARM64 are not in CI. Heavy has nothing to compile. A local-only host needs only `/usr/bin/python3`.
- **macOS:** Heavy checks `/opt/homebrew/bin/rsync` before `/usr/bin/rsync` on the caller, and SSH must find Homebrew rsync on each macOS job host.
- **Node.js projects:** Heavy installs Node.js and npm dependencies on the host only for projects with `.node-version`, `.nvmrc`, `package.json` `engines.node`, or a project config that sets `node`. On a cache miss, the runner downloads Node from `nodejs.org` with `curl`. Set `install.node_cache_only: true` in routing config to require a preloaded runtime instead.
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
- [Pipeline](pipeline/) validates a project config and produces dry plans.
- [Dashboard](dashboard/machines/) shows CPU, memory, network, and disk use.

## Configuration

Fleet configuration lives in `~/.config/compute/` under the passwd home:

- `system.json`: the fleet settings file. `heavy host add` and `heavy project add` populate `hosts`, `projects` (repository, repository ID, branch), `pushers`, and `gate_publisher` (the login that posts `ci-cd/gate`). Larger fleets also configure the primary host (which deploys), plugs, and hosts that receive releases from `deploy.py --hosts` (`deploy: true`). Schema: `config/system.schema.json`. Four-host template: `config/system.example.json`.
- `routing.json` (optional): lanes, admission thresholds, cleanup caps, and provider settings. Any omitted key uses its built-in default (`config/defaults.json`, else the code default). Template: `config/routing.example.json`.
- `site.json` (optional): site-specific values. Without it, Heavy uses the neutral values from `config/site.example.json` alongside the keys in `system.json`.
- `.ci/factory.json`: lives in each repository and defines its gate checks (the pre-merge gate has no separate config file of its own).
- `ciq/deploy.conf`: the repository and branch accepted by the queue deploy script. Template: `ciq/deploy.conf.example`.

### Config lookup order

A routing or site file reads the `system.json` in its own directory.

- **Routing config:** installed `~/.config/compute/routing.json` (or `system.json` there alone), then `COMPUTE_ROUTING_CONFIG`, then `config/routing.json` in the checkout. When an installed file exists, Heavy ignores the environment variable.
- **Site config:** `COMPUTE_SITE_CONFIG`, then `config/site.json` in the checkout, then `~/.config/compute/site.json`.

### Alerts and agent hooks (optional)

- **Alerts:** `router/mini_watch.py` (host down, drive and Docker incidents, stalled watcher) sends each alert through the adapter that `site.json` `notify.adapter` names: `stdout`, `webhook`, `argv`, or your own module. [router/notify.py](router/notify.py) describes each adapter. `routing.json` `mini_alerts.notify` holds adapter settings and `mini_alerts.topic` sets the target. The watcher uses `watcher/notify.mjs`.
- **Agent hooks:** An agent system running jobs plugs in through `site.json` `agent_hooks.module` and `agent_env` (its environment variable names). [router/agent_hooks.py](router/agent_hooks.py) lists the hooks. Without them, the router behaves the same with less context for failed-output cleanup.
- **Gate credentials:** The pre-merge gate uses the `gh` login and Git credentials from `site.json` `paths.gate_home` (default: passwd home). `gate_publisher` in `system.json` must match that login: `deploy.py` and the merge batch count only `ci-cd/gate` statuses posted by that account.

### Caller state and output files

- `~/.cache/heavy/` (under the passwd home, regardless of `$HOME`): probe, gate, and busy caches, copy-in slot locks, and queue markers shared across all `heavy` processes of the user. Created with mode 0700; `heavy` refuses to use it if it is a symlink or owned by another user. Override with `HEAVY_STATE_DIR` (absolute path).
- `~/.local/share/compute-router/`: job log, proof records (`-e` variable names and a digest, never the values), and staging.
- Environment paths outside the work tree (for example `E2E_REPORT_DIR=/abs/path`) are handed to the job as a scratch folder on the host. Heavy copies them back only when the path is under the directory where `heavy` started, the caller's `$TMPDIR` (only when it is a real directory owned by this user with no group or world write access), `~/.local/share/compute-router/output/` (override with `HEAVY_OUTPUT_DIR`), or a folder listed in `sync.env_output_roots` (absolute paths, default none).
- `heavy seed-marker DIR --worktree WT` writes `DIR/.heavy-seed.json`, so that a snapshot folder without `.git` seeds from the Git objects of its source work tree. Any other folder gets a full copy.

### Outside runners (optional)

`heavy` can send a job to an outside runner (a machine it does not own, lent for one job) when every eligible host is at capacity and the queue gives the go-ahead. It does so only through a plug, a service from another project on the same host, and Heavy's config names no plug by default. `heavy` accepts only free offers unless `outside_runners.allow_paid` is true in `site.json`. [router/outside.py](router/outside.py) and [tests/fixtures/outside-cases.json](tests/fixtures/outside-cases.json) are the contract.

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
- **Host.** A machine that Heavy runs jobs on over SSH, listed under `hosts` in `~/.config/compute/system.json`. A **local-only host** is this machine: a command runs here as you, with no SSH and no sandbox.
- **Queue (`ciq`).** An optional service that orders waiting jobs by lane and age.

## Contributing

Bug reports and general fixes are welcome; an agent reviews and merges them. `sh tests/run.sh` runs the test suite with Python 3.10 or later, on sample config. It includes the watcher tests when Node.js 22 or later is installed.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
