<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/logo/heavy-lockup-dark-512.png">
  <source media="(prefers-color-scheme: light)" srcset="assets/logo/heavy-lockup-light-512.png">
  <img src="assets/logo/heavy-lockup-light-512.png" alt="Heavy" width="256" height="80">
</picture>

## CI for machines you already own.

Heavy runs your tests, builds and agent jobs on the least busy machine you own: this one, then more over SSH. No cloud.

![Heavy Factory shows a failed batch, finds the broken merge and reverts it while new PRs land.](assets/demo-bisect-revert.gif)

Heavy finds and reverts a broken merge while new PRs keep landing. [Watch the 10-second demo](assets/demo-bisect-revert.gif)

### Quick start

**Needs only Git, Python 3.10 or later and a POSIX shell.** No SSH, cloud or account.

```sh
git clone https://github.com/pnkfluffy/heavy.git && cd heavy &&
sh examples/demo/run.sh
sh examples/demo/batch.sh
```

**1 min:** `run.sh` prints `gate passed`, `batch.sh` prints `batch passed`. **2 min:** [gate your own repo](#your-own-repo-2-minutes), no setup. **5 min:** [add a machine](#add-machines-5-minutes).

**Try the dashboard with a recorded fleet:** `python3 dashboard/factory/server.py --sample`, then open `http://127.0.0.1:43002/`.

### Your own repo (2 minutes)

Run line 1 once in the Heavy checkout. It creates a link in `~/.local/bin` to `bin/heavy`, a Python launcher that runs `router/heavy.py` from this checkout. It leaves your shell startup files alone. If the link name is already in use, inspect it with `ls -l ~/.local/bin/heavy` before you continue. If a new shell does not find `heavy`, run `~/.local/bin/heavy`.

```sh
mkdir -p ~/.local/bin && ln -s "$PWD/bin/heavy" ~/.local/bin/heavy && export PATH="$HOME/.local/bin:$PATH"
cd ~/code/myapp && heavy make test   # runs here, now
cd ~/code/myapp && heavy project add -- make test && heavy gate   # writes .ci/factory.json, runs it
```

With no host added, `heavy <cmd>` runs here directly as your user, the same as typing the command yourself ([details](#before-you-add-a-machine)).

**Status: v0, no support promise.** Config and interfaces can change. The router uses the Python standard library and a POSIX shell. Apache-2.0, so change any part of it. Fixes are welcome, and `sh tests/run.sh` runs the suite.

### Uninstall the local setup

Run `ls -l ~/.local/bin/heavy`. If it points to this checkout, run `unlink ~/.local/bin/heavy`. Keep any work you need before you remove the clone. This leaves project files and any fleet settings in place.

## What Heavy does

```text
laptop$ heavy npm test
  |-- SSH probe -->  mini-1   CPU 71% busy
  '-- SSH probe -->  mini-2   CPU 12% busy   <- rsync, run, stream back
```

- **Runs each job on your least busy machine.** `heavy npm test` picks a host from live CPU, memory and disk, syncs the work tree to it, and streams the output back.
- **Runs jobs in parallel; caching and sharding stay yours.** The PR gate checks open PRs together and splits its tests over up to 8 jobs. Heavy caches no build output and sets no shard index: one `heavy` call per shard is one job ([scale notes](#scale-notes)).
- **Gates PRs fast, then finds and reverts a bad merge.** A short gate checks the PR and posts `ci-cd/gate`; you merge it. The post-merge batch runs the long suites, bisects a red one and reverts the culprit.
- **Runs any command, with any Git host.** `heavy cargo test`, `heavy pytest` and `heavy gate` work on GitLab too. The PR gate needs GitHub.
- **Says what runs as whom.** A job runs as the SSH user you name and can do what that user can. Heavy adds no sandbox, uses your own keys, and never accepts a host key ([what runs where](#security)).
- **Adds no per-minute charge.** GitHub lists hosted runners at $0.006 per minute for Linux 2-core and $0.062 for macOS ([pricing](https://docs.github.com/en/billing/reference/actions-runner-pricing), December 2026). One machine running one job at a time for 30 days gives 43,200 minutes: $259 of Linux 2-core or $2,678 of macOS minutes ([worked example](#cost)).
- **Why not self-hosted GitHub runners?** Keep them if you only need Actions workflows: Heavy runs no workflow file. Heavy runs any command on your work tree as it is, uncommitted changes included, needs no runner service on a host (plain SSH), and bisects and reverts a bad merge.

## Add machines (5 minutes)

A fleet of two is this machine and one more over SSH, as in the sketch above. Heavy probes both and runs each job on the host with the most idle cores and enough free memory and disk.

```sh
heavy host add                              # this machine, host "local"
heavy host add mini me@mini.local           # the second machine, over SSH
cd ~/code/myapp && heavy where make test    # names the pick, runs nothing
cd ~/code/myapp && heavy make test          # runs there, streams the output back
```

`heavy host add mini me@mini.local` prints:

```text
added host mini to ~/.config/compute/system.json: {"ssh": "me@mini.local", "os": "darwin"}
next: `heavy where <cmd>` shows the host that heavy picks; `heavy <cmd>` runs the command there
```

With both hosts, `heavy where make test` ends with:

```text
busy%: local 71, mini 12, caller-copy 1
mini (compute class, heavy kind, 2 cpus: measured idle 7.00 cores)
```

`busy%` is the largest of CPU use, memory use and load. `caller-copy` is a job copy on this machine, without SSH. The last line is the pick.

The second machine runs Linux or macOS and needs an SSH server, Git, rsync 3.1 or later and `/usr/bin/python3`, and `ssh` to it must work with no prompt. Any name or IPv4 address that SSH reaches works: a `.local` name, or a VPN name such as a Tailscale name.

### Scale notes

- **Caches.** Heavy keeps no cache of build outputs and moves none between hosts. Per host it keeps Git mirrors and, for a Node.js project, `node_modules` per lock file. A cache that your build keeps in the SSH user's home stays there; Heavy trims only the npm, pnpm and Playwright caches, when a host is short of disk. Keep a cache outside the work tree, because a job can get a fresh copy of the tree. The PR gate reuses a verdict for the same command on the same trees.
- **Shards.** Heavy sets no shard index: run one `heavy` call per shard, and each call is one job. The PR gate splits only `test_*.py`, `*.test.js` and `*.test.mjs` files, over up to 8 jobs. A batch suite is one job.
- **Secrets.** On a job host, a job gets only the variables that you name with `-e` or with `env_passthrough` in `routing.json`. Heavy writes no `-e` value to a file on the host; the value is in the environment of the job's processes while it runs ([details](SECURITY.md#-e-values-on-job-hosts)). With no host added, the command runs here with your whole environment.

<a id="3-add-your-own-machine-5-minutes"></a>
<a id="3-add-this-machine-2-minutes"></a>
<a id="4-add-another-machine-and-gate-prs-5-minutes"></a>

**The second machine.** Turn on Remote Login (macOS: System Settings > General > Sharing) or `sudo apt install openssh-server` (Ubuntu), and add your public key to its `~/.ssh/authorized_keys`. `~/.ssh/config` must exist here, even empty.

**This machine.** `heavy host add` alone checks this machine over SSH at `localhost`. If a check fails and no Heavy config exists, this machine becomes a **local-only host** (exit 0), where `heavy <cmd>` runs directly as your user, with no SSH; with a config, it exits 1. Run it again to list each failed check. The first host added over SSH ends local-only mode and keeps this machine in the fleet as host `local` (`"local": true` in `system.json`): Heavy runs each job here with no SSH, or on the other host, by load. Set `"enabled": false` in that row to stop jobs here.

`heavy host add` makes one `ssh -o BatchMode=yes` call. For a named host, it prints a `fix:` line for each failed check and writes nothing. `--replace` changes the address of a name. Heavy syncs the work tree into `~/compute-router.noindex` on the picked host and copies back the results you request.

### Gate a GitHub PR

The PR gate needs a host added over SSH, a GitHub repository and a `gh` login.

```sh
cd ~/code/myapp
heavy project add -- npm test
git add .ci/factory.json             # and .node-version, if project add wrote it
git commit -m "Add the Heavy gate"
git push
gh auth setup-git
```

`heavy project add` reads the repository from `origin` (or takes `OWNER/REPO`), gets its ID and default branch from `gh`, and writes them to `projects` in `~/.config/compute/system.json`, with your `gh` login as `pushers` and `gate_publisher` if none is set. With `-- CMD`, it writes a starter `.ci/factory.json` if none exists, plus the lock-file install step and a `.node-version` for a Node command. Commit them: the gate reads `.ci/factory.json` from the PR's base branch.

Then start the gate in the Heavy checkout with `python3 gh-tools/pr_gate.py run`. It looks at GitHub every 2 seconds, with requests that use no quota when nothing changed, and posts the `ci-cd/gate` status. `pr_gate.py tick --pr N` makes one pass, and `pr_gate.py status N` shows the recorded status. `gh auth setup-git` lets Git fetch private repositories. `systemd/cr-pr-gate.service` is an example unit for the loop. The gate runs a PR only under the rules of [PR gate trust](SECURITY.md#pr-gate-trust). In v0, you start a post-merge batch by hand there, with `python3 pipeline/cli.py batch --repo ~/code/myapp`. `PR_GATE_HEAVY` (default `~/.local/bin/heavy`), `PR_GATE_GH` and `PR_GATE_REPO` override the `heavy` and `gh` paths and the repository of a manual tick.

For optional `repo.autoMerge` checks, set `PR_GATE_RECEIPT` to the absolute path of your Python approval script before starting the gate service. Without it, the gate runs checks but cannot mark a PR ready to land. The service never merges a PR.

### PR status codes

The `ci-cd/gate` status on GitHub includes a reason code when there is room.

- `HV-101` Setup failed.
- `HV-102` No host was available.
- `HV-103` Heavy had an internal error.
- `HV-201` A check failed.
- `HV-211` A check timed out.

### Two devices: code on one, run CI on the other

On A, where you write code, `heavy host add deviceb me@deviceb.local` sends your jobs to B. On B, always on, link `heavy` and run `heavy host add`, `heavy project add` and `pr_gate.py run`, so PR gates run while A sleeps. When both send jobs to B, add [`ciq`](#share-the-fleet-between-many-agents-optional-ciq) there.

### Share the fleet between many agents (optional `ciq`)

Add the queue when several callers or coding agents share the hosts. `ciq` gives each waiting job a turn by lane and age. Run it on one controller host, in the Heavy checkout:

```sh
mkdir -p ~/.local/share/ciq && ln -sfn "$PWD/ciq" ~/.local/share/ciq/current
python3 ~/.local/share/ciq/current/ciq.py mode order
python3 ~/.local/share/ciq/current/ciq.py serve &
sleep 2 && python3 ~/.local/share/ciq/current/ciq.py status
```

The queue listens on a local Unix socket. If you also submit jobs from A, link the `ciq` client on A as in the first command above. Forward the socket on A to the controller's `~/.local/share/ciq/ciq.sock` over SSH. Check `ciq.py status` on each caller before you disable local fallback. Otherwise jobs can wait for a queue they cannot reach.

Then write `~/.config/compute/routing.json` with one key:

```json
{"version": 1, "local_fallback": false}
```

Other keys keep their defaults, and the never-sync lists stay active. With this key, Heavy starts a job only after the queue grants it a turn. If the socket file of `ciq` is lost, the queue makes it again within seconds. If `ciq` stops, jobs wait and print `the queue does not answer since ...`, and `heavy where` prints `ciq required by local_fallback false`. `ciq/units/ciq.service` (systemd) and `ciq/org.example.ciq.plist` (launchd) keep the queue running.

## Before you add a machine

A `make test` that prints `toy tests ok` gives:

```text
$ heavy make test
[heavy] no host added: `heavy <cmd>` runs here directly as your user, with no SSH; `heavy host add` sets up hosts and ends this notice
toy tests ok
$ heavy gate
[1/1] test: make test
toy tests ok
[1/1] test: passed in 0.0 s
gate green: 1 check passed in 0.0 s
```

- **`heavy <cmd>`** needs no host, SSH, GitHub or config file, and exits with the command's code. The `[heavy]` line goes to stderr, and `-q` leaves it out. With a fleet, `-v` adds the placement notes. Once you add a host, the same line runs on your least busy machine. When Heavy itself fails, for example no host answers or its runner fails on the host, it says `not your tests` and exits 98.
- **`heavy project add -- <cmd>`** needs a Git repository. It writes `.ci/factory.json`, a gate with that command as its one check, and keeps a file that exists.
- **`heavy gate`** runs every check of `gate.checks` in the work tree as it is. It exits 0 for `gate green`, 1 for `gate red`, and 2 if no check ran. The output above leaves out a header line and 2 next-step lines.

### Wire your own repo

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

For a post-merge batch, set `"type": "batch"` and add `batch.suites`, as in [examples/demo/.ci/factory.json](examples/demo/.ci/factory.json). The [config schema](pipeline/engine/schema/factory.v2.schema.json) describes every key.

## Dashboard

The web dashboard shows your hosts, running jobs and PR status. In the Heavy checkout, `python3 dashboard/factory/server.py` serves it on `http://127.0.0.1:43002/`. On a new machine, the page shows an empty fleet and names `--sample` and `heavy host add`. `--sample` shows a recorded fleet and reads no state of this machine.

If you already have the dashboard open, stop that server with Ctrl-C before you start the sample on the same port. Refresh the page. For live data, **Factory** needs the queue and **Machines** uses `dashboard/machines/stats.py` on port 3001. **Time river** can read the job log alone.

This line starts the server, prints `200`, and stops it:

```sh
python3 dashboard/factory/server.py --sample & sleep 4; python3 -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:43002/').status)"; kill $!
```

`--port PORT` (or `PORT`) and `--host ADDR` (or `CIF_BIND`) listen elsewhere. The **Factory** tab shows the flow of the GIF above. The **Time river** tab plots every finished job from `~/.local/share/compute-router/jobs.log`, with its outcome, its queue wait and a drawer of details.

### Gate tab

Open [Gate](http://127.0.0.1:43002/#gate) to see running PR checks. Select a project and a time range to see its recorded pass rate, retries and time to a verdict. Without `ciq`, Gate looks for running checks in local records. The live Factory view still needs `ciq`.

## What Heavy does not do

- **No build-output cache.** Heavy shares no build outputs between jobs and is no remote cache for Bazel or Nx.
- **No split of a batch suite.** A batch suite runs as one job on one host.
- **No PR gate outside GitHub.** The PR gate and its enrollment need GitHub and `gh`.
- **No sandbox, no Windows hosts.** A job can do what its user can, on a Linux or macOS host ([Security](#security)).
- **No support promise.** Heavy is v0, and `main` is ahead of the only tag, `v0.1.0` ([changelog](CHANGELOG.md)).

## Cost

Heavy has no paid tier and no charge per job or minute. You pay for the machines: hardware, power, and your time. It uses a paid [outside runner](#outside-runners-optional) only if you allow it.

To compare with a GitHub Actions bill, divide the bill by the price per minute to get minutes, then divide by 43,200 (the minutes in 30 days). That is the number of job slots, one job at a time on one machine, that must be busy all month. For $8,000 a month at the [list prices](#what-heavy-does):

| Runner | Price per minute | Minutes | Slots busy all month |
|---|---|---|---|
| Linux 2-core | $0.006 | 1,333,333 | 30.9 |
| macOS | $0.062 | 129,032 | 3.0 |

This assumes a job takes as long on your machine as on a GitHub runner. Time one of your jobs to check.

## Tests

`sh tests/run.sh` runs the suite with Python 3.10 or later. With Node.js 22 or later it also runs the watcher tests. Test files run in parallel, up to one per CPU with a maximum of eight.

## What it needs

- **Platforms:** Linux and macOS. CI runs PRs into `main` on Ubuntu and macOS. Windows through WSL2 is not in CI.
- **Caller and job hosts:** what [Add machines](#add-machines-5-minutes) lists, and Git 2.40 or later on the caller. With no host, or on a local-only host, `heavy <cmd>` needs only `/usr/bin/python3`.
- **macOS:** Install Homebrew rsync. The caller checks `/opt/homebrew/bin/rsync` before `/usr/bin/rsync`, and SSH must find Homebrew rsync on each macOS job host.
- **Node.js projects:** For a project with `.node-version`, `.nvmrc`, `package.json` `engines.node`, or a `node` config key, Heavy installs Node and the npm dependencies on the host. On a cache miss, it downloads Node from `nodejs.org` with `curl`, unless `install.node_cache_only` is true.
- **Shell-only projects:** Only need SSH and the job's own commands. The queue, dashboards and adapters are optional ([tests/test_core_boundary.py](tests/test_core_boundary.py) checks this).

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

[Router](router/) probes hosts, picks one, and streams the output of the remote runner. [Queue](ciq/) tracks waiting jobs, lane order, and host holds. [Pipeline](pipeline/) validates a project config and makes dry plans. The [Machines dashboard](dashboard/machines/) shows CPU, memory, network, and disk use.

## Configuration

Fleet configuration lives in `~/.config/compute/` under the passwd home. Set `HEAVY_HOME` to an absolute
directory to use a separate home for Heavy and CIQ configuration and state.
If the account's own `~/.config/compute/site.json` names `agent_env.worker_id`, Heavy treats the account as
managed. It ignores `HEAVY_HOME` and routes `heavy gate` through fleet placement for every caller.

- `system.json`: the fleet settings. `heavy host add` and `heavy project add` fill `hosts`, `projects`, `pushers` and `gate_publisher`. Larger fleets also set the primary host, plugs, and release hosts (`deploy: true`). Schema: `config/system.schema.json`. Four-host template: `config/system.example.json`.
- `routing.json` (optional): lanes, admission thresholds, cleanup caps, and provider settings. An omitted key uses its default (`config/defaults.json`, else the code default). Template: `config/routing.example.json`.
- `site.json` (optional): site-specific values. Without it, Heavy uses the neutral values of `config/site.example.json` with the keys of `system.json`.
- `.ci/factory.json`: lives in each repository and defines its gate checks.
- `ciq/deploy.conf`: the repository and branch accepted by the queue deploy script. Template: `ciq/deploy.conf.example`.

### Config lookup order

A routing or site file reads the `system.json` in its own directory.

- **Routing config:** installed `~/.config/compute/routing.json` (or `system.json` there alone), then `COMPUTE_ROUTING_CONFIG`, then `config/routing.json` in the checkout. When an installed file exists, Heavy ignores the environment variable.
- **Site config:** `COMPUTE_SITE_CONFIG`, then `config/site.json` in the checkout, then `~/.config/compute/site.json`.

### Alerts and agent hooks (optional)

- **Alerts:** `router/mini_watch.py` reports a host down, drive and Docker incidents, and a stalled watcher through `router/notify.py`. `site.json` `notify.adapter` picks `stdout`, `webhook` (with `url`), `argv` (a command template of `{channel}`, `{target}` and `{text}`), or your own module with `send()` and `check_target()`. `routing.json` `mini_alerts` holds its settings and target.
- **Agent hooks:** An agent system running jobs plugs in through `site.json` `agent_hooks.module` (`router/agent_hooks.py`) and `agent_env` (its environment variable names). Without them, the router has less context for failed-output cleanup.
- **Gate credentials:** The pre-merge gate uses the `gh` login and Git credentials from `site.json` `paths.gate_home` (default: passwd home). `gate_publisher` in `system.json` must match that login: `deploy.py` and the merge batch count only `ci-cd/gate` statuses posted by that account.

### Caller state and output files

- `~/.cache/heavy/` (under the passwd home, mode 0700): probe, gate and busy caches, slot locks, and queue markers. `heavy` refuses it if it is a symlink or another user's folder. `HEAVY_STATE_DIR` overrides it.
- `~/.local/share/compute-router/`: job log, proof records ([Security](#security)), and staging.
- An environment path outside the work tree (such as `E2E_REPORT_DIR=/abs/path`) becomes a scratch folder on the host. Heavy copies it back only if it is under the start directory, your private `$TMPDIR`, `~/.local/share/compute-router/output/` (or `HEAVY_OUTPUT_DIR`), or a `sync.env_output_roots` folder.
- A snapshot folder without `.git` can seed from its source work tree's Git objects: `heavy seed-marker DIR --worktree WT [--commit SHA]` writes `DIR/.heavy-seed.json`. Any folder without its own marker gets a full copy.

### Outside runners (optional)

`heavy` can send a job to an outside runner, a machine lent for one job, when every eligible host is full and the queue agrees. It reaches one only through a plug, another project's service on a local Unix socket ([router/outside.py](router/outside.py), [contract cases](tests/fixtures/outside-cases.json)). By default no plug is named, so jobs run on your own hosts only. `heavy` accepts only free offers unless the fleet allows paid jobs. Check `outside_runners.allow_paid` in `site.json` and the enabled plugs in `system.json`. A plug with `paid: true` can allow paid jobs and needs a `max_running` limit.

## Security

`heavy` runs the commands its caller gives it on your hosts. Read [SECURITY.md](SECURITY.md) before giving anyone access. What runs where:

- **As whom.** A job runs on one of your hosts as the SSH login user of that host. It can do anything that user can.
- **Over what.** Heavy reaches every host, `localhost` too, with the system `ssh` client, your own keys and your `~/.ssh/config`, and never answers a prompt. Files travel by rsync over SSH.
- **Host keys.** Heavy never accepts a host key for you. An unknown key fails `heavy host add` with a `fix:` line.
- **No sandbox.** Heavy does not isolate a job in a container or a namespace. On Linux it puts the job in a systemd user scope, only to stop it cleanly.
- **No host, or a local-only host.** `heavy <cmd>` runs here directly as your user, with no SSH, the same as `heavy --local <cmd>`. It opens no port and writes nothing under `~/.ssh`.
- **PR gate.** The gate runs a PR head only when the repository's GitHub ID equals the pinned `repo_id`, the base and head are in that repository (no forks), the author is in `pushers`, and a `pushers` account pushed the head.
- **Secrets.** Proof records keep the names of `-e` variables and a digest, never the values. Heavy excludes untracked files that match the [built-in credential list](SECURITY.md#files-that-never-sync).
- **Listeners.** The queue listens only on a Unix socket. The dashboard binds to `127.0.0.1` by default and has no authentication.

## Terms

- **CI.** Running a project's checks on each change: in Heavy, the gate before a merge and the batch after it.
- **Gate (PR gate).** The short check on each eligible pull request before it merges. It posts the `ci-cd/gate` status. `heavy gate` runs its checks on this machine.
- **Batch (post-merge batch).** The long suites, run on the branch tip for every landing since the last green commit.
- **Bisect.** The search through those landings for the one that turned a test red.
- **Revert.** A commit that undoes that landing. It lands only if every batch suite passes on it.
- **Host.** A machine that Heavy runs jobs on over SSH, listed under `hosts` in `~/.config/compute/system.json`. A **local host** (`"local": true`) is this machine in that list, used without SSH. A **local-only host** is this machine with no `system.json`.
- **Queue (`ciq`).** An optional service that orders waiting jobs by lane and age.

## Contributing

Bug reports and general fixes are welcome; an agent reviews and merges them. Run the [tests](#tests) first.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
