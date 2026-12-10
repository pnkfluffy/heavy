<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/logo/heavy-lockup-dark-512.png">
  <source media="(prefers-color-scheme: light)" srcset="assets/logo/heavy-lockup-light-512.png">
  <img src="assets/logo/heavy-lockup-light-512.png" alt="Heavy" width="256" height="80">
</picture>

## CI for machines you already own.

Heavy runs your tests, builds and agent jobs on machines you own, two at home or a team's rack, over SSH. No cloud needed.

### Quick start

**Needs only Git, Python 3.10 or later and a POSIX shell.** No SSH, cloud or account.

```sh
git clone https://github.com/pnkfluffy/heavy.git && cd heavy && sh examples/demo/run.sh
sh examples/demo/batch.sh
sh examples/demo/fleet.sh
```

**1 min:** `sh examples/demo/run.sh` prints `gate passed`. **2 min:** [run and gate your own repo](#your-own-repo-2-minutes), no setup. **5 min:** [add a second machine](#add-machines-5-minutes).

<img src="https://github.com/pnkfluffy/heavy/releases/download/media/demo-bisect-revert.gif" height="360" alt="The Heavy dashboard: a broken merge is caught, bisected and reverted">

*A broken merge caught in the post-merge batch, bisected automatically, and reverted while new PRs keep landing.*

### Your own repo (2 minutes)

Run line 1 in the Heavy checkout, where the demos ran. It links `heavy` into `~/.local/bin`. When that folder is not on your `PATH`, it adds it to your shell's start file and prints one `export` line: run that line in this shell too.

```sh
./bin/heavy install
cd ~/code/myapp && heavy make test                                # runs here, now
cd ~/code/myapp && heavy project add -- make test && heavy gate   # writes .ci/factory.json, runs it
cd ~/code/myapp && heavy gate --pr-preview                        # the PR gate, previewed here; posts nothing
```

With no host added, `heavy <cmd>` runs here directly as your user, the same as typing the command yourself. The first run says so once, on stderr ([details](#before-you-add-a-machine)).

**That dashboard:** `python3 dashboard/factory/server.py --sample`, then open `http://127.0.0.1:43002/`.

**Status: v0, no support promise.** I built Heavy for my own machines. Config and interfaces can change. Every PR runs 2,144 Python tests on x86_64 Ubuntu and on arm64 macOS. The suite also passes on ARM64 Linux (aarch64, as on a Raspberry Pi 5): Heavy is Python standard library and POSIX `sh`, with nothing to compile. Apache-2.0, so change any part of it. Fixes are welcome, and `sh tests/run.sh` runs the suite.

## What Heavy does

```text
laptop$ heavy npm test
  |-- SSH probe -->  mini-1   CPU 71% busy
  '-- SSH probe -->  mini-2   CPU 12% busy   <- rsync, run, stream back
```

- **Runs each job on your least busy machine.** `heavy npm test` picks a host from live CPU, memory and disk, syncs the work tree to it, and streams the output back.
- **Runs jobs in parallel across hosts.** The PR gate checks open PRs together, splits its tests over up to 8 jobs, and reuses a verdict for the same command on the same trees.
- **Gates PRs fast, then finds and reverts a bad merge.** A short gate lands the PR. The post-merge batch runs the long suites, bisects a red one and reverts the culprit.
- **Runs any command, with any Git host.** `heavy cargo test`, `heavy pytest` and `heavy gate` work on GitLab too. The PR gate needs GitHub.
- **Says what runs as whom.** A job runs as the SSH user you name and can do what that user can. Heavy adds no sandbox, uses your own keys, and never accepts a host key ([what runs where](#security)).
- **Adds no per-minute charge.** GitHub lists hosted runners at $0.006 per minute for Linux 2-core and $0.062 for macOS ([pricing](https://docs.github.com/en/billing/reference/actions-runner-pricing), December 2026). One machine running one job at a time for 30 days gives 43,200 minutes: $259 of Linux 2-core or $2,678 of macOS minutes ([worked example](#cost)).

## Before you add a machine

A `make test` that prints `toy tests ok` gives:

```text
$ heavy make test
[heavy] no host added: `heavy <cmd>` runs here directly as your user, with no SSH. `heavy host add` adds machines. This notice shows once.
toy tests ok
$ heavy gate
[1/1] test: make test
toy tests ok
[1/1] test: passed in 0.0 s
gate green: 1 check passed in 0.0 s
```

- **`heavy <cmd>`** needs no host, SSH, GitHub or config file, and exits with the command's code. The `[heavy]` line goes to stderr, and `-q` leaves it out. Later runs print only what the command prints, and `heavy status` and `heavy where` still say where a command runs. Until you add a host, Heavy adds nothing to the command. After that, the same line runs on your least busy machine.
- **`heavy project add -- <cmd>`** needs a Git repository. It writes `.ci/factory.json`, a gate with that command as its one check, and keeps a file that exists.
- **`heavy gate`** runs every check of `gate.checks` in the work tree as it is. It exits 0 for `gate green` and 1 for `gate red`. The lines above leave out its header line and the 2 lines after `gate green` that name the next step. `heavy gate --pr-preview` previews the PR gate, as below. `heavy gate --help` has the rest.

### Preview the PR gate with no GitHub

`heavy gate --pr-preview` previews the PR gate for a pull request of your branch, with no GitHub, token or SSH host, and posts nothing. It merges `HEAD` into the base branch (`--base REF`, default `origin/HEAD`, else `main`, else `master`) in a clean copy, picks the checks with the PR gate's own code, and runs them here. Here `main` has 3 checks, and the branch adds `web/app.js`:

```text
$ heavy gate --pr-preview
PR gate preview: a pull request of HEAD into main, checked on this machine with no GitHub and no SSH host; nothing is posted
merge: HEAD (f111a460b3c3) into main (f1979188bf7b) in a clean copy: no conflict
gate: 3 checks of .ci/factory.json at main, as the PR gate reads it
diff of the merge: 1 file; the PR gate's selection runs 2 of 3 checks
run test: its `when` is always
skip docs: no file of the diff matches its `when`
run web: web/app.js matches its `when`
[1/2] test: make test
toy tests ok
[1/2] test: passed in 0.0 s
[2/2] web: sh -c 'test -f web/app.js'
[2/2] web: passed in 0.0 s
gate green: 2 checks passed in 0.0 s
would post: ci-cd/gate success on f111a460b3c3: "PR N: test pass, web pass. Skipped docs (not run for this diff)"
next: the PR gate itself runs on a host added over SSH and needs a GitHub repository and `gh`: `heavy host add`, then `heavy project add` in this checkout
```

The PR gate reads `.ci/factory.json` at the base branch. When the base has none yet, as after the 4 lines of [Your own repo](#your-own-repo-2-minutes), or has one that the PR gate refuses, the PR gate posts nothing for the pull request. The preview still runs the checks, from the file in `HEAD` or else in your work tree, and says so: `would post: nothing yet: ...`, then the status that this result would post once the file is on the base. A check whose `needs` names another operating system is named and left out. As in the PR gate, a check runs again after its first failure and after its first timeout.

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

<a id="3-add-your-own-machine-5-minutes"></a>
<a id="3-add-this-machine-2-minutes"></a>
<a id="4-add-another-machine-and-gate-prs-5-minutes"></a>

## Add machines (5 minutes)

A fleet of two is this machine and one more over SSH. Heavy probes both and runs each job on the host with the most idle CPU cores and enough free memory and disk.

`sh examples/demo/fleet.sh` is the offline dry run of this path, with 2 hosts on this machine. Heavy's real `heavy where` placement code runs, and only what Heavy's probe reports for the 2 hosts (cores, load, memory, disk) is simulated.

```text
laptop$ heavy make test
  |-- SSH probe -->  local   CPU 71% busy
  '-- SSH probe -->  mini    CPU 12% busy   <- rsync, run, stream back
```

```sh
heavy host add                              # this machine, host "local"
heavy host add mini me@mini.local           # the second machine
cd ~/code/myapp && heavy where make test    # names the pick, runs nothing
cd ~/code/myapp && heavy make test          # runs there, streams the output back
```

Any address that SSH reaches works: a `.local` name on the LAN, an IP address, or a VPN or tailnet name. The other machine needs an SSH server, Git, rsync 3.1 or later and `/usr/bin/python3`, and SSH to it must work with no prompt. Turn on its SSH server with System Settings > General > Sharing > Remote Login on macOS, or `sudo apt install openssh-server` on Ubuntu, and add your public key to its `~/.ssh/authorized_keys`. `~/.ssh/config` must exist here; an empty file is fine.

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

**This machine.** `heavy host add` alone checks this machine over SSH at `localhost`. If a check fails on a machine with no Heavy config, it exits 0 and this machine becomes a **local-only host**, where `heavy <cmd>` runs directly as your user, with no SSH. With a config, it exits 1. Run `heavy host add` again to list each failed check. Any host added over SSH ends local-only mode.

`heavy host add` makes one `ssh -o BatchMode=yes` call. For a named host, it prints a `fix:` line for each failed check and writes nothing. `--replace` changes the address of a name, and `--offers browser` marks a host for browser jobs. Heavy syncs the work tree into `~/compute-router.noindex` on the picked host and copies back the results you request.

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

`heavy project add` reads the repository from `git remote get-url origin` (or takes `OWNER/REPO`) and its numeric ID and default branch from `gh`, and writes them to `projects` in `~/.config/compute/system.json`. It writes your `gh` login to `pushers` and `gate_publisher` when the file has none. With `-- CMD`, it writes a starter `.ci/factory.json` when the checkout has none, and for a Node command the install step of your lock file and a `.node-version`. Commit the new files: the gate reads `.ci/factory.json` at the tip of the PR's base branch.

Then start the gate in the Heavy checkout with `python3 gh-tools/pr_gate.py run`. It checks open PRs every 60 seconds and posts the `ci-cd/gate` status. `pr_gate.py tick --pr N` makes one pass, and `pr_gate.py status N` shows the recorded status. `gh auth setup-git` lets Git fetch private repositories with your `gh` login. `systemd/cr-pr-gate.service` is an example unit for the loop. The gate runs a PR only under the rules of [PR gate trust](SECURITY.md#pr-gate-trust). In v0, you start a post-merge batch by hand there, with `python3 pipeline/cli.py batch --repo ~/code/myapp`.

`PR_GATE_HEAVY` and `PR_GATE_GH` name the `heavy` and `gh` executables (default `~/.local/bin/heavy` and `gh`), and `PR_GATE_REPO` the enrolled `owner/repo` of a manual tick.

### Two devices: code on one, run CI on the other

On A, where you write code, `heavy host add deviceb me@deviceb.local` sends your jobs to B. On B, always on, link `heavy` and run `heavy host add`, `heavy project add` and `pr_gate.py run`, so PR gates run while A sleeps. When both send jobs to B, add [`ciq`](#share-the-fleet-between-many-agents-optional-ciq) there.

### Share the fleet between many agents (optional `ciq`)

Add the queue when more than one caller or coding agent sends jobs to the same hosts. `ciq` gives each waiting job a turn by lane and age. Run it on one controller host, in the Heavy checkout:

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

Every other key keeps its default, and the never-sync lists stay active. With this key, Heavy admits a job on a host only after the queue grants it a turn. If `ciq` stops, jobs wait, and `heavy where` prints `ciq required by local_fallback false`. `ciq/units/ciq.service` (systemd) and `ciq/org.example.ciq.plist` (launchd) keep the queue running.

## Dashboard

The web dashboard shows your hosts, running jobs and PR status in a browser. In the Heavy checkout, `python3 dashboard/factory/server.py` serves it on `http://127.0.0.1:43002/`. On a new machine, the page shows an empty fleet with no hosts, and names `--sample` and `heavy host add`. With `--sample`, it shows a recorded sample fleet with jobs at each station, and reads no state of this machine.

This line starts the server, prints `200`, and stops it:

```sh
python3 dashboard/factory/server.py --sample & sleep 4; python3 -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:43002/').status)"; kill $!
```

`--port PORT` (default `43002`, or the `PORT` variable) and `--host ADDR` (default `127.0.0.1`, or `CIF_BIND`) listen elsewhere. The **Factory** tab shows the flow of the GIF above. The **Time river** tab plots every finished job from `~/.local/share/compute-router/jobs.log`.

## What Heavy does not do

- **No build-output cache.** Heavy shares no build outputs between jobs and is no remote cache for Bazel or Nx. The PR gate reuses a verdict only for the same command on the same trees.
- **No split of a batch suite.** The PR gate splits its tests over up to 8 jobs. A batch suite is one job on one host.
- **No PR gate outside GitHub.** The PR gate and its enrollment need GitHub and `gh`.
- **No sandbox, no Windows hosts.** A job can do what its user can, on a Linux or macOS host ([Security](#security)).
- **No support promise.** Heavy is v0, and `main` is ahead of the only tag, `v0.1.0` ([changelog](CHANGELOG.md)).

## Cost

Heavy is Apache-2.0, has no paid tier, and adds no charge per job or per minute. You pay for the machines: the hardware, the power, and your time to run them. `heavy` takes a paid offer of an [outside runner](#outside-runners-optional) only when `outside_runners.allow_paid` is true.

To compare with a GitHub Actions bill, divide the bill by the price per minute to get minutes. Divide the minutes by 43,200, the minutes in 30 days, to get the job slots that must be busy all month. A slot is one job at a time on one machine. For a bill of $8,000 a month at the [list prices](#what-heavy-does):

| Runner | Price per minute | Minutes | Slots busy all month |
|---|---|---|---|
| Linux 2-core | $0.006 | 1,333,333 | 30.9 |
| macOS | $0.062 | 129,032 | 3.0 |

This assumes a job takes as long on your machine as on a GitHub runner. Time one of your jobs to check.

## Tests

`sh tests/run.sh` runs the suite with Python 3.10 or later. CI runs it on every PR, in about 6 minutes on the Ubuntu runner and 12 on the macOS runner. With Node.js 22 or later it also runs the watcher tests.

## What it needs

- **Platforms:** Linux and macOS. CI runs every PR on x86_64 Ubuntu and on arm64 macOS. The same suite passes on ARM64 Ubuntu, on GitHub's `ubuntu-24.04-arm` runner (checked in December 2026); that runner is not in the per-PR matrix. Windows through WSL2 is not in CI.
- **Caller and job hosts:** what [Add machines](#add-machines-5-minutes) lists, and Git 2.40 or later on the caller. With no host, or on a local-only host, `heavy <cmd>` needs only `/usr/bin/python3`.
- **macOS:** Install Homebrew rsync. The caller checks `/opt/homebrew/bin/rsync` before `/usr/bin/rsync`, and SSH must find Homebrew rsync on each macOS job host.
- **Node.js projects:** Heavy installs Node and npm dependencies on the host for projects with `.node-version`, `.nvmrc`, `package.json` `engines.node`, or a project config that sets `node`. On a cache miss, the runner downloads Node from `nodejs.org` with `curl`, unless routing config sets `install.node_cache_only: true`.
- **Shell-only projects:** Only need SSH and the job's own commands. The queue, dashboards, provider adapters, and notifier adapters are optional ([tests/test_core_boundary.py](tests/test_core_boundary.py) checks this boundary).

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

Fleet configuration lives in `~/.config/compute/` under the passwd home:

- `system.json`: the fleet settings. `heavy host add` and `heavy project add` fill `hosts`, `projects`, `pushers` and `gate_publisher`. Larger fleets also set the primary host (which deploys), plugs, and the release hosts of `deploy.py --hosts` (`deploy: true`). Schema: `config/system.schema.json`. Four-host template: `config/system.example.json`.
- `routing.json` (optional): lanes, admission thresholds, cleanup caps, and provider settings. An omitted key uses its default (`config/defaults.json`, else the code default). Template: `config/routing.example.json`.
- `site.json` (optional): site-specific values. Without it, Heavy uses the neutral values of `config/site.example.json` with the keys of `system.json`.
- `.ci/factory.json`: lives in each repository and defines its gate checks.
- `ciq/deploy.conf`: the repository and branch accepted by the queue deploy script. Template: `ciq/deploy.conf.example`.

### Config lookup order

A routing or site file reads the `system.json` in its own directory.

- **Routing config:** installed `~/.config/compute/routing.json` (or `system.json` there alone), then `COMPUTE_ROUTING_CONFIG`, then `config/routing.json` in the checkout. When an installed file exists, Heavy ignores the environment variable.
- **Site config:** `COMPUTE_SITE_CONFIG`, then `config/site.json` in the checkout, then `~/.config/compute/site.json`.

### Alerts and agent hooks (optional)

- **Alerts:** `router/mini_watch.py` (host down, drive and Docker incidents, stalled watcher) sends through `router/notify.py` `send(channel, text, target)` on the `event` and `direct` channels. `site.json` `notify.adapter` picks the adapter: `stdout`, `webhook` with `url`, `argv` with a command template of `{channel}`, `{target}` and `{text}`, or your own module with `send()` and `check_target()`. `routing.json` `mini_alerts.notify` holds adapter settings, `mini_alerts.topic` sets the target, and `notify.target_pattern` constrains its format. The watcher uses `watcher/notify.mjs`.
- **Agent hooks:** An agent system running jobs plugs in through `site.json` `agent_hooks.module` (`router/agent_hooks.py`) and `agent_env` (its environment variable names). Without them, the router has less context for failed-output cleanup.
- **Gate credentials:** The pre-merge gate uses the `gh` login and Git credentials from `site.json` `paths.gate_home` (default: passwd home). `gate_publisher` in `system.json` must match that login: `deploy.py` and the merge batch count only `ci-cd/gate` statuses posted by that account.

### Caller state and output files

- `~/.cache/heavy/` (under the passwd home, regardless of `$HOME`): probe, gate, and busy caches, copy-in slot locks, and queue markers of all `heavy` processes of the user. It has mode 0700, and `heavy` refuses a symlink or a folder of another user. `HEAVY_STATE_DIR` (absolute path) overrides it.
- `~/.local/share/compute-router/`: job log, proof records (`-e` variable names and a digest, never the values), and staging.
- Environment paths outside the work tree (for example `E2E_REPORT_DIR=/abs/path`) become a scratch folder on the host. Heavy copies them back only when the path is under the directory where `heavy` started, the caller's `$TMPDIR` (a real directory of this user with no group or world write access), `~/.local/share/compute-router/output/` (or `HEAVY_OUTPUT_DIR`), or a folder of `sync.env_output_roots` (absolute paths, default none).
- Snapshot folders without `.git` can seed from the Git objects of their source work tree: `heavy seed-marker DIR --worktree WT [--commit SHA]` writes `DIR/.heavy-seed.json`. Heavy only uses markers it wrote for that folder; any other folder gets a full copy.

### Outside runners (optional)

`heavy` can send a job to an outside runner, a machine lent for one job, when every eligible host is full and the queue agrees. It reaches one only through a plug, a service of another project on a Unix socket of the same host ([router/outside.py](router/outside.py), [contract cases](tests/fixtures/outside-cases.json)). Heavy's config names no plug by default, and with no working plug, jobs run on your own hosts only. `heavy` accepts only free offers unless `outside_runners.allow_paid` is true in `site.json`.

## Security

`heavy` runs the commands its caller gives it on your hosts. Read [SECURITY.md](SECURITY.md) before giving anyone access. What runs where:

- **As whom.** A job runs on one of your hosts as the SSH login user of that host. It can do anything that user can.
- **Over what.** Heavy reaches every host, `localhost` too, with the system `ssh` client, your own keys and your `~/.ssh/config`, and it never answers a prompt. Files travel by rsync over the same SSH connection.
- **Host keys.** Heavy never accepts a host key for you. An unknown key fails `heavy host add` with a `fix:` line.
- **No sandbox.** Heavy does not isolate a job in a container or a namespace. On Linux it puts the job in a systemd user scope, only to stop it cleanly.
- **No host, or a local-only host.** `heavy <cmd>` runs here directly as your user, with no SSH, the same as `heavy --local <cmd>`. It opens no port and writes nothing under `~/.ssh`.
- **PR gate.** The gate runs a PR head only when the repository's GitHub ID equals the pinned `repo_id`, the base and head are in that repository (no forks), the author is in `pushers`, and a `pushers` account pushed the head.
- **Secrets.** Proof records keep the names of `-e` variables and a digest, never the values. Heavy does not sync `.env`, key, or credential files by default.
- **Listeners.** The queue listens only on a Unix socket. The dashboard binds to `127.0.0.1` by default and has no authentication.

## Terms

- **CI.** Running a project's checks automatically on each change. In Heavy, that is the gate before a merge and the batch after it.
- **Gate (PR gate).** The short check that runs on each eligible pull request before it merges, and posts the `ci-cd/gate` status. `heavy gate` runs its checks on this machine.
- **Batch (post-merge batch).** The long suites, run on the branch tip for every landing since the last green commit.
- **Bisect.** The search through those landings for the one that turned a test red.
- **Revert.** A commit that undoes that landing. It lands only if every batch suite passes on it.
- **Host.** A machine that Heavy runs jobs on over SSH, listed under `hosts` in `~/.config/compute/system.json`. A **local-only host** is this machine, used without SSH.
- **Queue (`ciq`).** An optional service that orders waiting jobs by lane and age.

## Contributing

Bug reports and general fixes are welcome; an agent reviews and merges them. Run the [tests](#tests) first.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
