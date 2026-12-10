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

**1 min:** run the 3 lines; `sh examples/demo/run.sh` prints `gate passed`. **2 min:** [gate your own repository](#gate-your-own-repository-2-minutes) with `heavy gate`. **5 min:** [add machines and gate PRs](#add-another-machine-and-gate-prs-5-minutes).

<img src="https://github.com/pnkfluffy/heavy/releases/download/media/demo-bisect-revert.gif" height="360" alt="Heavy dashboard catching a broken merge in the post-merge batch, bisecting the culprit, and reverting it while new PRs keep landing">

*A broken merge caught in the post-merge batch, bisected automatically, and reverted while new PRs keep landing.*

**Status: v0, no support promise.** I built Heavy for my own machines. Config and interfaces can still change. Every PR runs 2,092 Python tests on Linux (x86-64) and again on macOS (ARM64). Fixes are welcome, and `sh tests/run.sh` runs the suite. Apache-2.0, so you can change any part of it.

## What Heavy does

- **Runs each job on your least busy machine.** `heavy npm test` picks a host from live CPU, memory and disk, syncs the work tree over SSH and rsync, and streams the output back.
- **Runs many jobs at once.** Jobs run in parallel across hosts, as many per host as its memory and disk limits allow. The PR gate checks open PRs at the same time and splits a long tests step over up to 8 jobs.
- **Gates PRs fast, then finds and reverts a bad merge.** A short gate lands the PR. The post-merge batch runs the long suites; when it is red, Heavy bisects it and reverts the culprit.
- **Fits any repository.** `heavy <cmd>` and `heavy gate` work in any Git repository, GitLab included, with any test command (`make test`, `cargo test`, `pytest`). The PR gate uses GitHub and `gh`.
- **Adds no per-minute charge.** A job costs its power. GitHub lists hosted runners at $0.006 (Linux 2-core) and $0.062 (macOS) per minute ([pricing](https://docs.github.com/en/billing/reference/actions-runner-pricing), December 2026).
- **Keeps you in control.** Jobs use your own SSH keys, and `heavy host add` never accepts a host key for you. See [what runs where](#security).
- **Has nothing to build.** Heavy is Python standard library plus POSIX `sh`.

## Gate your own repository (2 minutes)

After the demos, gate your own repository on this machine, with no SSH, GitHub or account.

```sh
# in the Heavy checkout: put heavy on your PATH
mkdir -p ~/.local/bin && ln -sf "$PWD/router/heavy.py" ~/.local/bin/heavy && export PATH="$HOME/.local/bin:$PATH"
# in your Git repository
cd ~/code/myapp
heavy project add -- make test       # your test command; writes .ci/factory.json
heavy gate                           # runs the gate here
```

`heavy gate` prints each check and one verdict line:

```text
[1/1] test: make test
tests ok
[1/1] test: passed in 0.0 s
gate green: 1 check passed in 0.0 s
```

A failed check prints `gate red`, and `heavy gate` exits 1. To keep `heavy` in new shells, add the `export` part of that first line to your shell profile.

`heavy gate` runs every check of `gate.checks` in file order, in your work tree as it is, uncommitted changes included. It runs them here as you, with no SSH and no sandbox. It installs nothing, so run an install step such as `npm ci` yourself first. `heavy gate --help` lists the options and the exit codes.

The [PR gate](#gate-a-github-pr) does more, and it needs GitHub, `gh` and a host added over SSH. It tests the merge of each pull request with its base branch in a clean copy on that host. It also selects checks by the diff, runs a failed check once more, runs the `gate.tests` step, reuses verdicts and posts a GitHub status.

### Edit the gate file

Heavy reads one file per repository, `.ci/factory.json`. `heavy project add -- make test` writes this one, a gate with one check:

```json
{
  "version": 2, "project": "myapp", "type": "direct",
  "gate": {"checks": [{"id": "test", "run": ["make", "test"]}]}
}
```

Add one entry to `checks` for each command that the gate must pass, then run `heavy gate` again. Two dry runs in the Heavy checkout check the file and print the gate plan, and run nothing: `python3 pipeline/cli.py validate --tree ~/code/myapp` and `python3 pipeline/cli.py plan gate --tree ~/code/myapp`.

For a post-merge batch with bisect and revert, set `"type": "batch"` and add `batch.suites`. In v0 you start a batch by hand in the Heavy checkout: `python3 pipeline/cli.py batch --repo ~/code/myapp` (see `batch --help`). [examples/demo/.ci/factory.json](examples/demo/.ci/factory.json) is a full example, and the [config schema](pipeline/engine/schema/factory.v2.schema.json) describes every key.

<a id="3-add-your-own-machine-5-minutes"></a>

## Run any command on this machine

`heavy <cmd>` runs one command of yours, with no project file. First add the machine you are on. No SSH server is needed.

```sh
heavy host add                       # this machine
cd ~/code/myapp
heavy make test                      # any command of yours
```

`heavy host add` checks this machine over SSH at `localhost`. When the check passes, it saves this machine as the host `local`, and Heavy reaches it over SSH like any other host. When no SSH server answers, or another check fails, a machine with no Heavy config becomes a **local-only host**, and the command exits 0. On a local-only host, `heavy <cmd>` runs the command here as you, with no SSH and no sandbox:

- The command runs in the folder you are in, with no copy of the work tree. Its output and exit code are the whole result.
- `heavy status` and `heavy where <cmd>` say that this machine is the only host, in local-only mode.
- To switch this machine to SSH, run `heavy host add` again. It prints each failed check as a `fix:` line. Fix those and run it once more. Adding any host over SSH ends local-only mode.

Before you add a machine, `heavy <cmd>` runs nothing and prints the next step. `heavy --local <cmd>` runs one command here without adding anything, also as you, with no SSH and no sandbox.

## Add another machine and gate PRs (5 minutes)

This step needs SSH. It runs `heavy <cmd>` on other machines too, and it gates GitHub PRs.

```text
laptop                                mini (always on)
heavy make test   -- SSH, rsync -->   runs the command
your terminal     <-- output ------   streams it back
```

Plain LAN SSH works with `user@<host>.local` or `user@<LAN IP>`. You need a VPN such as Tailscale or WireGuard only when your machines sit on different networks.

1. Install what [Heavy needs](#what-it-needs) on this machine and on each job host, and turn on the SSH server (macOS: System Settings > General > Sharing > Remote Login; Ubuntu: `sudo apt install openssh-server`).
2. Make sure SSH to every job host works without a prompt. Heavy reaches this machine over SSH too, at `localhost`. If you do not have a key yet, run `ssh-keygen` and add the public key to `~/.ssh/authorized_keys` on each job host. Make sure `~/.ssh/config` exists (an empty file is fine).
3. Add your hosts and run a job.

   ```sh
   heavy host add                       # this machine, over SSH now
   heavy host add mini me@mini.local    # a machine on the LAN
   cd ~/code/myapp
   heavy make test                      # runs on the best host
   ```

`heavy host add` probes a host with one `ssh -o BatchMode=yes` call and never accepts a host key. If a check of a named host fails (promptless SSH, `uname`, `/usr/bin/python3`, Git, or rsync 3.1), it prints one `fix:` line for each and writes nothing. When all checks pass, it saves the host to `~/.config/compute/system.json`. A second run re-checks the host and prints `already added`. A new address for an existing name requires `--replace`. `--offers browser` marks a host for browser jobs (`pw`).

Heavy needs no other config file or environment variable. It syncs the work tree into `~/compute-router.noindex` on the host and copies back the results you request. `heavy where <cmd>` shows which host Heavy would pick, and runs nothing.

### Gate a GitHub PR

This step needs a host added over SSH, a GitHub repository and a `gh` login. Enroll the repository from a checkout of it:

```sh
cd ~/code/myapp
heavy project add -- make test       # keeps a .ci/factory.json that exists
git add .ci/factory.json             # and .node-version, if project add wrote it
git commit -m "Add the Heavy gate"
git push
gh auth setup-git
```

Then start the gate in the Heavy checkout with `python3 gh-tools/pr_gate.py run`. It checks open PRs every 60 seconds and posts the `ci-cd/gate` status. `pr_gate.py tick --pr N` makes a single pass, and `pr_gate.py status N` shows the recorded status. `systemd/cr-pr-gate.service` is an example service unit. `gh auth setup-git` lets Git fetch private repositories with your `gh` login.

With a host added over SSH, `heavy project add` enrolls the repository:

- It reads the repository from `git remote get-url origin` (or accepts `OWNER/REPO`), fetches its numeric ID and default branch through `gh`, and writes the entry to `projects` in `~/.config/compute/system.json`.
- It writes your `gh` login to `pushers` and `gate_publisher` when the file has none, and prints both. It never overwrites an existing list or publisher.
- With `-- CMD`, it writes the starter `.ci/factory.json` when the checkout has none. For a Node command, it adds the install step that matches your lock file (`npm ci` for `package-lock.json`) and writes `.node-version` from `node --version` if no Node version is declared. If the CI engine rejects the generated config, it writes nothing and prints why. Commit the new files: the gate reads `.ci/factory.json` at the tip of the PR's base branch.

The gate works on public and private repositories. [Security](#security) and [PR gate trust](SECURITY.md#pr-gate-trust) say which PRs it runs.

Three environment variables change the gate's defaults: `PR_GATE_HEAVY` (the Heavy executable, default `~/.local/bin/heavy` in the account home), `PR_GATE_GH` (the GitHub CLI, default `gh`) and `PR_GATE_REPO` (the enrolled `owner/repo` of a manual tick, default the repository of the site's `deploy.origin`, else the first enrolled one).

### Two devices: code on one, run CI on the other

Device A is where you write code. Device B is an always-on Mac mini or Linux box.

- **Device A** runs `heavy <cmd>`. Add Device B with `heavy host add deviceb me@deviceb.local`. The build or test then runs on Device B.
- **Device B** runs CI. Link `heavy`, add its hosts and run `heavy project add` there, then start `pr_gate.py run` so PR gates keep running when Device A sleeps.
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

The web dashboard shows your hosts, active jobs and PR status in a browser. Start it in the Heavy checkout, on the machine that runs the gate:

```sh
python3 dashboard/factory/server.py
```

Open `http://127.0.0.1:43002/`. Press Ctrl-C to stop. A new machine shows `Empty fleet: Heavy has logged no job on this machine yet`, because the demos, `heavy gate` and local-only runs are not logged. Add `--sample` to the same command, and the same port shows a recorded sample fleet at once.

`--port PORT` (default `43002`, or the `PORT` variable) and `--host ADDR` (default `127.0.0.1`, or `CIF_BIND` when set) change where it listens. The page reads your fleet from `~/.config/compute/system.json`. The **Factory** tab shows the live PR gate and merge batch flow of the GIF above. Tab 3, **Time river**, plots every finished job (host, start, end, result) from `~/.local/share/compute-router/jobs.log`, where `heavy` appends one line per job.

## The two demos

The first demo validates the sample project, plans the gate, and runs its checks. `run.sh --json` shows the raw plans, and `heavy demo` runs this demo from any folder. The second demo plants a red merge, bisects it, reverts it, and runs a handback hook (look for `hook: event=reverted`). `batch.sh --proof DIR` keeps its proof report in `DIR`.

## What Heavy does not do

- **No build-output cache.** Heavy does not cache build outputs between jobs. The PR gate reuses a verdict only when the same command ran on the same trees.
- **No split of a batch suite.** A batch suite is one job on one host.
- **No PR gate outside GitHub.** The PR gate needs GitHub and `gh`. `heavy <cmd>`, `heavy gate`, the demos and `pipeline/cli.py batch` work with any Git host.
- **No sandbox.** A job can do anything that its user can. See [Security](#security).
- **No package and no support.** Heavy is v0. You install it with the clone and the link line, and `main` is ahead of the only tag, `v0.1.0` ([changelog](CHANGELOG.md)).

## What it needs

- **Platforms:** Linux and macOS, tested in CI on every PR. Windows through WSL2 and Linux on ARM64 are not in CI. Heavy has nothing to compile.
- **This machine and job hosts:** SSH (the OpenSSH client and server), Git (2.40 or later on this machine), rsync 3.1 or later, and `/usr/bin/python3`. A local-only host needs only `/usr/bin/python3`.
- **macOS:** Install Homebrew rsync. Heavy checks `/opt/homebrew/bin/rsync` before `/usr/bin/rsync` on the caller, and SSH must find Homebrew rsync on each macOS job host.
- **GitHub PR gate:** A GitHub repository, and the `gh` CLI on the machine that runs the gate.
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
- [Pipeline](pipeline/) validates a project config and produces dry plans. See the [config schema](pipeline/engine/schema/factory.v2.schema.json).
- [Dashboard](dashboard/machines/) shows CPU, memory, network, and disk use.
- Optional providers supply overflow capacity; setup depends on the provider.

## Configuration

Fleet configuration lives in `~/.config/compute/` under the passwd home:

- `system.json`: the fleet settings file. `heavy host add` and `heavy project add` fill `hosts`, `projects` (repository, repository ID, branch), `pushers`, and `gate_publisher` (the login that posts `ci-cd/gate`). Larger fleets also set the primary host (which deploys), plugs, and the hosts that receive releases from `deploy.py --hosts` (`deploy: true`). Schema: `config/system.schema.json`. Four-host template: `config/system.example.json`.
- `routing.json` (optional): lanes, admission thresholds, cleanup caps, and provider settings. An omitted key uses its built-in default (`config/defaults.json`, else the code default). Template: `config/routing.example.json`.
- `site.json` (optional): site-specific values. Without it, Heavy uses the neutral values of `config/site.example.json` and the keys in `system.json`. `tests/test_site_config.py` checks that a site file and the template share the same keys.
- `.ci/factory.json`: lives in each repository and defines its gate checks.
- `ciq/deploy.conf`: the repository and branch that the queue deploy script accepts. Template: `ciq/deploy.conf.example`.

[config/README.md](config/README.md) has the config lookup order, alerts and agent hooks, caller state and output files, and outside runners.

## Security

`heavy` runs the commands its caller gives it on your hosts. Read [SECURITY.md](SECURITY.md) before giving anyone access. What runs where:

- **As whom.** A job runs on one of your hosts as the SSH login user of that host. It can do anything that user can.
- **Over what.** Heavy reaches every host, `localhost` too, with the system `ssh` client, your own keys and your `~/.ssh/config`, and it never answers a prompt. Files travel by rsync over the same SSH connection.
- **Host keys.** Heavy never accepts a host key for you. An unknown key fails `heavy host add` with a `fix:` line.
- **No sandbox.** Heavy does not isolate a job in a container or a namespace. On Linux it puts the job in a systemd user scope, only to stop it cleanly.
- **Local-only host.** A local-only host runs each command on this machine as the current user, with no SSH and no sandbox, the same as `heavy --local <cmd>` and `heavy gate`. It opens no port and writes nothing under `~/.ssh`.
- **PR gate.** The gate runs a PR head only when the repository's GitHub ID equals the pinned `repo_id`, the base and head are in that repository (no forks), the author is in `pushers`, and a `pushers` account pushed the head.
- **Secrets.** Proof records keep the names of `-e` variables and a digest, never the values. Heavy does not sync `.env`, key, or credential files by default.
- **Listeners.** The queue listens only on a Unix socket. The dashboard binds to `127.0.0.1` by default and has no authentication.

## Terms

- **CI.** Running a project's checks automatically on each change. In Heavy, that is the gate before a merge and the batch after it.
- **Gate (PR gate).** The short check that runs on each eligible pull request before it merges, and posts the `ci-cd/gate` status. `heavy gate` runs the gate checks of a checkout on this machine.
- **Batch (post-merge batch).** The long suites, run on the branch tip for every landing since the last green commit.
- **Bisect.** The search through those landings for the one that turned a test red.
- **Revert.** A commit that undoes that landing. It lands only if every batch suite passes on it.
- **Host.** A machine that Heavy runs jobs on over SSH, listed under `hosts` in `~/.config/compute/system.json`. A **local-only host** is this machine, used without SSH.
- **Queue (`ciq`).** An optional service that orders waiting jobs by lane and age.

## Contributing

Bug reports and general fixes are welcome; an agent reviews and merges them. Run the test suite from the checkout root with Python 3.10 or later:

```sh
sh tests/run.sh
```

The suite uses sample config and a disposable site file for multi-host tests. It takes about 6 minutes on the Linux CI runner. With Node.js 22 or later it includes the watcher tests, and it skips them when Node.js is absent.

## License

Apache License 2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
