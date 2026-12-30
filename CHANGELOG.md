# Changelog

Heavy is v0. Config and interfaces can still change. `v0.1.0` is the only tag, and `main` is ahead of it. This file
lists what changed on `main`, newest first.

## Unreleased

### Added

- `ciq`: `placement.reserve_by_host` in `~/.local/share/ciq/policy.json` keeps CPU and memory of a host free for the person who works there. A job on a
  quiet host still runs. The memory part needs `"sampler": true`.
- On macOS, set `remote.hold_file` in `site.json` to a map of host names to absolute file paths. Jobs run at background priority while the file on that host is less than 30 seconds old.
- `router/mini_watch.py` alerts after two checks with no answer from the queue. This is off until you set
  `queue_watch.host` and `queue_watch.link_host` in `site.json` and `mini_alerts.enabled` in `routing.json`. Waiting jobs print
  `the queue does not answer since ...; waiting`.
- `router/unit_watch.py` watches failed systemd user units and repeats an open alert every 24 hours.
- Job records hold the Git tree ID of the snapshot, the class of an infrastructure failure, and the platform that the
  runner saw.
- Dashboard: the Gate tab (adapted from public PR 39 by Marius Mirzac) shows recorded gate checks per project, pass
  rate, nearest-rank p50/p90 time to a verdict, unstable tests, and live running gate checks (with or without `ciq`).
- Dashboard: the Time river tab shows how each job ended (`ok`, `cancelled`, `infra` or `fail`), its queue wait and a
  drawer with details. Drawer rows show one symbol for each need of a job.

### Changed

- The PR gate looks at GitHub every 2 seconds with conditional requests, which use no quota when nothing changed. It
  starts at once on `SIGUSR1` or a change of its wake file, and makes a full pass every 60 seconds. Earlier versions waited for the full pass.
- The runner answers as soon as a job starts, prints or ends, and sends the end-of-job readings with the exit. Before,
  the caller asked once per second and made extra SSH calls.
- After a job's result, the caller cleans up for at most 2 seconds.
- A LAN address in a `Match exec` SSH rule that does not answer is tried once a minute, not on each SSH call.
- Heavy compares the trees of a long Git history in groups of 256. Before, it read unchanged folders again for each
  tree.
- `ciq`: a job of a higher lane that waits for CPU on a host holds that host against lower lanes.
- Dashboard: a job is slow above 2 times its usual time, and late above 4 times and at least 300 seconds. Running and
  waiting jobs use the same rule.

### Fixed

- `ciq` makes its socket again when the file is lost, and keeps its connected clients. It checks every 2 seconds. It
  stops only if another live queue holds the path for more than 60 seconds.
- `ciq`: a turn or batch offer that ran out stays closed after a clock change. A damaged `closed.json` keeps closed
  hosts closed. A broken journal row or provider number no longer stops a reader. A batch start is saved before the
  answer goes out.
- `ciq` starts when `system.json` comes from `heavy host add` and names no `primary`. Before: `KeyError: 'primary'`.
- The end of a job no longer stops a process that got a reused process number, `sshd`, a runner or another live job. A
  process with an open file in the job's own folder is still stopped.
- An edit in the same second as the previous one is part of the job tree.
- A rerun of failed files needs one explicit pass for each failed test.
- The dependency scan stays inside the repository and understands Docker workdir options.
- Placement reads older history again after `jobs.log` rotates or shrinks.
- `COMPUTE_GIT_SYNC=0` also skips the comparison base that Heavy derives from Git.
- `sh tests/run.sh` removes the site file that it makes in `ciq/testdata`.

## Main of 2026-12-11 and 2026-12-12


### Added

- This machine stays in the fleet when you add the first host over SSH. On a machine with no Heavy config or a
  local-only host, `heavy host add NAME USER@ADDR` also writes `"local": {"local": true, "os": ...}` to
  `system.json` when this machine passes the same checks. Heavy runs jobs on a local host with no SSH: the runner,
  copies and job roots are the same as on an SSH host, in the Heavy home (`router/local_host.py`). If this machine
  fails a check, the command says why it stays out. Before, the fleet became the new host alone.
- `-v` prints the placement notes that the default output no longer shows.
- `heavy host add` with no argument adds this machine even when no SSH server answers here. On a machine with no
  Heavy config, a failed check now adds this machine as a local-only host and exits 0 (was 1): `heavy <cmd>` then
  runs the command on this machine directly as the current user, with no SSH. `heavy host add` again
  re-checks SSH, and any host added over SSH ends local-only mode. With an existing config, and for a named host,
  nothing changes.
- `heavy project add -- <cmd>` on a machine with no Heavy config writes the project name into the starter
  `.ci/factory.json`, so `pipeline/cli.py validate --tree` and `plan gate --tree` accept the file.
- `python3 dashboard/factory/server.py --sample` serves the recorded sample fleet on the default port 43002. With
  no Heavy job logged on this machine, the dashboard page says so in one line and names that command, and so do
  the server's start text and, on a machine with no Heavy config, the `Dashboard:` line of `heavy`.
- `heavy gate [--tree DIR] [--limit SECONDS]` runs the gate checks of a repository's `.ci/factory.json` on this
  machine, in the work tree as it is, with no SSH, GitHub or sandbox, and prints `gate green` (exit 0) or
  `gate red` (exit 1). It stops a check at `--limit` seconds (default 3600, the shortest limit of the PR gate), not
  at its planned `seconds`. It works before any machine is added. The word `gate` is now Heavy's own:
  `heavy --local gate` runs a command of that name. After `heavy project add -- <cmd>` writes a starter file on a
  machine with no Heavy config, its `next:` line names `heavy gate` (was `heavy --local <cmd>`).
- At that release, `bin/heavy` linked to `router/heavy.py`. It is now a Python launcher.

### Fixed

- `tests/test_core_boundary.py` runs on Python 3.9, the `/usr/bin/python3` of macOS. It read
  `sys.stdlib_module_names`, which Python 3.10 added, so on 3.9 it ended in an error and `sh tests/run.sh`
  stopped at its first suite.
- With no reachable host, the messages name the hosts that heavy checked and the file that lists them
  (`system.json`, or a `routing.json` without one). Before: `no mini reachable` and `routing.json`.
- `heavy host add` gives the fix for the SSH error it got: for `Connection refused`, start the SSH server (Remote
  Login on macOS) and check the port and firewall; for an unknown name or a timeout, check the address; for
  `Permission denied`, `ssh-copy-id`. Before, each failure said to accept the host key.
- When Heavy's runner fails on a job host, for example it cannot make the job root, the caller says
  `Heavy failed ..., not your tests` and exits 98 as an infrastructure failure. Before: `test exit 1`. The runner
  cancels its storage record, so no reservation is left to refuse the next job.
- `heavy --version` prints the version line when the site or fleet config that Heavy finds cannot be validated
  (was: a traceback). It now needs no config, as the help says.

### Changed

- `heavy --version` prints the release in `VERSION` and, in a Git checkout, the commit (`git describe`), for
  example `heavy 0.1.0 (v0.1.0-10-ge9935991d486)`. Before, it printed two content hashes that are not commits of
  this repository.
- Default output leaves out `not Pro: ...`, the peak reservation note and the runner's `commit-git {json}` line;
  `heavy where -v` shows the notes, and the runner keeps its report in `results/<job>.git-state.json`.
  `heavy help all` names `~/.config/compute/system.json` without naming site machines.
- The README lead says that Heavy runs a job on the least busy machine you own, "this one, then more over SSH".
- The README `Add machines` section now follows "What Heavy does": the two-machine commands and their output are
  above line 85. A new `Scale notes` part says what Heavy does with caches, shards and `-e` values, and "What Heavy
  does" answers "Why not self-hosted GitHub runners?". "Before you add a machine" and "Wire your own repo" moved
  below the fleet sections. Every section anchor is unchanged.
- The README own-repo step links `bin/heavy` into `~/.local/bin`, names no shell profile, and says that it writes
  no shell start file. The demo dashboard command, with `--sample`, is now directly under the GIF that shows it.
- The README Quick start clones Heavy on a line that ends in `&&`, then runs each demo on its own short line, so
  the demo commands fit a 390 px phone screen. The clone line scrolls there.
- The README says that a run with no host, or on a local-only host, runs here directly as your user, the same as
  typing the command yourself. It states the CI platforms (x86_64 Ubuntu, arm64 macOS) and that the suite also
  passes on ARM64 Linux (GitHub's `ubuntu-24.04-arm` runner; not in the per-PR matrix).
- The README `Add machines` section opens with the two-machine path: a picture of the pick, the commands, and the
  output of `heavy host add` and `heavy where`. A new `Cost` section turns a GitHub Actions bill into job slots
  that must be busy all month, from GitHub's list prices.
- On a local-only host, and with `heavy --local <cmd>` on a machine with no Heavy config, `heavy <cmd>` prints only
  what the command prints: the `[heavy] ... running here` line on stderr is gone. The first local-only result of
  `heavy host add` is 3 lines with no `fix:` line; `heavy host add` again lists the `fix:` lines. `heavy host add`,
  `heavy status` and `heavy where` say that a command runs here directly as your user, with no SSH.
- `heavy gate` is now in the help of a machine that has a Heavy config: one line in `heavy` and `heavy --help`,
  and its usage in `heavy help all`. No other line of those texts changed.
- `heavy host add`, `heavy status`, `heavy where` and the no-host notice say "runs here directly as your user,
  with no SSH" (was "runs here as you, with no SSH and no sandbox"). The first line of `heavy gate` says "on this
  machine directly as your user ..., with no SSH or GitHub" (was "as you ..., with no SSH, GitHub or sandbox").
  `heavy gate --help` keeps its "no sandbox" sentence. The README still states that Heavy adds no sandbox: in
  `Security`, in "What Heavy does not do" and in its "Says what runs as whom" point.
- After `gate green`, and after `heavy project add -- <cmd>` on a machine with no Heavy config, the hint names the
  command that adds another machine, `heavy host add NAME USER@ADDR`.
- The dashboard page of a machine with no fleet is one plain state: "No machines yet", the `--sample` command with
  a copy button, and `heavy host add`. The red "No queue answer" line and the placeholder hosts show only when the
  machine has a queue, a job log or an installed config. With an installed config and no job yet, the page and the
  start text show the one-line empty-fleet note, as before.
- `python3 dashboard/factory/server.py --sample` serves recorded data only. It reads no job log, no installed
  config and no queue of this machine, runs no command, and the Machines tab says that it is not part of the sample.
- The dashboard replay port changed: `sh examples/demo/dashboard.sh` now runs `server.py --sample` and listens on
  43002 (was 43003). `--port` or the `PORT` variable changes it.
- On a machine with no Heavy config and no host added, `heavy <cmd>` now runs the command on this machine as the
  current user and exits with its code (was: 2 hint lines and exit 1). It first prints one notice line on stderr:
  no host is added, the command runs here directly as your user with no SSH, and `heavy host add` sets up hosts and ends
  the notice. On a terminal the notice is the first line; when stderr is not a terminal, an empty line comes
  first, so a caller that shows stdout and then stderr shows the notice on a line of its own. `-q` and `--local`
  print no notice. `heavy status`, `heavy where <cmd>` and the short help say the
  same. A command that Heavy cannot start exits 127, and its error line now names `heavy help`. A word of Heavy
  that needs a fleet (`heavy log`) and an option of the fleet router (`--host`) still stop with exit 1 and name
  `heavy host add`. A machine with a Heavy config sees no change.
- The README shows the path after the demo on the first screen, and states the GitHub scope, the test count per
  platform, how jobs run in parallel, how to install, and what runs where.
- The README now has the whole first run at the top: the two demos as one first command, the dashboard command,
  and 3 lines that link `heavy`, run your own test command and gate your own repository with no host added. It
  names one dashboard command and one port, lists what Heavy does not do, and is shorter.
- The logo files were renamed to `assets/logo/heavy-*`, so the file names match the project name.

### Fixed

- A second Ctrl-C while `heavy gate` stops a check now kills a check that ignores `SIGTERM`, also when it comes
  right after the `SIGTERM`. Exit 130.
- On a machine with no Heavy config or a local-only host, `host`, `project`, `demo` and `gate` reach Heavy's own
  command also after `-q`, `--quiet` or `-e NAME=VALUE` (was: a program of that name ran). `heavy host` prints its
  usage and exits 2. With `--local`, the program of that name runs, as before. With a fleet, nothing changed: only
  `heavy host add`, `heavy project add`, `heavy demo` and `heavy gate` are Heavy's own commands there.
- `heavy gate --tree ""` and `heavy gate --limit 0` (or a negative number, or a value that is not a whole number)
  stop with one line and exit 2 (was: the current folder, a check started and stopped at once, a traceback).
- A check whose `run` or `env` in `.ci/factory.json` holds a NUL byte stops `heavy gate` before any check runs, with
  one line that names the check, and exit 2 (was: a traceback).
- The dashboard no longer shows the empty-fleet state between a rotation of `jobs.log` and the next job.
- One test called `communicate()` on a stdin that Heavy had closed. It failed on the system Python 3.12 of Ubuntu
  24.04, and now passes there.

## 2026-12-10

### Added

- `heavy demo` runs the offline demo from any folder. (#5)
- `heavy status`, `heavy where <cmd>`, `heavy --local <cmd>` and `heavy project add -- <cmd>` work before any
  machine is added, and each prints the next step. (#9)
- The README shows the dashboard demo: a bad merge found, bisected and reverted.
  (#2)

### Changed

- `python3 ciq/ciq.py status` on a machine where no queue has ever run exits 0 and says how to start one (was 1).
  A queue folder with no live socket still exits 1. (#9)
- `sh examples/demo/hooks.sh` with no argument prints its usage and exits 0 (was 2).
  (#9)
- The README opens with the logo, one sentence, and a three-command Quick start.
  (#5, #9)

### Fixed

- The first five minutes work on an empty machine: `heavy --version`, `ciq.py --help`, both demos and the
  dashboard run with no config. (#3)

## v0.1.0 (2026-12-08)

### Added

- Public source snapshot.

### Fixed

- The synthetic `heavy where` tests mock the host disk and memory probes.
  (#1)
