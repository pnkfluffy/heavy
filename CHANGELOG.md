# Changelog

Heavy is v0. Config and interfaces can still change. `v0.1.0` is the only tag, and `main` is ahead of it: the
Quick start clones `main`. This file lists what changed on `main`, newest first. Numbers link to pull requests.

## Unreleased

### Added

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
- `heavy install [--force] [--no-profile]` links `~/.local/bin/heavy` to `router/heavy.py` of the checkout you ran
  it from, through any path. It replaces an old link to another Heavy checkout and keeps any other file there
  unless you give `--force`. When `~/.local/bin` is not on `PATH`, it adds one marked line to the start file of
  your login shell (`~/.zshrc` for zsh; for bash `~/.bashrc` on Linux, and on macOS the first of
  `~/.bash_profile` and `~/.bash_login`, else `~/.profile`; `~/.profile` for any other shell) and prints the
  `export` for the current shell. fish, csh and tcsh do not read `~/.profile`: for them it changes no file and
  prints the line to add in their own syntax. `--no-profile` only prints the line. A second run changes nothing and
  says so. A start file that cannot be read or changed keeps the link, gets one line that says why, and exit 1.
  The word `install` is now Heavy's own, with a fleet too, and with no fleet also after `-q`, `--quiet` or
  `-e NAME=VALUE`: `heavy --local install ...` runs the program of that name.
- `heavy gate --pr-preview [--base REF]` previews the PR gate on this machine: it merges `HEAD` into the base in a
  clean copy, reports a merge conflict as the verdict, selects the checks with the PR gate's selection for the
  merge diff (every check when `HEAD` is the base), runs a check again after its first failure and after its first
  timeout as the PR gate does, and prints `gate green` or `gate red` and the `ci-cd/gate` status it would post.
  When the base has no `.ci/factory.json`, or one that the PR gate refuses, the PR gate posts nothing: the preview
  runs the file in `HEAD` or the work tree, says that nothing would post, and prints the status that would post
  once the file is on the base. The "bootstrap" label shows only for a base with a version 1 file. A check whose
  `needs` names another operating system is named and left out. Nothing is posted; no GitHub, token or SSH host is
  needed, and the index of your repository is not written. The clean copy is removed on every exit, Ctrl-C and a
  folder that a check made read-only included; if removal fails, one line names it. Exit 0 green, 1 red or
  conflict, 2 no check ran, also when a Git call fails (one line says which). It takes `--limit` as `heavy gate`
  does, and refuses a check that holds a NUL byte before any check runs.
- `heavy install` and `heavy gate --pr-preview` each have one line in `heavy help all`, and in the short help of a
  machine with no Heavy config.
- `sh examples/demo/fleet.sh` shows a fleet of 2 hosts, simulated on this machine and offline: the real placement
  of `heavy where` picks the host with the most idle cores, then the other host after the load flips. Only what
  Heavy's probe reports for the 2 hosts (cores, load, memory, disk) is simulated. It ends with the 2 commands that
  add a real second machine. Ctrl-C removes its temporary folder.
- `bin/heavy`, a link to `router/heavy.py`: `./bin/heavy <cmd>` runs Heavy from the checkout before anything is
  installed, from any folder and through another link.

### Changed

- On a machine with no Heavy config, the `[heavy] no host added: ...` notice shows on the first `heavy <cmd>` of
  each user only (was: every run), in new words: "`heavy <cmd>` runs here directly as your user, with no SSH.
  `heavy host add` adds machines. This notice shows once." A file in heavy's state folder (`~/.cache/heavy`, or
  `HEAVY_STATE_DIR`) records it; when that file cannot be written, the notice shows on every run, without "This
  notice shows once.". The command's stdout and exit code do not change.
- The README Quick start has a third line, `sh examples/demo/fleet.sh`, and the "Your own repo" block starts with
  `./bin/heavy install`.
- After `gate green`, `heavy gate` prints 2 new lines: `next:` names `heavy gate --pr-preview`, and the second
  says that the real PR gate needs GitHub and an SSH host (`heavy host add NAME USER@ADDR`, `heavy project add`).
- The text of a PR gate status (`ci-cd/gate` description and state) is built by `gate_state.status_detail` and
  `gate_state.commit_state`, and its retry rule is `gate_state.attempts`, so `pr_gate.py` and
  `heavy gate --pr-preview` print the same text and run a check as often. No output of the PR gate changes.
- The README "Your own repo" block starts with `./router/heavy.py install` (was a `mkdir`, `ln` and `export`
  line) and ends with `heavy gate --pr-preview`.
- The README Quick start is one line that clones Heavy and runs the first demo, then one line for the batch demo.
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

- `heavy demo` runs the offline demo from any folder. ([#5](https://github.com/pnkfluffy/heavy/pull/5))
- `heavy status`, `heavy where <cmd>`, `heavy --local <cmd>` and `heavy project add -- <cmd>` work before any
  machine is added, and each prints the next step. ([#9](https://github.com/pnkfluffy/heavy/pull/9))
- The README shows the dashboard demo: a bad merge found, bisected and reverted.
  ([#2](https://github.com/pnkfluffy/heavy/pull/2))

### Changed

- `python3 ciq/ciq.py status` on a machine where no queue has ever run exits 0 and says how to start one (was 1).
  A queue folder with no live socket still exits 1. ([#9](https://github.com/pnkfluffy/heavy/pull/9))
- `sh examples/demo/hooks.sh` with no argument prints its usage and exits 0 (was 2).
  ([#9](https://github.com/pnkfluffy/heavy/pull/9))
- The README opens with the logo, one sentence, and a three-command Quick start.
  ([#5](https://github.com/pnkfluffy/heavy/pull/5), [#9](https://github.com/pnkfluffy/heavy/pull/9))

### Fixed

- The first five minutes work on an empty machine: `heavy --version`, `ciq.py --help`, both demos and the
  dashboard run with no config. ([#3](https://github.com/pnkfluffy/heavy/pull/3))

## v0.1.0 (2026-12-08)

### Added

- Public source snapshot.

### Fixed

- The synthetic `heavy where` tests mock the host disk and memory probes.
  ([#1](https://github.com/pnkfluffy/heavy/pull/1))
