# Changelog

Heavy is v0. Config and interfaces can still change. `v0.1.0` is the only tag, and `main` is ahead of it: the
Quick start clones `main`. This file lists what changed on `main`, newest first. Numbers link to pull requests.

## Unreleased

### Added

- `heavy host add` with no argument adds this machine even when no SSH server answers here. On a machine with no
  Heavy config, a failed check now adds this machine as a local-only host and exits 0 (was 1): `heavy <cmd>` then
  runs the command on this machine as the current user, with no SSH and no sandbox. `heavy host add` again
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

### Changed

- The README Quick start is one line that clones Heavy and runs the first demo, then one line for the batch demo.
- The README says that a run with no host, or on a local-only host, runs here directly as your user, the same as
  typing the command yourself. It states the CI platforms (x86_64 Ubuntu, arm64 macOS) and that ARM64 Linux runs
  the same code.
- The README `Add machines` section opens with the two-machine path: a picture of the pick, the commands, and the
  output of `heavy host add` and `heavy where`. A new `Cost` section turns a GitHub Actions bill into job slots
  that must be busy all month, from GitHub's list prices.
- On a local-only host, and with `heavy --local <cmd>` on a machine with no Heavy config, `heavy <cmd>` prints only
  what the command prints: the `[heavy] ... running here` line on stderr is gone. The first local-only result of
  `heavy host add` is 3 lines with no `fix:` line; `heavy host add` again lists the `fix:` lines. `heavy host add`,
  `heavy status` and `heavy where` say that a command runs here as you, with no SSH and no sandbox.
- The dashboard replay port changed: `sh examples/demo/dashboard.sh` now runs `server.py --sample` and listens on
  43002 (was 43003). `--port` or the `PORT` variable changes it.
- On a machine with no Heavy config and no host added, `heavy <cmd>` now runs the command on this machine as the
  current user and exits with its code (was: 2 hint lines and exit 1). It first prints one notice line on stderr:
  no host is added, the command runs here with no SSH and no sandbox, and `heavy host add` sets up hosts and ends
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
