# Changelog

Heavy is v0. Config and interfaces can still change. `v0.1.0` is the only version tag, and `main` is ahead of it.
This file lists what changed on `main`, newest first. Numbers link to pull requests.

## Unreleased

### Added

- With no machine added, `heavy <cmd>` prints one notice line and runs the command on this machine. It stopped with
  exit 1 before. `-q` drops the notice. A machine with any Heavy config behaves as before.
- `heavy demo` runs the offline demo from any folder. ([#5](https://github.com/pnkfluffy/heavy/pull/5))
- `heavy status`, `heavy where <cmd>`, `heavy --local <cmd>` and `heavy project add -- <cmd>` work before any
  machine is added, and each prints the next step. ([#9](https://github.com/pnkfluffy/heavy/pull/9))
- The README shows the dashboard demo: a bad merge found, bisected and reverted.
  ([#2](https://github.com/pnkfluffy/heavy/pull/2))

### Changed

- The logo files were renamed to `assets/logo/heavy-*`, so the file names match the project name.
- With no machine added, `heavy status` and `heavy where <cmd>` say that a command runs on this machine, and a
  failed `heavy host add` says so too.
- `python3 ciq/ciq.py status` on a machine where no queue has ever run exits 0 and says how to start one (was 1).
  A queue folder with no live socket still exits 1. ([#9](https://github.com/pnkfluffy/heavy/pull/9))
- `sh examples/demo/hooks.sh` with no argument prints its usage and exits 0 (was 2).
  ([#9](https://github.com/pnkfluffy/heavy/pull/9))
- The README opens with the logo, one sentence, and a three-command Quick start.
  ([#5](https://github.com/pnkfluffy/heavy/pull/5), [#9](https://github.com/pnkfluffy/heavy/pull/9))

### Fixed

- With no system file, `heavy project add -- <cmd>` writes the project name into the starter `.ci/factory.json`,
  so `python3 pipeline/cli.py validate --tree .` accepts it.
- The first five minutes work on an empty machine: `heavy --version`, `ciq.py --help`, both demos and the
  dashboard run with no config. ([#3](https://github.com/pnkfluffy/heavy/pull/3))

## v0.1.0 (2026-12-08)

### Added

- Public source snapshot.

### Fixed

- The synthetic `heavy where` tests mock the host disk and memory probes.
  ([#1](https://github.com/pnkfluffy/heavy/pull/1))
