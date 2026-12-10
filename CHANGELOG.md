# Changelog

Heavy is v0. `v0.1.0` (2026-12-08) is the only tag, and `main` is ahead of it. The README Quick start clones
`main`. Config and interfaces can still change. This file lists what changed, newest first. Numbers link to pull
requests.

## Unreleased

### Added

- `heavy demo` runs the offline demo from any folder. ([#5](https://github.com/pnkfluffy/heavy/pull/5))
- `heavy status`, `heavy where <cmd>`, `heavy --local <cmd>` and `heavy project add -- <cmd>` work before any
  machine is added, and each prints the next step. ([#9](https://github.com/pnkfluffy/heavy/pull/9))
- The README shows the dashboard demo: a bad merge found, bisected and reverted.
  ([#2](https://github.com/pnkfluffy/heavy/pull/2))

### Changed

- With no machine added, `heavy <cmd>` names `heavy --local <cmd>` as the first next step (it still exits 1). The
  README states the GitHub scope, the test count, how jobs run in parallel, the install step, and how Heavy runs
  your commands.
- The logo files were renamed to `assets/logo/heavy-*`, so the file names match the project name.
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
