# Security

## Trust model

`heavy` runs the command that its caller gives it on your job hosts, over SSH, as the SSH login user of each host
(the CI user). Callers are trusted: give access to `heavy` only to users and agents who may run code on every job
host. Anything that the CI user can do, a job can do. Heavy adds no sandbox.

Network exposure:

- The queue (`ciq`) listens only on a Unix socket in the user's own folder. It has no TCP listener.
- The Factory dashboard binds to `127.0.0.1` by default. It serves PR titles and job state without
  authentication. A `dashboard.bind`, `CIF_BIND` or `--host` override can expose that data on the network.
- The runner opens TCP relays on job hosts. For cross-host e2e services (`svc-up`), the runner relays the
  job's Postgres and Redis containers from `127.0.0.1` to the job host's address that the caller gives
  (`bind_ip`). The relay accepts connections only from the caller's IP addresses (`allow`) and stops with the job.
  Use it only on a private network (for example a tailnet).

## Environment variables and secrets

- **No host, or a local-only host.** `heavy <cmd>` runs on this machine with your whole environment, the same as
  typing the command yourself.
- **On a job host**, a job gets only these variables of your environment: the ones that you name with
  `-e NAME=VALUE`, and the ones that match an `env_passthrough` pattern of `routing.json`. The runner sets the rest:
  the host's `HOME`, `USER` and `SHELL`, a `PATH`, and Heavy's own `HEAVY_*` variables. Heavy never passes your own
  `HOME`, `PATH`, `PWD`, `OLDPWD`, `TMPDIR`, `TMP` or `TEMP`, nor its `HEAVY_OUTSIDE_*` and `HEAVY_<PLUG>_*`
  variables, even with `-e`.
- **Clear text on the job host.** The job host writes the job's request, with the names and values of the variables
  that you pass, in clear text to `BASE/jobs/JOB.remote/input`. `BASE` is the host's `base_dir`, by default
  `~/compute-router.noindex` in the CI user's home. The folder has mode 0700; the file inside is not private on its
  own. The host keeps the file until cleanup removes the job's folder. Anyone who can read the CI user's files on
  that host can read the values.
- **Clear text on this machine.** A `-e` value is part of the `heavy` command line, so the process list and your
  shell history can show it. To keep a value off the command line, export it and name it in `env_passthrough`.
- **Proof records** keep the names of the `-e` variables and one digest of their names and values, never the
  values.
- **Files.** Heavy does not copy `.env`, `.env.local`, `.env.*.local`, `.envrc`, `*.pem`, `*.p12`, `id_rsa*` or
  `id_ed25519*` files into the job's work tree, nor untracked `.env.*`, `*.key`, `credentials*.json` and
  `service-account*.json` files (names that end in `.example` or `.sample` excepted). You change these lists with
  `sync.never_sync_globs` and `sync.never_sync_untracked_globs` in `routing.json`. With `COMPUTE_GIT_SYNC=1`,
  tracked files on these lists still reach the host as Git objects.

## PR gate trust

The pre-merge gate (`gh-tools/pr_gate.py`) runs PR code on your job hosts. It runs a PR head only when all of
these are true:

- GitHub's ID for the enrolled `owner/repo` is the `repo_id` pinned in `system.json` (`heavy project add` reads it
  from GitHub once and writes it). A deleted repository's name can be used again by a new repository. On a different
  or missing ID, the gate logs an `ERROR` line, fetches nothing and posts no status.
- The base and head of the PR are in that repository (no forks), and the PR author is in `pushers` of
  `system.json`. Without `pushers` the gate serves nobody.
- An account in `pushers` pushed the head. Any account with write access can push to a PR branch, so the author
  alone does not decide who wrote the head. The gate reads the newest push to
  the head branch from the repository activity API (`GET /repos/OWNER/REPO/activity`, one call per new head; the
  token needs read access to the repository). If that push did not make the current head, or GitHub gives no
  pusher, the gate skips the head and logs `pusher unknown`. It reads it again after 5 minutes.

An allowed account vouches for the commits it pushes, including commits it pulled from other accounts.
Review those commits before you push. The gate remembers a known pusher until the service restarts.
To make a head from a refused pusher eligible, review it and push a new commit from an allowed account.

When the pusher is unknown or outside the allow list, the gate posts one pending status for the skipped head.
The PR stays pending until an eligible head passes. If GitHub's activity data is late, an allowed push can also
appear as pending until the next lookup.

Readers of the gate's result (`deploy.py`, the merge batch) count a `ci-cd/gate` status only when its creator is
`gate_publisher` of `system.json`, the gh login of `paths.gate_home`. Any account with write access can post that
context; its statuses are ignored. Without `gate_publisher`, no `ci-cd/gate` status counts. `heavy project add` sets
`pushers` and `gate_publisher` to your `gh` login only when the file has none, and prints both.

The self-hosted gate also checks the pusher of each branch head that it serves (the enrolled branch and its
`gate_branches`), with the same exact-commit check as a PR head. Keep write access to private gated repositories
limited to trusted accounts. The public Heavy repository's `main` branch requires 4 checks to pass: `ci-cd/gate`,
`leaks`, and `test` on Ubuntu and on macOS. GitHub-hosted runners run them. Repository admins can bypass them.

## Privileges on job hosts

### The root helper (removal of root-owned job output, priority restore, copy-in scope)

The runner does not call `rm`, `renice` or `busctl` through sudo directly. It calls one
root-owned helper at a fixed path. Install it with `router/remote/install-root-helper.sh` (run as root):

```sh
sudo sh router/remote/install-root-helper.sh --user CIUSER --job-root /path/to/runner-base \
    [--ci-slice user-UID.slice] [--copy-scope-uid CALLER_UID ...]
```

This installs, all owned by root:

| Path | Mode | Content |
| --- | --- | --- |
| `/usr/local/libexec/heavy/root-helper` | 0755 | `router/remote/heavy_root_helper.py` |
| `/etc/heavy/root-helper.json` | 0644 | `{"job_roots": [...], "ci_slice": "...", "copy_scope_uids": [...]}` |
| `/etc/sudoers.d/heavy-root-helper` | 0440 | the sudoers line below, checked with `visudo -cf` |

Each job root must be a normalized absolute path without ASCII control
characters. The installer also refuses symlinks in these paths.

The only sudoers line that the runner needs:

```
CIUSER ALL=(root) NOPASSWD: /usr/local/libexec/heavy/root-helper
```

The helper refuses to run without `SUDO_UID`, reads only its root-owned config, and checks every argument itself.
The calling user must own each configured root the helper opens. The helper opens each path one
component at a time from `/`, with no symlink (`O_NOFOLLOW`, Linux `openat2` with `RESOLVE_NO_SYMLINKS`), and then
works only through the open file descriptors, so a path that changes after the check has no effect.

| Subcommand | What it allows |
| --- | --- |
| `rm PATH` | Remove one folder `ROOT/trash/<name>`, `ROOT/tmp/trash-<name>`, `ROOT/wt/ovl-<name>` or `ROOT/ovl/ovl-<name>`. Removal uses `unlinkat` relative to open folders, never follows a link, and never enters a mount point. (Linux) |
| `renice VALUE PID` | Set the nice value `0..20` of a process whose real and effective UID is the calling user. The runner raises nice values itself with `setpriority`; the helper only restores them. (Linux, macOS) |
| `copy-scope PID` | Start the transient unit `cr-copyin-<PID>.scope` in the configured `ci_slice` for a process of the calling user or of a `copy_scope_uids` user. Used on the host where callers and CI jobs share one machine. (Linux with systemd) |

On Linux, with no helper installed, the runner refuses the privileged operations and logs
`root helper ... is not installed`.

Older sudoers rules that the runner still uses when the helper is missing (remove them after you install the helper):

- `CIUSER ALL=(root) NOPASSWD: /usr/bin/renice` (macOS): lets the CI user change the priority of any process.
  Without it (and without the helper), the runner does not lower the priority of other jobs during a pre-land run.
- `CIUSER ALL=(root) NOPASSWD: /usr/bin/busctl` on the caller host: this is root-equivalent (`busctl` can start any
  unit). The helper's `copy-scope` replaces it.

### Docker is root-equivalent

Docker jobs on Linux use the Docker daemon socket `/var/run/docker.sock` (the CI user is in the `docker` group). Any
user or job that can reach the Docker socket can start a privileged container and mount the host's `/`: this is
root on the job host. Give Docker access only on hosts where the CI user may be root, or use rootless Docker.

Per-job services:

- Linux: each `--services` job gets its own Postgres and Redis containers on `127.0.0.1` with a random password made
  for the job. The password does not appear on a command line: Postgres gets it through the Docker client's
  environment (`-e POSTGRES_PASSWORD`), and Redis reads it from a config file in a private (0700) folder that is
  removed when the service is ready.
- Cross-host e2e services (`svc-up`, used by the macOS hosts): per-job Postgres with the fixed user and password `test`/`test` and Redis with no
  password, published on `127.0.0.1` and relayed as described above. Treat them as test data only: any local user
  of the job host can connect to them.

### Job folders

Each job's root folder (its `TMPDIR`) is created with mode 0700. The cleanup reaper removes only job roots that the
CI user owns.

### Outside runner plugs (optional)

A plug (router/outside.py) is a service of another project that runs as heavy's user and serves one Unix
socket. heavy imports no code of it. heavy uses a socket only when the folder and the socket are its own user's, asks
a plug only on the queue's go, and sends the single-use ticket of its own offer with the start. heavy passes no
`HEAVY_OUTSIDE_*` or `HEAVY_<PLUG>_*` variable to a job, never asks a plug for a job whose environment has a
secret-looking name, and takes no paid offer by default. A missing, slow or broken plug means no outside start.

## Hardening points

- Use a separate, unprivileged CI user on each job host. Give it only the sudoers line of the root helper.
- Keep `~/.config/compute/` out of Git and private to the CI user. Its `system.json` names your hosts, logins and
  repositories. A checkout's `config/site.json`, `config/routing.json` and `config/system.json` name them too.
- Put credentials in the environment of the job host, not in a config file. A value that you pass with `-e` or
  `env_passthrough` is stored on the job host ([Environment variables and secrets](#environment-variables-and-secrets)).

## Report a problem

Open a private security advisory on the GitHub repository ("Security" tab, "Report a vulnerability").
Do not open a public issue for a security problem.
