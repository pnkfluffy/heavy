# Security

## Trust model

`heavy` runs the command that its caller gives it on other hosts, over SSH, as the CI user of each host.
Callers are trusted: give access to `heavy` only to users and agents who may run code on every job host.
A job runs as the CI user. Anything that the CI user can do, a job can do.

Network exposure:

- The queue (`ciq`) listens only on a Unix socket in the user's own folder. It has no TCP listener.
- The Factory dashboard binds to `127.0.0.1` by default. It serves PR titles and job state without
  authentication. A `dashboard.bind`, `CIF_BIND` or `--host` override can expose that data on the network.
- The runner opens TCP relays on job hosts. For cross-host e2e services (`svc-up`), the runner relays the
  job's Postgres and Redis containers from `127.0.0.1` to the job host's address that the caller gives
  (`bind_ip`). The relay accepts connections only from the caller's IP addresses (`allow`) and stops with the job.
  Use it only on a private network (for example a tailnet).

## PR gate trust

The pre-merge gate (`gh-tools/pr_gate.py`) runs PR code on your job hosts. It runs a PR head only when all of
these are true:

- GitHub's ID for the enrolled `owner/repo` is the `repo_id` pinned in `system.json` (`heavy project add` reads it
  from GitHub once and writes it). A deleted repository's name can be used
  again by a new repository. On a different or missing ID the gate logs an `ERROR` line, fetches nothing and
  posts no status.
- The base and head of the PR are in that repository (no forks), and the PR author is in `pushers` of
  `system.json`. Without `pushers` the gate serves nobody.
- An account in `pushers` pushed the head. Any account with write access can
  push to a PR branch, so the author alone does not decide who wrote the head. The gate reads the newest push to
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
limited to trusted accounts. The public Heavy repository's main branch requires an approved PR
and the GitHub Actions `ci-cd/gate` check. GitHub-hosted runners run that check.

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

### `-e` values on job hosts

A job gets only the variables that you name with `-e NAME=VALUE` or with `env_passthrough` in `routing.json`.

- Heavy sends the values over the SSH connection. On the job host, the runner gives them to the job through pipes
  and writes them to no file. The job folder `~/compute-router.noindex/jobs/<id>.remote/` keeps the command and
  the file list in `input` (mode 0600), without the values. This is true when the command passes, fails, or stops
  on a signal, and when the caller stops.
- While the command runs, the values are in the environment of its processes. The CI user and root on the job host
  can read that environment, for example in `/proc/<pid>/environ` on Linux or with `ps eww` on macOS.
- If the command prints a value, the value is in the job log on the job host and in the output on the caller.
- Heavy versions before this change wrote the values into `input`. That file stays until the cleanup removes the
  job folder. To remove a value sooner, delete the job's `input` file on the job host after the job ends. Heavy then
  cannot list that job's proof files. A plain checkout install puts no `cleanup.py` in the runner's cleanup path,
  so pre-upgrade `input` files stay until you remove them.

### Files that never sync

Heavy syncs the tracked files of a Git work tree, plus its untracked files that Git does not ignore. In a folder
without Git, it syncs all files except `node_modules`, `.git`, `dist` and `.turbo` folders.

Heavy never syncs a file that Git does not track when the file has one of these names, in any folder:

- `.env`, `.env.*`, `.envrc`, `.npmrc`, `.netrc`, `.git-credentials`, `.pypirc`, `kubeconfig`
- any file in a `.kube` folder, `.docker/config.json`, `.aws/credentials`, `.aws/config`, `.gem/credentials`
- `id_rsa*`, `id_ed25519*`, `id_ecdsa*`, `*.pem`, `*.key`, `*.p12`, `*.pfx`
- `credentials*.json`, `service-account*.json`

This check skips a name that ends in `.example` or `.sample` (for example `.env.example`). The list is built in
(`CREDENTIAL_GLOBS` in `router/git_seed_common.py`), and config cannot remove a name from it.
`sync.never_sync_untracked_globs` adds names. In a folder without Git, `sync.untracked_allow_paths` names exact paths
that sync anyway. The rsync file list and the files that a command names in an ignored folder use the same check.
Credential files synced by earlier versions stay in existing host copies until the next sync of that work tree.

For tracked files, only `sync.never_sync_globs` applies (default: `.env`, `.env.local`, `.env.*.local`, `.envrc`,
`*.pem`, `*.p12`, `id_rsa*`, `id_ed25519*`). The file list leaves out a match. A job copy seeded from Git history
refuses a commit that tracks a match (exit 75). Git metadata sync (`COMPUTE_GIT_SYNC=1`) sends the index and its file
contents and does not check the list. Projects often track a `.npmrc` or a test key that their tests need, so the
built-in list does not apply to tracked files. Do not commit a credential: Git already shares it with everyone who
can read the repository.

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
- Put credentials in the environment of the job host, not in a config file.

## Report a problem

Open a private security advisory on the GitHub repository ("Security" tab, "Report a vulnerability").
Do not open a public issue for a security problem.
