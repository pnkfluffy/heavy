#!/bin/sh
# Deploy ciq from a commit of this repo: build a release folder, switch `current`, restart the service.
# usage: deploy.sh [commit]                      (releases stay on disk)
#        deploy.sh --rollback RELEASE [REASON]   switch back to releases/RELEASE (no build, no gate)
#        deploy.sh --callers [RELEASE]           put releases/RELEASE (default: current) on every caller
# The service is the one of this host: launchd `org.example.ciq` on a Mac, the systemd user unit
# `ciq.service` on Linux. A host that has no queue service (a caller only) gets the release and no restart.
# Callers (deploy.conf CALLERS: ssh aliases of the hosts whose heavy imports a CIQ client) get the same release over
# ssh after this host switched: the release folder, its sha256 manifest checked on the caller, py_compile, then the
# no-restart switch. A caller needs no GitHub access. A deploy or rollback refuses when this host's router or any
# caller's router does not take the release's protocol, or a caller does not answer (the pair check, ciq.py
# pair-check), and prints the order to follow. CIQ_PAIR_OVERRIDE=<owner message id> overrides; the log keeps the id.
# ROUTER_HEAVY=<path>: this host's router heavy.py (default: the router release of this user). CIQ_CALLERS overrides
# CALLERS for one run.
# CIQ_NO_RESTART=1: no restart on any host (the release changes only the client module).
# CIQ_DIR=<folder> with CIQ_UNIT=<unit>: another instance on this host (the shadow queue: ciq-shadow.service).
set -eu
# the queue folder holds job command lines: folders 0700, files 0600
umask 077
REPO="$(cd "$(dirname "$0")" && pwd)"
ROUTER_REL=.local/share/compute-router-repo/current/router/heavy.py
SSH="ssh -o BatchMode=yes -o ConnectTimeout=15"
MODULES="ciq.py ciq_rules.py ciq_client.py ciq_scoreboard.py ciq_site.py sampler.py ciq_move.py ciq_feed.py ciq_compare.py fseventsd_watch.py overflow.py heavy_home.py"
refuse_pair() {    # $1: why. CIQ_PAIR_OVERRIDE=<owner message id> lets the deploy go on and logs the id
  case "${CIQ_PAIR_OVERRIDE:-}" in
    ''|*[!0-9]*) echo "$1; refused. CIQ_PAIR_OVERRIDE=<owner message id> overrides the pair check" >&2; exit 1 ;;
  esac
  echo "$1; overridden: owner $CIQ_PAIR_OVERRIDE" >&2
  PAIR_NOTE=" pair override owner $CIQ_PAIR_OVERRIDE"
}
pair_check() {     # $1: the release folder that becomes current, $2: a router heavy.py, $3: whose router
  if [ ! -s "$2" ]; then
    echo "pair check: no router release for $3; not checked" >&2
    return 0
  fi
  /usr/bin/python3 "$REPO/ciq.py" pair-check "$1/ciq.py" "$2" >&2 || refuse_pair "pair check failed for $3"
}
callers_check() {  # $1: the release folder; every caller answers and its router takes the release's protocol
  for CALLER in $CALLERS; do
    if ! $SSH "$CALLER" true </dev/null; then
      refuse_pair "caller $CALLER does not answer over ssh; its client would stay on $(caller_release "$CALLER")"
      continue
    fi
    $SSH "$CALLER" "cat $ROUTER_REL 2>/dev/null" </dev/null > "$BASE/caller-heavy.$$" || true
    pair_check "$1" "$BASE/caller-heavy.$$" "caller $CALLER (client $(caller_release "$CALLER"))"
    rm -f "$BASE/caller-heavy.$$"
  done
}
caller_release() {
  $SSH "$1" "readlink .local/share/ciq/current 2>/dev/null || echo none" </dev/null 2>/dev/null || echo unknown
}
manifest() {       # sha256 and path of every file of a release folder, sorted
  /usr/bin/python3 - "$1" <<'PY'
import hashlib, os, sys
root = sys.argv[1]
rows = []
for folder, dirs, files in os.walk(root):
    dirs[:] = [name for name in dirs if name != "__pycache__"]
    for name in files:
        path = os.path.join(folder, name)
        with open(path, "rb") as stream:
            rows.append("%s  %s" % (hashlib.sha256(stream.read()).hexdigest(), os.path.relpath(path, root)))
print("\n".join(sorted(rows)))
PY
}
compile_modules() {   # $1: a release folder; the modules of the queue must compile (ciq_compare.py is optional)
  set --  "$1"
  for NAME in $MODULES; do
    if [ -f "$1/$NAME" ]; then
      set -- "$@" "$1/$NAME"
    elif [ "$NAME" != ciq_compare.py ] && [ "$NAME" != heavy_home.py ]; then
      echo "the source has no $NAME" >&2; return 1
    fi
  done
  shift
  /usr/bin/python3 -m py_compile "$@"
}
ship_callers() {   # $1: deploy | rollback. Puts releases/$COMMIT on every caller; each caller checks and switches
  manifest "$BASE/releases/$COMMIT" > "$BASE/manifest.$$"
  for CALLER in $CALLERS; do
    IN=".local/share/ciq/incoming.$COMMIT"
    $SSH "$CALLER" "mkdir -p .local/share/ciq && cat > .local/share/ciq/receive.sh" < "$REPO/deploy.sh" &&
      tar -C "$BASE/releases/$COMMIT" -cf - . | $SSH "$CALLER" "rm -rf $IN && mkdir -p $IN && tar -xf - -C $IN" &&
      READBACK="$($SSH "$CALLER" "/bin/sh .local/share/ciq/receive.sh --receive $COMMIT $1" < "$BASE/manifest.$$")" ||
      { rm -f "$BASE/manifest.$$"; echo "caller $CALLER did not take $COMMIT; its old release stays" >&2; exit 1; }
    echo "caller $CALLER: $READBACK"
  done
  rm -f "$BASE/manifest.$$"
}
go_live() {        # $1: deploy | rollback, $2: the reason (optional); COMMIT names releases/$COMMIT
  PREV="$(readlink "$BASE/current" 2>/dev/null || true)"
  # os.replace swaps the link in one step and does not follow it (mv would move the new link into the old release)
  /usr/bin/python3 - "$BASE" "releases/$COMMIT" <<'PY'
import os, sys
base, target = sys.argv[1], sys.argv[2]
tmp = os.path.join(base, "current.new.%d" % os.getpid())
os.symlink(target, tmp)
os.replace(tmp, os.path.join(base, "current"))
PY
  [ "$(readlink "$BASE/current")" = "releases/$COMMIT" ] || { echo "the current link did not move" >&2; exit 1; }
  echo "$(date '+%Y-%m-%dT%H:%M:%S%z') $1 $COMMIT (previous: ${PREV:-none})${2:+ $2}${PAIR_NOTE:-}" >> "$BASE/deploys.log"
  # CIQ_NO_RESTART=1: the release changes only the client module; new heavy processes import it, the service keeps running
  UNIT="${CIQ_UNIT:-ciq.service}"
  if [ "${CIQ_NO_RESTART:-0}" = 1 ]; then
    :
  elif [ "$(uname -s)" = Darwin ]; then
    launchctl kickstart -k "gui/$(id -u)/org.example.ciq" 2>/dev/null || true
  elif systemctl --user is-enabled --quiet "$UNIT" 2>/dev/null; then
    # the service saves its state at SIGTERM and loads it at the start; waiting clients connect again at once
    systemctl --user restart "$UNIT"
  else
    echo "no queue service on this host ($UNIT is not enabled): release switched, nothing restarted" >&2
  fi
  sleep 2
  LIVE="$(CIQ_DIR="$BASE" /usr/bin/python3 "$BASE/current/ciq.py" version 2>/dev/null || true)"
  [ "$1" = rollback ] && DONE="rolled back to" || DONE=deployed
  echo "$DONE $COMMIT; previous ${PREV:-none}; the service answers: ${LIVE:-nothing}"
}
if [ "${1:-}" = --receive ]; then         # on a caller, from ship_callers: incoming.COMMIT and the manifest on stdin
  COMMIT="${2:?usage: deploy.sh --receive RELEASE [deploy|rollback]}"
  BASE="$REPO"                             # ship_callers puts this script into the caller's CIQ folder
  IN="$BASE/incoming.$COMMIT"
  cat > "$IN.manifest"
  manifest "$IN" > "$IN.got"
  if ! cmp -s "$IN.manifest" "$IN.got" || ! compile_modules "$IN"; then
    rm -rf "$IN" "$IN.manifest" "$IN.got"
    echo "$COMMIT does not match its manifest or does not compile here; the old release stays" >&2
    exit 1
  fi
  mkdir -p "$BASE/releases"
  if [ -d "$BASE/releases/$COMMIT" ]; then
    rm -rf "$IN"
    manifest "$BASE/releases/$COMMIT" > "$IN.got"
    cmp -s "$IN.manifest" "$IN.got" ||
      { rm -f "$IN.manifest" "$IN.got"; echo "releases/$COMMIT here differs from its manifest" >&2; exit 1; }
  else
    mv "$IN" "$BASE/releases/$COMMIT"
  fi
  rm -f "$IN.manifest" "$IN.got"
  CIQ_NO_RESTART=1 go_live "${3:-deploy}" "shipped by the controller" >&2
  echo "current $(readlink "$BASE/current") $(cat "$BASE/current/COMMIT_FULL" 2>/dev/null || cat "$BASE/current/COMMIT")"
  exit 0
fi
account_home="$(/usr/bin/python3 -B -c 'import sys; sys.path.insert(0, sys.argv[1]); from heavy_home import heavy_home; print(heavy_home())' "$REPO")"
BASE="${CIQ_DIR:-$account_home/.local/share/ciq}"
ROUTER_HEAVY="${ROUTER_HEAVY:-$account_home/$ROUTER_REL}"
# ORIGIN and SOURCE_REF: the repository and branch of the queue source; CALLERS (deploy.conf; template deploy.conf.example)
. "$REPO/deploy.conf"
CALLERS="${CIQ_CALLERS-${CALLERS:-}}"
if [ "${1:-}" = --callers ]; then
  COMMIT="${2:-$(readlink "$BASE/current" | sed 's#^releases/##')}"
  [ -f "$BASE/releases/$COMMIT/ciq.py" ] || { echo "no release $COMMIT in $BASE/releases" >&2; exit 1; }
  callers_check "$BASE/releases/$COMMIT"
  ship_callers deploy
  exit 0
fi
if [ "${1:-}" = --rollback ]; then
  COMMIT="${2:?usage: deploy.sh --rollback RELEASE [REASON]}"
  [ -f "$BASE/releases/$COMMIT/ciq.py" ] || { echo "no release $COMMIT in $BASE/releases" >&2; exit 1; }
  pair_check "$BASE/releases/$COMMIT" "$ROUTER_HEAVY" "this host"
  callers_check "$BASE/releases/$COMMIT"
  go_live rollback "${3:-}"
  ship_callers rollback
  exit 0
fi
CANDIDATE="$(git -C "$REPO" rev-parse "${1:-HEAD}^{commit}")"
COMMIT="$(git -C "$REPO" rev-parse --short=12 "$CANDIDATE")"    # the release folder name only
[ -z "$(git -C "$REPO" status --porcelain)" ] || { echo "the repo has changes that are not committed" >&2; exit 1; }
SOURCE_HEAD="$(git -C "$REPO" ls-remote --exit-code "$ORIGIN" "$SOURCE_REF" | cut -f1)"
[ "$CANDIDATE" = "$SOURCE_HEAD" ] || { echo "candidate is not CIQ source HEAD" >&2; exit 1; }
# the required pre-merge check `ci-cd/gate` must be green on the candidate. The controller (Linux, linux1)
# deploys first and checks it; a Mac client release follows the ref that the controller verified (its gh login has
# no access to the private repository).
if [ "$(uname -s)" = Linux ]; then
  GATE_REPO="$(printf '%s\n' "$ORIGIN" | sed -n 's#^https://github\.com/\([^/]*/[^/]*\)\.git$#\1#p')"
  GATE_STATE="$(gh api "repos/$GATE_REPO/commits/$CANDIDATE/status" \
    --jq '[.statuses[] | select(.context == "ci-cd/gate")][0].state // "missing"' 2>/dev/null)" || GATE_STATE=unreadable
  [ "$GATE_STATE" = success ] ||
    { echo "candidate $CANDIDATE is not green: ci-cd/gate is ${GATE_STATE:-unreadable}" >&2; exit 1; }
fi
if [ -f "$BASE/current/COMMIT_FULL" ]; then
  CURRENT="$(cat "$BASE/current/COMMIT_FULL")"
elif [ -f "$BASE/current/COMMIT" ]; then
  CURRENT="$(cat "$BASE/current/COMMIT")"      # a release from before COMMIT_FULL
fi
if [ -n "${CURRENT:-}" ]; then
  git -C "$REPO" merge-base --is-ancestor "$CURRENT" "$CANDIDATE" ||
    { echo "candidate does not descend from live CIQ $CURRENT" >&2; exit 1; }
fi
mkdir -p "$BASE/releases"
chmod 700 "$BASE"          # a folder made before the umask above may be wider
REL="$BASE/releases/$COMMIT"
if [ ! -d "$REL" ]; then
  mkdir "$REL.tmp.$$"
  # the full verified hash: a tag or branch named like the short hash cannot take its place
  git -C "$REPO" archive "$CANDIDATE" | tar --exclude=heavy_home.py -xf - -C "$REL.tmp.$$"
  git -C "$REPO" show "$CANDIDATE:router/remote/heavy_home.py" > "$REL.tmp.$$/heavy_home.py"
  compile_modules "$REL.tmp.$$"
  # Check the candidate against the current policy before switching releases.
  if [ -f "$BASE/policy.json" ]; then
    /usr/bin/python3 "$REL.tmp.$$/ciq_rules.py" check-policy "$BASE/policy.json" >&2 ||
      { echo "policy.json breaks the rule registry of $COMMIT" >&2; rm -rf "$REL.tmp.$$"; exit 1; }
  fi
  echo "$COMMIT" > "$REL.tmp.$$/COMMIT"
  echo "$CANDIDATE" > "$REL.tmp.$$/COMMIT_FULL"
  mv "$REL.tmp.$$" "$REL"
fi
# Release replay checks the latest 30 minutes and the saved peaks before switching current.
# REPLAY_GATE (deploy.conf): enforce stops the deploy, warn prints the table; CIQ_REPLAY_GATE overrides it.
REPLAY_GATE="${CIQ_REPLAY_GATE:-${REPLAY_GATE:-warn}}"
if [ "$REPLAY_GATE" = off ]; then
  echo "release replay: off"
else
  DEPLOY_LOG="$(mktemp -d "${TMPDIR:-/tmp}/ciq-deploy.$COMMIT.XXXXXX")"
  REPLAY_LOG="$DEPLOY_LOG/replay-gate.txt"
  REPLAY_RC=0
  nice /usr/bin/python3 -Bu "$REL/ciq_compare.py" preflight "$BASE/current" "$REL" "$BASE" > "$REPLAY_LOG" 2>&1 ||
    REPLAY_RC=$?
  cat "$REPLAY_LOG"
  echo "release replay log: $REPLAY_LOG"
  if [ "$REPLAY_RC" -ne 0 ]; then
    if [ "$REPLAY_RC" -eq 1 ]; then
      WHY="the candidate did not meet the replay checks"
    else
      WHY="the replay could not complete (exit $REPLAY_RC)"
    fi
    [ "$REPLAY_GATE" != enforce ] || { echo "release replay: $WHY" >&2; exit 1; }
    echo "release replay (warn): $WHY; deploy continues" >&2
  fi
fi
pair_check "$REL" "$ROUTER_HEAVY" "this host"
callers_check "$REL"
go_live deploy
ship_callers deploy
