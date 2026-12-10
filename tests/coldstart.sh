#!/bin/sh
# Each first-contact command of tests/coldstart-cmds.tsv runs in an empty home on a fresh copy of this checkout.
# Without bubblewrap the commands share the passwd home, so that mode runs only on a fresh CI runner.
# Usage: sh tests/coldstart.sh [OUT_DIR]
set -eu
root=$(cd "$(dirname "$0")/.." && pwd -P)
cmds="$root/tests/coldstart-cmds.tsv"
out=${1:-${TMPDIR:-/tmp}/heavy-coldstart}
mkdir -p "$out"
out=$(cd "$out" && pwd -P)
min_ok=20

if command -v bwrap >/dev/null 2>&1; then
  mode=bwrap
elif [ -n "${CI-}" ]; then
  mode=home
else
  printf '%s\n' 'coldstart: install bubblewrap (bwrap). Without it the commands would share your passwd home, so this mode runs only in CI.' >&2
  exit 2
fi

box=$(mktemp -d "${TMPDIR:-/tmp}/coldstart.XXXXXX")
trap 'rm -rf "$box"' EXIT
mkdir -p "$box/home/stranger" "$box/tmp" "$box/src"
cp -R "$root" "$box/src/heavy"
printf 'stranger:x:%s:%s:stranger:/home/stranger:/bin/sh\n' "$(id -u)" "$(id -g)" > "$box/passwd"
host_path=$PATH

sandbox() {
  if [ "$mode" = bwrap ]; then
    bwrap --ro-bind /usr /usr --symlink usr/bin /bin --symlink usr/lib /lib --symlink usr/lib64 /lib64 \
      --ro-bind "$box/passwd" /etc/passwd --proc /proc --dev /dev --tmpfs /tmp \
      --bind "$box/home/stranger" /home/stranger --bind "$box/src/heavy" /home/stranger/heavy \
      --setenv HOME /home/stranger --setenv PATH /home/stranger/.local/bin:/usr/local/bin:/usr/bin:/bin --setenv TERM dumb \
      --unsetenv TMPDIR --unshare-net --unshare-pid --die-with-parent --chdir /home/stranger/heavy \
      timeout 60 sh -c "$1"
  else
    (cd "$box/src/heavy" && env -i HOME="$box/home/stranger" TMPDIR="$box/tmp" TERM=dumb \
      PATH="$box/home/stranger/.local/bin:$host_path" perl -e 'alarm 60; exec @ARGV' sh -c "$1")
  fi
}

now() {
  python3 -c 'import time; print("%.2f" % time.time())'
}

run() {
  log="$out/$1.out"
  start=$(now)
  code=0
  sandbox "$2" > "$log" 2>&1 < /dev/null || code=$?
  printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$code" "$(awk -v a="$start" -v b="$(now)" 'BEGIN { printf "%.2f", b - a }')" \
    "$(wc -l < "$log" | tr -d ' ')" "$(wc -c < "$log" | tr -d ' ')" >> "$out/scoreboard.tsv"
}

printf 'label\texit\tseconds\tlines\tbytes\n' > "$out/scoreboard.tsv"
tab=$(printf '\t')
while IFS="$tab" read -r label cmd; do
  [ -n "$label" ] || continue
  run "$label" "$cmd"
done < "$cmds"
run check-batch-paths 'sh examples/demo/batch.sh > "$HOME/batch.out" 2>&1 &&
  sh examples/demo/batch.sh --proof "$HOME/proof" >> "$HOME/batch.out" 2>&1 && cat "$HOME/batch.out" &&
  grep -oE "(^| )/[^ ]+" "$HOME/batch.out" | sed "s/^ //" > "$HOME/paths" && test -s "$HOME/paths" &&
  while read -r p; do test -e "$p" || { echo "missing after exit: $p"; exit 1; }; done < "$HOME/paths"'
awk '/^```sh$/ { inside = 1; next } /^```/ { if (inside && found) exit; inside = 0; next }
  inside { sub(/^git clone [^ ]+ && cd heavy && /, ""); sub(/^ +/, "") }
  inside && !/^git clone / && !/^cd heavy$/ { print; if ($0 == "sh examples/demo/run.sh") found = 1 }' \
  "$root/README.md" > "$box/src/heavy/try.sh"
run check-readme-try 'cat try.sh && grep -qx "sh examples/demo/run.sh" try.sh && grep -qx "sh examples/demo/batch.sh" try.sh &&
  grep -qx "sh examples/demo/fleet.sh" try.sh && sh -eu try.sh'
awk '/^### Your own repo / { found = 1 } found && /^```sh$/ { inside = 1; next } inside && /^```/ { exit } inside' \
  "$root/README.md" > "$box/src/heavy/own.sh"
run check-readme-own-repo 'mkdir -p "$HOME/code/myapp" && git init -q "$HOME/code/myapp" &&
  printf "test:\n\t@echo toy tests ok\n" > "$HOME/code/myapp/Makefile" && git -C "$HOME/code/myapp" add Makefile &&
  git -C "$HOME/code/myapp" -c user.name=t -c user.email=t@example.invalid commit -qm start && cat own.sh && sh -eu own.sh'
run check-hooks-unknown 'code=0; sh examples/demo/hooks.sh nope || code=$?; echo "exit $code"; [ "$code" = 2 ]'
run check-dashboard-port 'python3 dashboard/factory/server.py --help | grep -e "--port PORT" || exit 1
  python3 dashboard/factory/server.py --port 43009 > "$HOME/port.log" 2>&1 & pid=$!; sleep 4;
  python3 -c "import urllib.request as u; print(u.urlopen(\"http://127.0.0.1:43009/\", timeout=30).status)"; rc=$?;
  kill $pid; cat "$HOME/port.log"; exit $rc'
page() {
  label=$1
  shift
  run "$label" "$* > \"\$HOME/$label.log\" 2>&1 & pid=\$!; sleep 4;
    python3 -c 'import urllib.request as u; print(u.urlopen(\"http://127.0.0.1:43002/\", timeout=30).read().decode())'; rc=\$?;
    kill \$pid; cat \"\$HOME/$label.log\"; exit \$rc"
}
page check-page-empty 'python3 dashboard/factory/server.py'
page check-page-sample 'python3 dashboard/factory/server.py --sample'
page check-page-demo 'sh examples/demo/dashboard.sh'
page check-page-data 'touch "$HOME/jobs.log"; CIF_HEAVY_LOG="$HOME/jobs.log" python3 dashboard/factory/server.py'
column -t -s "$tab" "$out/scoreboard.tsv"

code() {
  awk -F'\t' -v label="$1" '$1 == label { print $2 }' "$out/scoreboard.tsv"
}

fail=0
check() {
  name=$1
  shift
  if "$@"; then
    printf 'ok    %s\n' "$name"
  else
    printf 'FAIL  %s\n' "$name"
    fail=1
  fi
}

run_lines=$(wc -l < "$out/01-demo-run.out" | tr -d ' ')
json_lines=$(grep -cE '^[[:space:]]*([][{}]|"[^"]*":)' "$out/01-demo-run.out" || true)
dash_errors=$(grep -ciE 'error|errno|traceback|no such file|gh_token|denied' "$out/15-factory.out" || true)
dash_logs=$(grep -E '^[0-9][0-9]:[0-9][0-9]:[0-9][0-9] ' "$out/15-factory.out" | grep -vc 'listening on' || true)
noticed() {
  [ "$(code check-echo-before-add)" = 0 ] && [ "$(wc -l < "$1" | tr -d ' ')" -eq 3 ] && grep -qx hello "$1" &&
    grep -qx '\[heavy\] no host added: `heavy <cmd>` runs here directly as your user, with no SSH. `heavy host add` adds machines. This notice shows once.' "$1"
}
hostless() {
  for label in "$@"; do
    [ "$(code "$label")" = 0 ] && grep -q 'heavy host add' "$out/$label.out" || return 1
  done
}
passed=$(awk -F'\t' 'NR > 1 && $1 ~ /^[0-9]/ && $2 == 0' "$out/scoreboard.tsv" | wc -l | tr -d ' ')
total=$(grep -c '^[0-9]' "$cmds")

check 'heavy --version exits 0' [ "$(code 08-heavy-version)" = 0 ]
check 'ciq/ciq.py --help exits 0' [ "$(code 16-ciq-help)" = 0 ]
check "examples/demo/run.sh exits 0" [ "$(code 01-demo-run)" = 0 ]
check "examples/demo/run.sh prints 12 lines or fewer ($run_lines)" [ "$run_lines" -le 12 ]
check "examples/demo/run.sh prints no raw JSON lines ($json_lines)" [ "$json_lines" -eq 0 ]
check 'examples/demo/batch.sh exits 0' [ "$(code 02-demo-batch)" = 0 ]
check 'every path that examples/demo/batch.sh prints exists after it exits' [ "$(code check-batch-paths)" = 0 ]
check 'dashboard/factory/server.py answers HTTP 200' grep -q '^200 ' "$out/15-factory.out"
check "dashboard/factory/server.py starts with no error lines ($dash_errors)" [ "$dash_errors" -eq 0 ]
check "dashboard/factory/server.py logs nothing but its address at start ($dash_logs)" [ "$dash_logs" -eq 0 ]
check 'dashboard/factory/server.py --help names --port' grep -q -- '--port' "$out/20-factory-help.out"
sample='python3 dashboard/factory/server.py --sample'
empty_page() {
  [ "$(code check-page-empty)" = 0 ] && grep -qx "Sample fleet: $sample" "$out/15-factory.out" &&
    grep -q '<section id="empty" aria-labelledby="emptyTitle"><h2 id="emptyTitle">No machines yet</h2>' "$out/check-page-empty.out" &&
    grep -q "<code id=\"sampleCmd\">$sample</code>" "$out/check-page-empty.out"
}
sample_page() {
  for label in "$@"; do
    [ "$(code "$label")" = 0 ] && grep -q 'listening on http://127.0.0.1:43002/' "$out/$label.out" &&
      grep -q '<p class="fleet">Sample fleet: recorded data' "$out/$label.out" && grep -q '"jobs":\[{' "$out/$label.out" &&
      ! grep -q '<section id="empty"' "$out/$label.out" || return 1
  done
}
live_page() {
  [ "$(code check-page-data)" = 0 ] && ! grep -q -e '<p class="fleet"' -e '<section id="empty"' "$out/check-page-data.out"
}
check 'with no Heavy job logged, the dashboard names the --sample command at start and in the empty state of its page' empty_page
check 'server.py --sample and examples/demo/dashboard.sh serve the recorded sample fleet on port 43002 and say so' \
  sample_page check-page-sample check-page-demo
check 'with a Heavy job log, the dashboard page has no empty or sample line' live_page
check 'dashboard/factory/server.py --help names --sample' grep -q -- '--sample' "$out/20-factory-help.out"
check 'with no config, the Dashboard line of heavy names the --sample command' \
  grep -q "^Dashboard: $sample " "$out/06-heavy-noargs.out"
check 'heavy with no command prints the short help and exits 0' sh -c '[ "$1" = 0 ] && grep -q "heavy demo" "$2"' sh \
  "$(code 06-heavy-noargs)" "$out/06-heavy-noargs.out"
check 'heavy demo runs the offline demo' sh -c '[ "$1" = 0 ] && grep -q "gate passed" "$2"' sh \
  "$(code 19-heavy-demo)" "$out/19-heavy-demo.out"
check 'before heavy host add, heavy echo runs here and prints hello and one notice line that names heavy host add' \
  noticed "$out/check-echo-before-add.out"
check 'before heavy host add, a second heavy echo prints only hello' sh -c \
  '[ "$1" = 0 ] && [ "$(cat "$2")" = hello ]' sh "$(code check-echo-again)" "$out/check-echo-again.out"
check './bin/heavy --version from another folder prints the line of heavy --version' sh -c \
  '[ "$1" = 0 ] && cmp -s "$2" "$3"' sh "$(code check-bin-heavy)" "$out/check-bin-heavy.out" "$out/08-heavy-version.out"
check 'examples/demo/fleet.sh picks the idle host before and after the load flips, in 25 lines or fewer' sh -c \
  '[ "$1" = 0 ] && [ "$(wc -l < "$2")" -le 25 ] && [ "$(grep -o "^Heavy picks mini-[ab]" "$2" | tr "\n" " ")" = \
  "Heavy picks mini-b Heavy picks mini-a " ]' sh "$(code 22-demo-fleet)" "$out/22-demo-fleet.out"
check 'before heavy host add, heavy -q prints only the output of the command and exits with its code' sh -c \
  '[ "$1" = 0 ] && [ "$(cat "$2")" = quiet ]' sh "$(code check-exit-before-add)" "$out/check-exit-before-add.out"
check 'with no machine, status, where and project add exit 0 and name heavy host add' \
  hostless 09-heavy-status 10-heavy-where 14-project-add
check 'with no queue, ciq status says so, names the next step and exits 0' sh -c \
  '[ "$1" = 0 ] && grep -q "no ciq queue on this machine yet" "$2" && grep -q "^next: " "$2"' sh \
  "$(code 17-ciq-status)" "$out/17-ciq-status.out"
check 'hooks.sh with no tool prints what it is and how to call it, and exits 0' sh -c \
  '[ "$1" = 0 ] && grep -q "post-merge batch" "$2" && grep -q "^usage: " "$2"' sh \
  "$(code 18-hooks-usage)" "$out/18-hooks-usage.out"
check 'hooks.sh with an unknown tool exits 2' [ "$(code check-hooks-unknown)" = 0 ]
check 'the README quick start commands exit 0' [ "$(code check-readme-try)" = 0 ]
check 'the README commands for your own repository link heavy, run make test, gate and preview the PR gate' sh -c \
  '[ "$1" = 0 ] && [ "$(grep -cx "toy tests ok" "$2")" = 3 ] && [ "$(grep -c "^gate green: 1 check passed" "$2")" = 2 ] &&
  grep -q "^once it is on [a-z]*, this result would post: ci-cd/gate success on " "$2"' sh \
  "$(code check-readme-own-repo)" "$out/check-readme-own-repo.out"
check 'dashboard/factory/server.py --port PORT is in --help and serves there' [ "$(code check-dashboard-port)" = 0 ]
local_only_added() {
  [ "$(code 11-host-add)" = 0 ] && [ "$(wc -l < "$1")" -eq 3 ] &&
    sed -n 1p "$1" | grep -q 'local-only host: `heavy <cmd>` runs here directly as your user, with no SSH' &&
    sed -n 2p "$1" | grep -q '^next: ' && sed -n 3p "$1" | grep -q '`heavy host add` again' &&
    ! grep -q -e 'fix:' -e '\.ssh' "$1"
}
added_again() {
  [ "$(code check-host-add-again)" = 0 ] && grep -q '^  fix: ' "$1" &&
    sed -n 1p "$1" | grep -q '^already added (local-only): `heavy <cmd>` runs here directly as your user, with no SSH$'
}
check 'heavy host add with no SSH server adds a local-only host in 3 lines, with no fix line and no ~/.ssh path' \
  local_only_added "$out/11-host-add.out"
check 'heavy host add again on a local-only host exits 0 and lists the SSH fix' \
  added_again "$out/check-host-add-again.out"
local_run() {
  for label in "$@"; do
    [ "$(code "$label")" = 0 ] && [ "$(cat "$out/$label.out")" = hello ] || return 1
  done
}
check 'on a local-only host, heavy echo and heavy --local echo print only the output of the command' \
  local_run 12-heavy-echo 13-heavy-local-echo
check 'after heavy project add writes a starter, heavy gate runs its check here and is green' sh -c \
  '[ "$1" = 0 ] && grep -qx "toy tests ok" "$2" && grep -q "^gate green: 1 check passed" "$2"' sh \
  "$(code 21-gate)" "$out/21-gate.out"
check "first-contact commands that exit 0: $passed of $total (at least $min_ok)" [ "$passed" -ge "$min_ok" ]
if [ "$fail" != 0 ]; then
  for label in 01-demo-run 02-demo-batch 06-heavy-noargs 08-heavy-version 09-heavy-status check-echo-before-add \
    check-echo-again check-bin-heavy 22-demo-fleet check-exit-before-add 11-host-add 12-heavy-echo \
    13-heavy-local-echo check-host-add-again 14-project-add 21-gate \
    15-factory 16-ciq-help 17-ciq-status 18-hooks-usage 19-heavy-demo check-batch-paths check-readme-try \
    check-readme-own-repo check-dashboard-port check-page-empty check-page-sample check-page-demo check-page-data; do
    printf '\n== %s (exit %s)\n' "$label" "$(code "$label")"
    tail -n 20 "$out/$label.out" | cut -c 1-400
  done
fi
exit "$fail"
