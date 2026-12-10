#!/bin/sh
set -eu

keep=
case "${1-}" in
  "") ;;
  --proof)
    [ -n "${2-}" ] || { printf '%s\n' 'usage: sh examples/demo/batch.sh [--proof DIR]' >&2; exit 2; }
    mkdir -p "$2"
    keep=$(cd "$2" && pwd -P)
    ;;
  *)
    printf '%s\n' 'usage: sh examples/demo/batch.sh [--proof DIR]' >&2
    exit 2
    ;;
esac

cd "$(dirname "$0")/../.."
root=$(pwd -P)
export COMPUTE_SITE_CONFIG="$root/config/site.example.json"
export GIT_AUTHOR_NAME=Demo GIT_AUTHOR_EMAIL=demo@example.invalid
export GIT_COMMITTER_NAME=Demo GIT_COMMITTER_EMAIL=demo@example.invalid
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
repo="$work/repo"
log="$work/batch.log"

git init -q -b main "$repo"
cp -R "$root/examples/demo/.ci" "$root/examples/demo/check.sh" "$repo/"
git -C "$repo" add -A
git -C "$repo" commit -qm "Add demo checks"

land() {
  git -C "$repo" checkout -q -b "$1" main
  sh -c "$2" sh "$repo"
  git -C "$repo" add -A
  git -C "$repo" commit -qm "$3"
  git -C "$repo" checkout -q main
  git -C "$repo" merge -q --no-ff -m "Merge pull request #$4 from demo/$1" "$1"
}

short() {
  git -C "$repo" rev-parse --short "$1"
}

printf '%s\n' 'Heavy demo 2: a bad merge lands on main, and Heavy finds it, reverts it and tells your agent.'
python3 pipeline/cli.py batch --repo "$repo" --state-file "$work/state.json" --out "$work/first" > "$log" 2>&1 ||
  { cat "$log"; exit 1; }
green=$(short main)
land docs 'printf "%s\n" "Demo project" > "$1/README.md"' "Describe the demo" 1
land red 'printf "%s\n" "test \"\$(sum 1 1)\" = 3" >> "$1/check.sh"' "Plant a red check" 2
land notes 'printf "%s\n" "Notes" > "$1/NOTES.md"' "Add notes" 3
printf '1. Planted: main was green at %s. Then PRs #1, #2 and #3 merged, and PR #2 adds a check that fails.\n' "$green"

cat > "$work/hook.sh" <<'SH'
printf 'hook: event=%s culprit=%s revert=%s failing=%s\n' \
  "$HEAVY_EVENT" "$HEAVY_CULPRIT" "$HEAVY_REVERT_COMMIT" "$HEAVY_FAILING_SPECS" > "$2"
printf '%s\n' "$1" >> "$2"
SH
status=0
python3 pipeline/cli.py batch --repo "$repo" --state-file "$work/state.json" --out "$work/proof" \
  --apply-revert --hook-cmd "sh $work/hook.sh {json} $work/handback.txt" >> "$log" 2>&1 || status=$?
[ "$status" = 3 ] && grep -q '^hook: event=reverted ' "$work/handback.txt" || { cat "$log"; exit 1; }
set -- $(sed -n '1s/^hook: event=\([^ ]*\) culprit=\([^ ]*\) revert=\([^ ]*\) failing=\(.*\)$/\2 \3 \4/p' "$work/handback.txt")
printf '2. Caught: the post-merge batch on main at %s went red (failing suite: %s).\n' "$(short main^)" "$3"
printf '3. Bisected: Heavy tested the merges in between and named %s, the merge of PR #2, as the culprit.\n' "$(short "$1")"
printf '4. Reverted: Heavy committed revert %s on main and ran your hook with this event:\n' "$(short "$2")"
head -n 1 "$work/handback.txt"
passed=$(cd "$repo" && sh check.sh batch)
printf '5. Green again: the full suite on main at %s says: %s\n' "$(short main)" "$passed"
if [ -n "$keep" ]; then
  cp -R "$work/proof/." "$keep/"
  printf 'Proof: %s/report.json\n' "$keep"
fi
printf '%s\n' 'Next: run the same batch on your own repository: python3 pipeline/cli.py batch --help'
