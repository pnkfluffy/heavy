#!/bin/sh
set -eu

[ "$#" = 0 ] || { printf '%s\n' 'usage: sh examples/demo/fleet.sh' >&2; exit 2; }
cd "$(dirname "$0")/../.."
root=$(pwd -P)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

where() {
  step="$work/$1"
  shift
  python3 -B "$root/examples/demo/fleet.py" "$step" "$@" > "$step.out" 2> "$step.err" &&
    grep -q '^not Pro: ' "$step.out" || { cat "$step.out" "$step.err" >&2; exit 1; }
  tail -n 1 "$step.out" | sed 's/^/   /'
}

printf '%s\n' 'Heavy demo 3: Heavy picks one of two hosts by idle CPU and by what each host has, with no SSH.'
printf '%s\n' 'Hosts a and b are simulated (8 cores each): the demo sets their numbers, and Heavy'"'"'s own code picks.'
printf '%s\n' '1. a has 6 busy cores, b has 2. `heavy where make test` prints its pick:'
where 1 6 2 a where make test
printf '%s\n' '2. Now a has 1 busy core and b has 7. The pick moves to a:'
where 2 1 7 a where make test
printf '%s\n' '3. The load of step 1 again, but only a has Java. `heavy where --needs java make test` picks:'
where 3 6 2 a where --needs java make test
printf '%s\n' '"2 cpus" is the job'"'"'s CPU request: Heavy'"'"'s default for a command with no cpu_weights rule.'
printf '%s\n' 'Each `heavy where` ran in a temporary home, ran no job, used no SSH and left this machine out.'
printf '%s\n' 'Next: add a real second host: heavy host add mini me@mini.local  (see Add machines in README.md)'
