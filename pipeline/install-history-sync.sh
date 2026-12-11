#!/bin/sh
# Copy the history sync units into the account's systemd user folder. It does not enable or start them.
set -eu
umask 077

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
account_home=$(/usr/bin/python3 -B -c 'import sys; sys.path.insert(0, sys.argv[1]); from heavy_home import heavy_home; print(heavy_home())' "$root/router/remote")
units="${HISTORY_SYNC_UNIT_DIR:-$account_home/.config/systemd/user}"
mkdir -p "$units"

install_file() (
    source=$1
    dest=$2
    if [ ! -L "$dest" ] && cmp -s "$source" "$dest"; then
        chmod 600 "$dest"
        exit
    fi
    temp=$(mktemp "$dest.XXXXXX")
    trap 'rm -f "$temp"' EXIT
    install -m 600 "$source" "$temp"
    mv -f "$temp" "$dest"
)

for unit in ci-pipeline-history-sync.service ci-pipeline-history-sync.timer; do
    install_file "$root/systemd/$unit" "$units/$unit"
done
