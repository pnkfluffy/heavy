#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."
port=${PORT:-43003}
printf 'Sample Factory dashboard from a recorded replay (no live data): http://127.0.0.1:%s/\n' "$port"
printf '%s\n' 'Press Ctrl-C to stop.'
CIF_REPLAY="$PWD/examples/demo/dashboard-replay.json" PORT=$port exec python3 dashboard/factory/server.py --host 127.0.0.1
