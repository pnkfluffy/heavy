#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."
exec python3 dashboard/factory/server.py --sample --host 127.0.0.1 "$@"
