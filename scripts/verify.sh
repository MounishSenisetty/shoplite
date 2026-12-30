#!/usr/bin/env sh
# After a few minutes of traffic: fail if any known personal data reached the log store.
set -eu
cd "$(dirname "$0")/.."
docker compose exec -T console python -m shoplite.leakcheck
