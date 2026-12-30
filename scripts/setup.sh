#!/usr/bin/env sh
# Writes .env with fresh random secrets. Never overwrites an existing one.
set -eu
cd "$(dirname "$0")/.."
[ -e .env ] && { echo ".env already exists"; exit 0; }
umask 077
printf 'POSTGRES_PASSWORD=%s\nSAFESTREAM_HMAC_KEY=%s\n' "$(openssl rand -hex 16)" "$(openssl rand -hex 32)" > .env
echo "wrote .env"
