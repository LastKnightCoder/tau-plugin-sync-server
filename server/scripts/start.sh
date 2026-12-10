#!/bin/sh
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$root"
configuration=${TAU_SYNC_ENV_FILE:-$root/.env}
if [ -f "$configuration" ]; then
  set -a
  . "$configuration"
  set +a
fi
export TAU_SYNC_ADDR="${TAU_SYNC_ADDR:-127.0.0.1:8080}"
export TAU_SYNC_DATA_DIR="${TAU_SYNC_DATA_DIR:-$root/.tau-sync-data}"
mkdir -p server/bin
(cd server && CGO_ENABLED=0 go build -trimpath -o bin/tau-sync-server ./cmd/tau-sync-server)
printf '%s\n' 'Tau Sync Server is starting. Readiness endpoint: GET /readyz. Stop with Ctrl-C.'
exec "$root/server/bin/tau-sync-server"
