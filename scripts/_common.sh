#!/usr/bin/env bash
# Shared helpers for experiment + reconcile scripts.
set -euo pipefail

# Load .env so all hard-coded values come from one place.
_REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [ -f "${_REPO_ROOT}/.env" ]; then
  set -a; . "${_REPO_ROOT}/.env"; set +a
fi

GATEWAY_URL="${GATEWAY_URL:-http://localhost:${GATEWAY_PORT:-8080}}"
CONNECT_URL="${CONNECT_URL:-http://localhost:${CONNECT_PORT:-8083}}"
TENANT_ID="${TENANT_ID:-tenant42}"
MONGO_DB="${MONGO_DB:-tenant_db}"
PG_DB="${PG_DB:-tenant_db}"
PG_USER="${PG_USER:-postgres}"

post_order() {
  curl -fsS -X POST -H 'content-type: application/json' \
    --data "{\"total_cents\": $((RANDOM % 50000 + 100))}" \
    "$GATEWAY_URL/orders"
}

# Wait until cond returns 0, or fail after $1 seconds.
wait_for() {
  local timeout="$1"; shift
  local deadline=$(( $(date +%s) + timeout ))
  while (( $(date +%s) < deadline )); do
    if "$@"; then return 0; fi
    sleep 1
  done
  echo "wait_for timeout after ${timeout}s: $*" >&2
  return 1
}

gateway_ready() { curl -fsS "$GATEWAY_URL/healthz" >/dev/null; }
connect_ready() { curl -fsS "$CONNECT_URL/" >/dev/null; }

# Shared experiment prelude: wait for gateway+connect, then full reset.
setup() {
  wait_for 30 gateway_ready
  wait_for 60 connect_ready
  bash "${_REPO_ROOT}/scripts/reset.sh"
}

# pgq <container> <sql>    — psql query against ${PG_DB} as ${PG_USER}, tuple-only.
pgq()  { docker exec -i "$1" psql -U "${PG_USER}" -d "${PG_DB}" -tAc "$2"; }

# mgq <container> <js>     — mongosh --eval against ${MONGO_DB}, RS-direct.
mgq()  { docker exec -i "$1" mongosh --quiet "mongodb://localhost:27017/${MONGO_DB}?directConnection=true" --eval "$2"; }

# count_orders <container> | count_events <container>
count_orders() { pgq "$1" "SELECT count(*) FROM orders"; }
count_events() { mgq "$1" "db.order_events.countDocuments({})" | tr -d '\r'; }

# run_orchestrator <orchestrator args...>
# Uses the prebuilt image. If you edited orchestrator/ code, run `make build-tools` first.
run_orchestrator() {
  docker compose --env-file "${_REPO_ROOT}/.env" --profile tools run --rm orchestrator "$@"
}
