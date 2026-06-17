#!/usr/bin/env bash
# Render connector .json.tpl files with envsubst, POST them to Connect, wait
# for RUNNING, then trigger the mongo incremental snapshot.
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
DIR="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "${DIR}/.." && pwd)"

# Load .env so TENANT_ID, MONGO_DB, PG_*, DBZ_* are available to envsubst.
if [ -f "${REPO}/.env" ]; then
  set -a; . "${REPO}/.env"; set +a
fi

# Vars the templates reference (envsubst only replaces these; leaves JSON regex etc. alone).
SUBST_VARS='${TENANT_ID} ${MONGO_DB} ${PG_DB} ${PG_USER} ${PG_PASSWORD} ${DBZ_USER} ${DBZ_PASSWORD}'

render() { envsubst "$SUBST_VARS" < "$1"; }

post_or_put() {
  local name="$1" tpl="$2"
  local body
  body="$(render "$tpl")"
  if curl -fsS "${CONNECT_URL}/connectors/${name}" >/dev/null 2>&1; then
    echo ">> updating ${name}"
    echo "$body" | jq '.config' | curl -fsS -X PUT \
      -H 'Content-Type: application/json' \
      --data-binary @- "${CONNECT_URL}/connectors/${name}/config" >/dev/null
  else
    echo ">> creating ${name}"
    echo "$body" | curl -fsS -X POST \
      -H 'Content-Type: application/json' \
      --data-binary @- "${CONNECT_URL}/connectors" >/dev/null
  fi
}

wait_running() {
  local name="$1" state=""
  for _ in $(seq 1 60); do
    state=$(curl -fsS "${CONNECT_URL}/connectors/${name}/status" 2>/dev/null \
      | jq -r '.connector.state + "/" + (.tasks // [] | map(.state) | join(","))' 2>/dev/null || echo "")
    case "${state}" in
      RUNNING/RUNNING*) echo "   ${name} ${state}"; return 0 ;;
      *FAILED*) echo "   ${name} FAILED: ${state}"; curl -s "${CONNECT_URL}/connectors/${name}/status"; return 1 ;;
    esac
    sleep 2
  done
  echo "   ${name} did not reach RUNNING; last: ${state}"
  return 1
}

post_or_put pg-source    "${DIR}/pg-source.json.tpl"
post_or_put mongo-source "${DIR}/mongo-source.json.tpl"
post_or_put pg-sink      "${DIR}/pg-sink.json.tpl"
post_or_put mongo-sink   "${DIR}/mongo-sink.json.tpl"

wait_running pg-source
wait_running mongo-source
wait_running pg-sink
wait_running mongo-sink

echo ">> sending mongo incremental-snapshot signal"
docker exec source-mongo mongosh --quiet "mongodb://localhost:27017/${MONGO_DB}?directConnection=true" --eval "
  db.dbz_signal.insertOne({
    _id: 'exec-snap-' + Date.now(),
    type: 'execute-snapshot',
    data: JSON.stringify({'data-collections':['${MONGO_DB}.order_events','${MONGO_DB}._migration_marker'], type:'incremental'})
  });
" >/dev/null

echo ">> all connectors RUNNING"
