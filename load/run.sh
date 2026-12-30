#!/usr/bin/env bash
# Starts a disposable stack, drives the application at increasing rates and checks that nothing was oversold.
# Usage: load/run.sh [reservations per second...]      DB_POOL_SIZE, DURATION and WARMUP are honoured.
set -euo pipefail
cd "$(dirname "$0")/.."
rates=("${@:-50 100 200 400}")
read -ra rates <<< "${rates[*]}"
compose=(docker compose -p oms-load)
app_log=$(mktemp)
app_pid=

stop_app() {
  if [[ -n $app_pid ]]; then
    kill "$app_pid" 2>/dev/null || true
    wait "$app_pid" 2>/dev/null || true
    app_pid=
  fi
}
cleanup() {
  stop_app
  "${compose[@]}" down --volumes >/dev/null 2>&1 || true
  echo "Application log: $app_log"
}

start_app() {
  java -jar oms-bootstrap/target/oms-bootstrap-*.jar --spring.profiles.active=local >>"$app_log" 2>&1 &
  app_pid=$!
  for _ in $(seq 1 90); do
    curl -sf localhost:8080/actuator/health/readiness >/dev/null && return
    kill -0 "$app_pid" 2>/dev/null || break
    sleep 1
  done
  echo "The application did not start, see $app_log" >&2
  exit 1
}

sql() { "${compose[@]}" exec -T postgres psql -U oms -d oms -v ON_ERROR_STOP=1 -q "$@"; }

metric() {
  curl -s "localhost:8080/actuator/metrics/$1" | sed -n 's/.*"value":\([0-9.E]*\).*/\1/p'
}

load() {
  docker run --rm -i --network host -e RATE="$1" -e DURATION="$2" -e RUN="$3" grafana/k6 run --quiet - <load/load.js
}

# Refuses to run beside something that already listens on the application port.
if curl -s localhost:8080 >/dev/null; then
  echo "Port 8080 is in use" >&2
  exit 1
fi

mvn -q -B -DskipTests package
trap cleanup EXIT
"${compose[@]}" up -d --wait
start_app
sql <load/seed.sql
# The availability projection is rebuilt at startup.
stop_app
start_app
for _ in $(seq 1 60); do curl -sf localhost:8083/connectors >/dev/null && break; sleep 1; done
curl -sf -X POST -H 'Content-Type: application/json' --data @deploy/debezium/outbox-connector.json \
  localhost:8083/connectors >/dev/null

echo "Warming up"
load 50 "${WARMUP:-30s}" warmup >/dev/null 2>&1 || true

echo "Latencies are median/p95/p99 in milliseconds; database pool: ${DB_POOL_SIZE:-20}"
step=0
for rate in "${rates[@]}"; do
  # Each step needs its own idempotency keys, also when a rate is repeated.
  step=$((step + 1))
  # A missed threshold makes k6 exit with a failure; the figures are what matters here.
  result=$(load "$rate" "${DURATION:-30s}" "s$step-r$rate" 2>/dev/null | grep RESULT || echo "RESULT rate=$rate failed")
  echo "$result pool_timeouts_total=$(metric hikaricp.connections.timeout)"
done

sql -c "$(cat load/verify.sql)"
