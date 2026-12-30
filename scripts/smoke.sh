#!/usr/bin/env bash
# Start the whole stack, push traffic through it and check the result. Used by CI.
# Without the connector's source (or in SAFESTREAM_SRC) only the shop half is checked.
set -euo pipefail
cd "$(dirname "$0")/.."
export SAFESTREAM_SRC="${SAFESTREAM_SRC:-$PWD/safestream-src}" CUSTOMERS_PER_SECOND=2
./scripts/setup.sh
services=(kafka postgres api payments notifications log-sink console traffic prometheus)
if [ -f "$SAFESTREAM_SRC/Dockerfile" ]; then full=1; services+=(safestream); else full=0; fi

finish() {
  code=$?
  [ "$code" = 0 ] || docker compose logs --tail 60
  docker compose down -v >/dev/null 2>&1
  exit "$code"
}
trap finish EXIT

docker compose up -d --build "${services[@]}"

sql() { docker compose exec -T postgres psql -U shoplite -Atc "$1"; }
wait_for() { # description, command
  for _ in $(seq 60); do if eval "$2" >/dev/null 2>&1; then echo "ok: $1"; return; fi; sleep 3; done
  echo "FAILED: $1"; return 1
}

wait_for "orders are paid through Kafka" '[ "$(sql "select count(*) from orders where status='\''paid'\''")" -ge 20 ]'
wait_for "raw logs reach ingress-logs" 'docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic ingress-logs --from-beginning --max-messages 5 --timeout-ms 10000'
wait_for "console answers" 'curl -fsS localhost:8080/api/records'
wait_for "Prometheus scrapes the API" 'curl -fsS "localhost:9090/api/v1/query?query=up%7Bjob%3D%22shoplite-api%22%7D" | grep -q "\"1\"\]"'
docker compose exec -T prometheus promtool check rules /etc/prometheus/alerts.yml

if [ "$full" = 1 ]; then
  wait_for "clean logs are stored" '[ "$(sql "select count(*) from clean_logs")" -ge 200 ]'
  wait_for "broken records are dead-lettered" 'docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic ingress-logs-dlq --from-beginning --max-messages 1 --timeout-ms 10000'
  ./scripts/verify.sh
else
  echo "SKIPPED: SafeStream and the leak check (connector source not available)"
fi
