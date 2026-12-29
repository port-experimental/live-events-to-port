#!/usr/bin/env bash
# Runs the whole pipeline in docker compose and checks entities reached the mock Port API.
set -euo pipefail
cd "$(dirname "$0")/.."
PORT_API=http://localhost:8080

cleanup() {
  status=$?
  if [ $status -ne 0 ]; then docker compose logs --no-color --tail=200 poller sink mock-port || true; fi
  docker compose down -v >/dev/null 2>&1 || true
  exit $status
}
trap cleanup EXIT

docker compose up -d --build

count() {
  curl -fsS "$PORT_API/v1/blueprints/$1/entities" 2>/dev/null \
    | python3 -c 'import json,sys; print(len(json.load(sys.stdin)["entities"]))' 2>/dev/null || echo 0
}

expect() {
  local bp=$1 want=$2 n=0
  for _ in $(seq 1 90); do
    n=$(count "$bp")
    if [ "$n" -ge "$want" ]; then echo "ok   $bp: $n entities"; return 0; fi
    sleep 2
  done
  echo "FAIL $bp: $n entities, want $want"; return 1
}

expect githubRepository 3
expect githubPullRequest 4
expect githubWorkflowRun 3

curl -fsS "$PORT_API/v1/blueprints/githubPullRequest/entities" | python3 -c '
import json, sys
by_id = {e["identifier"]: e for e in json.load(sys.stdin)["entities"]}
pr = by_id["acme/payments-api/pull/41"]
assert pr["properties"]["status"] == "merged", pr
assert pr["relations"]["repository"] == "acme/payments-api", pr
print("ok   PR 41 mapped as merged and related to its repository")'

docker compose logs sink | grep -q "retryable Port error" \
  && echo "ok   sink retried the injected 429s" \
  || { echo "FAIL no retry seen in sink logs"; exit 1; }

# A message that isn't Avro must land in the DLQ with error headers.
echo 'acme/poison:not-avro' | docker compose exec -T kafka kafka-console-producer \
  --bootstrap-server kafka:29092 --topic github.pull_request.v1 \
  --property parse.key=true --property key.separator=:
dlq=$(docker compose exec -T kafka kafka-console-consumer --bootstrap-server kafka:29092 \
  --topic github.dlq.v1 --from-beginning --timeout-ms 30000 --property print.headers=true \
  2>/dev/null | grep -c 'x-error-type:deserialization' || true)
[ "$dlq" -ge 1 ] && echo "ok   poison message routed to github.dlq.v1" \
  || { echo "FAIL poison message not in DLQ"; exit 1; }

echo "e2e passed"
