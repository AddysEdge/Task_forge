#!/usr/bin/env bash
# Submits 1 ms jobs at several fixed rates and reports how long they waited and took.
# Start the stack first: docker compose up --build
# Usage: bash scripts/load-test.sh [rate ...]   (jobs per second, default: 50 100 200)
set -euo pipefail
export MSYS_NO_PATHCONV=1 # stops Git Bash on Windows from rewriting the container path below

rates=("$@")
((${#rates[@]})) || rates=(50 100 200)
duration=${DURATION:-30s}
network=$(docker inspect -f '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{end}}' taskforge-api)
script=$(cat "$(dirname "$0")/load-test.js")

sql() { docker exec taskforge-postgres psql -U taskforge -d taskforge -At -F ' ' -c "$1"; }

submit() { # run name, rate, duration -> "median p95 failed skipped" for the HTTP requests
  docker run --rm -i --network "$network" -e RUN="$1" -e RATE="$2" -e DURATION="$3" \
    grafana/k6:latest run --quiet - <<<"$script" 2>/dev/null
}

wait_until_done() { # run name -> seconds until none of its jobs is still active
  local began=$SECONDS active="status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED', 'DEAD_LETTERED')"
  while [[ $(sql "SELECT count(*) FROM jobs WHERE idempotency_key LIKE '$1-%' AND $active") != 0 ]]; do
    ((SECONDS - began < 300)) || { echo "jobs still active after 300 s" >&2; exit 1; }
    sleep 1
  done
  echo $((SECONDS - began))
}

id="load-$(date +%s)"
submit "$id-warmup" 50 10s >/dev/null # lets the JVMs compile the hot code first; not reported
wait_until_done "$id-warmup" >/dev/null

echo "| Jobs/s offered | Accepted | Completed | Retried | Submit p95 | Wait p50 | Wait p95 | Total p50 | Total p95 | Drain |"
echo "|---|---|---|---|---|---|---|---|---|---|"
for rate in "${rates[@]}"; do
  run="$id-$rate"
  read -r _ http95 failed skipped < <(submit "$run" "$rate" "$duration")
  drain=$(wait_until_done "$run")
  # Wait: accepted by the API until a worker starts it. Total: accepted until completed.
  read -r accepted completed retried w50 w95 t50 t95 < <(sql "
    SELECT count(*), count(*) FILTER (WHERE status = 'COMPLETED'), count(*) FILTER (WHERE retry_count > 0),
           round(percentile_cont(0.50) WITHIN GROUP (ORDER BY wait)), round(percentile_cont(0.95) WITHIN GROUP (ORDER BY wait)),
           round(percentile_cont(0.50) WITHIN GROUP (ORDER BY total)), round(percentile_cont(0.95) WITHIN GROUP (ORDER BY total))
      FROM (SELECT status, retry_count,
                   extract(epoch FROM started_at - created_at) * 1000 AS wait,
                   extract(epoch FROM completed_at - created_at) * 1000 AS total
              FROM jobs WHERE idempotency_key LIKE '$run-%') AS run")
  echo "| $rate | $accepted | $completed | $retried | $http95 ms | $w50 ms | $w95 ms | $t50 ms | $t95 ms | $drain s |"
  ((failed == 0 && skipped == 0)) || echo "  note: $failed requests failed and $skipped were never sent at $rate jobs/s"
done
