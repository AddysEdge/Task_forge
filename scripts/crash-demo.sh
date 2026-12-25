#!/usr/bin/env bash
# Kills the worker that is running a job, then shows the other worker finishing it.
# Start the stack first: docker compose up --build
# Takes about 90 seconds, because the dead worker's 60-second lease has to run out.
set -euo pipefail

api="http://localhost:8080/api/v1/jobs"
began=$SECONDS

say() { printf '[%3ds] %s\n' "$((SECONDS - began))" "$*"; }

# Reads one field from the job's JSON, so the script needs only curl and sed.
field() { sed -nE "s/.*\"$1\":\"?([^\",}]*).*/\1/p" <<<"$job"; }

# The job sleeps for 20 seconds. Its own timeout (300 s) is far longer than the lease (60 s), so
# only the lost lease can trigger the recovery.
job=$(curl -fsS -X POST "$api" -H 'Content-Type: application/json' -d "{
  \"idempotencyKey\": \"crash-demo-$(date +%s)-$$\",
  \"jobType\": \"DELAY\", \"payload\": {\"durationMs\": 20000}, \"timeoutSeconds\": 300}")
id=$(field id)
say "submitted a 20-second job: $id"

killed=""
seen=""
while ((SECONDS - began < 180)); do
  job=$(curl -fsS "$api/$id")
  status=$(field status)
  worker=$(field workerId)
  now="$status, attempt $(field attempt)${worker:+, $worker}"
  if [[ "$now" != "$seen" ]]; then
    say "$now"
    seen=$now
  fi

  if [[ "$status" == RUNNING && -z "$killed" ]]; then
    sleep 5 # let it get part of the way through
    killed=$worker
    docker kill "taskforge-$killed" >/dev/null
    # Bring the worker back when the script ends, however it ends.
    trap 'docker start "taskforge-$killed" >/dev/null' EXIT
    say "KILLED taskforge-$killed in the middle of the job"
  fi

  case "$status" in COMPLETED | FAILED | DEAD_LETTERED | CANCELLED) break ;; esac
  sleep 1
done

# Any of the surviving processes may have run the recovery scan.
for name in taskforge-api taskforge-worker-1 taskforge-worker-2; do
  docker logs "$name" 2>&1 | grep "Job recovered jobId=$id" | sed "s/^/       $name: /" || true
done

if [[ "$status" == COMPLETED && "$worker" != "$killed" ]]; then
  say "PASS: $killed died, $worker finished the job"
else
  say "FAIL: the job ended as $status on ${worker:-no worker}"
  exit 1
fi
