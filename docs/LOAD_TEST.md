# Load test

How many jobs per second TaskForge can take before they start to queue up, and the bottleneck the first run found.

## Result

| Jobs/s offered | Version | Completed | Jobs/s completed | Total p50 | Total p95 |
|---|---|---|---|---|---|
| 200 | before | 6,001 of 6,001 | 198 | 672 ms | 1,269 ms |
| 200 | after | 6,001 of 6,001 | 197 | 310 ms | 537 ms |
| 400 | before | 12,000 of 12,000 | 252 | 9,024 ms | 16,497 ms |
| 400 | after | 12,000 of 12,000 | 394 | 391 ms | 566 ms |
| 600 | before | 18,001 of 18,001 | 259 | 20,348 ms | 37,616 ms |
| 600 | after | 18,001 of 18,001 | 525 | 2,376 ms | 4,080 ms |

*Total* is the time from the API accepting a job to a worker completing it. *Jobs/s completed* runs from the first job
accepted to the last one completed. Every accepted job completed, none was retried, and none was announced twice.

At 50 and 100 jobs/s the new version's p95 was 493 ms and 511 ms. An earlier run of the old version gave 469 ms and
478 ms there, 812 ms at 200 jobs/s, and 255 jobs/s completed when offered 400.

## What limited it

The outbox table showed where the time went: once Kafka had a job's message, a worker started it about 1 ms later.
All the waiting happened before that, in the outbox. The publisher sent one event, waited for Kafka to acknowledge it,
and only then sent the next.

Now it hands Kafka the whole batch and then waits for the acknowledgements. An event is still marked `PUBLISHED` only
after its own acknowledgement, so delivery is still at-least-once.

The new limit is the polling itself. Each of the three processes publishes at most 100 events per pass and then pauses
for 500 ms. That pause is also why a job on an idle system waits about a quarter of a second. Both are settings
(`taskforge.outbox.batch-size` and `poll-interval`), and neither was tuned here.

## How it was measured

- **Machine:** one laptop (AMD Ryzen AI 7 350, 24 GB RAM). Docker Desktop had 16 CPUs and about 12 GB of memory.
- **Stack:** the six containers from `docker-compose.yml`, unchanged, with 2 workers of 4 threads each. k6 ran on the same
  machine, so it competed with them for CPU.
- **Job:** a 1 ms `DELAY`, so the numbers show TaskForge's own overhead. Real jobs take longer, and the 8 worker threads
  would then be the limit.
- **Load:** a 10-second warm-up that isn't reported, then 30 seconds at each rate. k6 keeps sending at that rate even if
  the API slows down.
- **Runs:** one run per version on 25 December 2026, each on an empty database.

These are results from one laptop, not a production benchmark. Kafka had one broker and no replication, and longer runs
were not tried.

## Run it

With the stack from `docker compose up --build` running, in Bash:

```bash
bash scripts/load-test.sh 200 400 600   # jobs per second; about 3 minutes
```
