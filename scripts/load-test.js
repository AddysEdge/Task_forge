// k6 script: submits short jobs at a fixed rate. scripts/load-test.sh runs it.
import http from 'k6/http';
import { check } from 'k6';

export const options = {
  scenarios: {
    submit: {
      // Keeps sending at this rate even if the API slows down, so a slow API can't hide the load.
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE),
      timeUnit: '1s',
      duration: __ENV.DURATION,
      preAllocatedVUs: 50,
      maxVUs: 200,
    },
  },
  summaryTrendStats: ['med', 'p(95)', 'max'],
};

export default function () {
  // A 1 ms job, so the result shows TaskForge's own overhead and not the work.
  const job = {
    idempotencyKey: `${__ENV.RUN}-${__VU}-${__ITER}`,
    jobType: 'DELAY',
    payload: { durationMs: 1 },
  };
  const response = http.post('http://taskforge-api:8080/api/v1/jobs', JSON.stringify(job), {
    headers: { 'Content-Type': 'application/json' },
  });
  check(response, { created: (r) => r.status === 201 });
}

export function handleSummary({ metrics }) {
  const ms = metrics.http_req_duration.values;
  const failed = metrics.checks.values.fails;
  const skipped = metrics.dropped_iterations ? metrics.dropped_iterations.values.count : 0;
  return { stdout: `${ms.med.toFixed(0)} ${ms['p(95)'].toFixed(0)} ${failed} ${skipped}\n` };
}
