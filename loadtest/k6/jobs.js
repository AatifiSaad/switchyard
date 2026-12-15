// k6 load test for job submission: `k6 run loadtest/k6/jobs.js`
// Each iteration submits a 20-item summarize job. Measures API latency for the write path
// (one transaction inserts the job, its items and the outbox rows).
import http from 'k6/http';
import { check } from 'k6';

const BASE = __ENV.API || 'http://localhost:8080';
const KEY = __ENV.API_KEY || 'sk-evals-demo';

export const options = {
  vus: 20,
  duration: '1m',
  thresholds: { http_req_failed: ['rate<0.01'], http_req_duration: ['p(95)<300'] },
};

export default function () {
  const items = Array.from({ length: 20 }, (_, i) => ({ text: `Document ${__VU}-${__ITER}-${i}. It is short. It is unique.` }));
  const res = http.post(
    `${BASE}/v1/jobs`,
    JSON.stringify({ type: 'summarize', items }),
    { headers: { 'content-type': 'application/json', authorization: `Bearer ${KEY}`, 'idempotency-key': `k6-${__VU}-${__ITER}-${Date.now()}` } },
  );
  check(res, { 'accepted': (r) => r.status === 202 });
}
