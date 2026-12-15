// k6 load test for the gateway: `k6 run loadtest/k6/gateway.js`
// or with Docker: docker run --rm -i --network host grafana/k6 run - < loadtest/k6/gateway.js
//
// Ramps to 100 virtual users. 30% of prompts repeat (cache traffic), the rest are unique.
// Thresholds make k6 exit non-zero if p95 latency or the error rate regress.
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE = __ENV.GATEWAY || 'http://localhost:8000';
const KEY = __ENV.API_KEY || 'sk-evals-demo';
const cacheHits = new Counter('cache_hits');

export const options = {
  stages: [
    { duration: '30s', target: 25 },
    { duration: '1m', target: 100 },
    { duration: '30s', target: 0 },
  ],
  thresholds: {
    http_req_failed: ['rate<0.01'],
    'http_req_duration{expected_response:true}': ['p(95)<500', 'p(99)<1000'],
  },
};

export default function () {
  const repeated = Math.random() < 0.3;
  const prompt = repeated
    ? `Explain concept number ${Math.floor(Math.random() * 50)} of distributed systems in one sentence.`
    : `Unique question ${__VU}-${__ITER}-${Date.now()} about queues`;
  const res = http.post(
    `${BASE}/v1/chat/completions`,
    JSON.stringify({ model: 'chat-default', temperature: 0, max_tokens: 64, messages: [{ role: 'user', content: prompt }] }),
    { headers: { 'content-type': 'application/json', authorization: `Bearer ${KEY}` } },
  );
  check(res, { 'status is 200': (r) => r.status === 200 });
  if (res.headers['X-Switchyard-Cache'] && res.headers['X-Switchyard-Cache'] !== 'miss') cacheHits.add(1);
}
