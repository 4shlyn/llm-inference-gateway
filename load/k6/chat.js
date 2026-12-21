import http from 'k6/http';
import { check } from 'k6';

const baseURL = __ENV.BASE_URL || 'http://localhost:8080';
const path = __ENV.CHAT_PATH || '/v1/chat';
const rate = Number(__ENV.RATE || 10);
const preAllocatedVUs = Number(__ENV.PRE_ALLOCATED_VUS || 10);
const maxVUs = Number(__ENV.MAX_VUS || 50);
const maxP95Milliseconds = Number(__ENV.MAX_P95_MS || 1000);

export const options = {
  scenarios: {
    chat: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs,
      maxVUs,
    },
  },
  thresholds: {
    checks: ['rate>0.99'],
    http_req_failed: ['rate<0.01'],
    http_req_duration: [`p(95)<${maxP95Milliseconds}`],
  },
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const response = http.post(
    `${baseURL}${path}`,
    JSON.stringify({
      model: __ENV.MODEL || 'command-a-03-2025',
      messages: [{ role: 'user', content: 'Explain why tail latency matters in one sentence.' }],
    }),
    {
      headers: {
        'Content-Type': 'application/json',
        Accept: 'application/json',
      },
      tags: { endpoint: 'chat' },
    },
  );

  check(response, {
    'chat returned 200': (result) => result.status === 200,
    'chat returned JSON': (result) => result.headers['Content-Type']?.includes('application/json'),
  });
}
