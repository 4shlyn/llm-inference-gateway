import http from 'k6/http';
import { check } from 'k6';
import { Trend } from 'k6/metrics';

const timeToFirstEvent = new Trend('time_to_first_event_ms', true);
const baseURL = __ENV.BASE_URL || 'http://localhost:8080';
const rate = Number(__ENV.RATE || 10);
const maxP95Milliseconds = Number(__ENV.MAX_P95_MS || 1500);
const maxTTFTP95Milliseconds = Number(__ENV.MAX_TTFT_P95_MS || 500);

export const options = {
  scenarios: {
    streamingChat: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '30s',
      preAllocatedVUs: Number(__ENV.PRE_ALLOCATED_VUS || 10),
      maxVUs: Number(__ENV.MAX_VUS || 50),
    },
  },
  thresholds: {
    checks: ['rate>0.99'],
    http_req_failed: ['rate<0.01'],
    http_req_duration: [`p(95)<${maxP95Milliseconds}`],
    time_to_first_event_ms: [`p(95)<${maxTTFTP95Milliseconds}`],
  },
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const response = http.post(
    `${baseURL}/v1/chat/stream`,
    JSON.stringify({
      model: __ENV.MODEL || 'command-a-03-2025',
      messages: [{ role: 'user', content: 'Explain streaming inference in one sentence.' }],
    }),
    {
      headers: {
        'Content-Type': 'application/json',
        Accept: 'text/event-stream',
      },
      tags: { endpoint: 'stream' },
    },
  );

  // k6 calls this HTTP waiting time. Because the gateway flushes the first SSE
  // event immediately, it is our time-to-first-event (TTFT) measurement.
  timeToFirstEvent.add(response.timings.waiting);

  check(response, {
    'stream returned 200': (result) => result.status === 200,
    'stream used SSE': (result) => result.headers['Content-Type']?.includes('text/event-stream'),
    'stream reached message-end': (result) => result.body.includes('message-end'),
  });
}
