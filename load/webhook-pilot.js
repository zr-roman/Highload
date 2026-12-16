// Preliminary k3d comparison. Merchants must have isolated test subscriptions.
// The normal stream is unchanged when the optional hot stream is added.
import http from 'k6/http';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

const url = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const normal = (__ENV.NORMAL_MERCHANTS || '').split(',').map(Number);
const hot = Number(__ENV.HOT_MERCHANT || 0);
const duration = __ENV.DURATION || '60s';
const run = __ENV.RUN_ID || '';
if (!run || normal.length < 1 || normal.some((id) => !Number.isSafeInteger(id) || id <= 0)) {
  throw new Error('RUN_ID and comma-separated positive NORMAL_MERCHANTS are required');
}
if (hot && (!Number.isSafeInteger(hot) || hot < 1 || normal.includes(hot))) {
  throw new Error('HOT_MERCHANT must be a distinct positive integer');
}

const responses = new Counter('pilot_responses');
const normal201 = new Counter('pilot_normal_201');
const normal202 = new Counter('pilot_normal_202');
const normal429 = new Counter('pilot_normal_429');
const normalError = new Counter('pilot_normal_error');
const hot201 = new Counter('pilot_hot_201');
const hot202 = new Counter('pilot_hot_202');
const hot429 = new Counter('pilot_hot_429');
const hotError = new Counter('pilot_hot_error');
const scenarios = {
  normal: { executor: 'constant-arrival-rate', rate: 3, timeUnit: '1s', duration, preAllocatedVUs: 12, maxVUs: 40, exec: 'normalPayment' },
};
if (hot) {
  scenarios.hot = { executor: 'constant-arrival-rate', rate: 1, timeUnit: '1s', duration, preAllocatedVUs: 8, maxVUs: 30, exec: 'hotPayment' };
}
export const options = {
  scenarios,
  thresholds: {
    'http_req_duration{merchant:normal}': ['p(99)>=0'],
    'http_req_duration{merchant:normal,status:201}': ['p(99)>=0'],
  },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

function send(id, kind) {
  const response = http.post(`${url}/payments`, JSON.stringify({ merchantId: id, amount: 1000, currency: 'RUB' }), {
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': `${run}-${exec.scenario.name}-${exec.scenario.iterationInTest}` },
    tags: { merchant: kind },
    timeout: '10s',
  });
  responses.add(1, { merchant: kind, code: String(response.status) });
  const counters = kind === 'normal' ? [normal201, normal202, normal429, normalError] : [hot201, hot202, hot429, hotError];
  counters[0].add(response.status === 201 ? 1 : 0);
  counters[1].add(response.status === 202 ? 1 : 0);
  counters[2].add(response.status === 429 ? 1 : 0);
  counters[3].add(![201, 202, 429].includes(response.status) ? 1 : 0);
}
export function normalPayment() { send(normal[exec.scenario.iterationInTest % normal.length], 'normal'); }
export function hotPayment() { send(hot, 'hot'); }
