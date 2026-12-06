// Compare a fixed merchant's history while a separate stream creates payments.
// BASE_URL, SOURCE, MERCHANT, DEEP_CURSOR, optional MID_CURSOR, RATE, WRITE_RATE, DURATION and RUN_ID
// are supplied by the operator. Cursors must come from the same fixed dataset.
import http from 'k6/http';
import exec from 'k6/execution';
import { check } from 'k6';

const base = __ENV.BASE_URL || 'http://localhost:8080';
const source = __ENV.SOURCE;
const merchant = __ENV.MERCHANT;
const cursor = __ENV.DEEP_CURSOR;
const runId = __ENV.RUN_ID;
if (!['postgres', 'mongo'].includes(source) || !merchant || !cursor || !runId) {
  throw new Error('Set SOURCE (postgres or mongo), MERCHANT, DEEP_CURSOR and RUN_ID');
}

const prefix = source === 'mongo' ? '/history' : '';
const root = `${base}${prefix}/merchants/${merchant}/payments?limit=20`;
const urls = [root, `${root}&cursor=${encodeURIComponent(cursor)}`, `${root}&status=declined`];
const kinds = ['first', 'deep', 'rare'];
if (__ENV.MID_CURSOR) {
  urls.push(`${root}&cursor=${encodeURIComponent(__ENV.MID_CURSOR)}`);
  kinds.push('middle');
}

export const options = {
  scenarios: {
    reads: {
      executor: 'constant-arrival-rate', exec: 'read',
      rate: Number(__ENV.RATE || 20), timeUnit: '1s',
      duration: __ENV.DURATION || '45s', preAllocatedVUs: 30, maxVUs: 100,
    },
    writes: {
      executor: 'constant-arrival-rate', exec: 'write',
      rate: Number(__ENV.WRITE_RATE || 10), timeUnit: '1s',
      duration: __ENV.DURATION || '45s', preAllocatedVUs: 30, maxVUs: 100,
    },
  },
  thresholds: {
    checks: ['rate==1'],
    dropped_iterations: ['count==0'],
    // Keep the tagged latency series in k6's summary; these do not set performance targets.
    'http_req_duration{kind:first}': ['p(99)>=0'],
    'http_req_duration{kind:deep}': ['p(99)>=0'],
    'http_req_duration{kind:rare}': ['p(99)>=0'],
    'http_req_duration{kind:write}': ['p(99)>=0'],
    ...(__ENV.MID_CURSOR ? { 'http_req_duration{kind:middle}': ['p(99)>=0'] } : {}),
  },
  summaryTrendStats: ['avg', 'med', 'p(95)', 'p(99)', 'max'],
};

export function read() {
  const index = exec.scenario.iterationInTest % urls.length;
  const response = http.get(urls[index], { tags: { kind: kinds[index] }, timeout: '10s' });
  check(response, { 'history status 200': (r) => r.status === 200 });
}

export function write() {
  const iteration = exec.scenario.iterationInTest;
  const seller = 880000000 + iteration % 1000;
  const response = http.post(`${base}/payments`, JSON.stringify({ merchantId: seller, amount: 10000, currency: 'RUB' }), {
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': `history-bench-${runId}-${iteration}` },
    tags: { kind: 'write' },
    timeout: '10s',
  });
  check(response, { 'payment accepted': (r) => r.status === 201 || r.status === 202 });
}
