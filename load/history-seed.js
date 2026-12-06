// Seed one isolated merchant through the normal payment API; no database shortcuts.
import http from 'k6/http';
import exec from 'k6/execution';
import { check } from 'k6';

const merchant = Number(__ENV.MERCHANT);
const runId = __ENV.RUN_ID;
if (!Number.isSafeInteger(merchant) || merchant <= 0 || !runId) throw new Error('Set MERCHANT and RUN_ID');

export const options = {
  scenarios: {
    seed: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 30),
      timeUnit: '1s',
      duration: __ENV.DURATION || '60s',
      preAllocatedVUs: 50,
      maxVUs: 150,
    },
  },
  thresholds: { checks: ['rate>0.99'] },
};

export default function () {
  const response = http.post(
    `${__ENV.BASE_URL || 'http://localhost:8080'}/payments`,
    JSON.stringify({ merchantId: merchant, amount: 10000, currency: 'RUB' }),
    {
      headers: {
        'Content-Type': 'application/json',
        'Idempotency-Key': `history-seed-${runId}-${exec.scenario.iterationInTest}`,
      },
      timeout: '10s',
    },
  );
  check(response, { 'payment accepted': (r) => r.status === 201 || r.status === 202 });
}
