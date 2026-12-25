// RATE payments per second for DURATION, whether or not the system keeps up (open model).
import http from 'k6/http';
import { check } from 'k6';

const TARGET = __ENV.TARGET || 'http://gateway:8080';
const NAME = __ENV.NAME || 'run';
const DURATION = __ENV.DURATION || '30s';

export const options = {
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    load: { executor: 'constant-arrival-rate', rate: parseInt(__ENV.RATE || '50', 10), timeUnit: '1s', duration: DURATION, preAllocatedVUs: 100, maxVUs: 400 },
  },
};

const uuid = () => 'xxxxxxxx-xxxx-4xxx-8xxx-xxxxxxxxxxxx'.replace(/x/g, () => Math.floor(Math.random() * 16).toString(16));

export default function () {
  const res = http.post(`${TARGET}/payments`,
    JSON.stringify({ amount: (100 + Math.floor(Math.random() * 50000)) / 100, currency: 'TRY', cardToken: 'tok_visa' }),
    { headers: { 'Content-Type': 'application/json', 'X-Api-Key': 'demo-key-acme', 'Idempotency-Key': `${NAME}-${uuid()}` } });
  check(res, { accepted: (r) => r.status === 202 });
}

export function handleSummary(data) {
  return { [`/results/${NAME}.json`]: JSON.stringify(data) };
}
