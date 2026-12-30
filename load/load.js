// Mixed traffic at a fixed arrival rate: for each reservation, five availability reads. One in ten reservations is for
// the same scarce article. RATE is reservations per second.
import http from 'k6/http';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
const RATE = Number(__ENV.RATE || 50);
const DURATION = __ENV.DURATION || '30s';

const unexpected = new Counter('unexpected_responses');
const soldOut = new Counter('sold_out');
const rejected = new Counter('rejected');

function scenario(fn, rate) {
  return { executor: 'constant-arrival-rate', exec: fn, rate, timeUnit: '1s', duration: DURATION,
    preAllocatedVUs: Math.min(rate, 500), maxVUs: 2000 };
}

export const options = {
  scenarios: { reads: scenario('read', RATE * 5), writes: scenario('reserve', RATE) },
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  // Thresholds double as the way to get per-endpoint figures into the summary.
  thresholds: {
    'http_req_duration{name:availability}': ['p(95)<30'],
    'http_req_duration{name:reserve}': ['max>=0'],
    unexpected_responses: ['count==0'],
  },
};

const sku = () => `SKU-${1 + Math.floor(Math.random() * 1000)}`;

function expect(response, ...statuses) {
  if (!statuses.includes(response.status)) {
    unexpected.add(1, { status: String(response.status) });
  }
}

export function read() {
  expect(http.get(`${BASE}/api/v1/availability?sku=${sku()}&quantity=1&postalCode=28001`,
    { tags: { name: 'availability' } }), 200);
}

export function reserve() {
  const id = `${__ENV.RUN || 'run'}-${exec.scenario.iterationInTest}`;
  const hot = Math.random() < 0.1;
  const response = http.post(`${BASE}/api/v1/reservations`, JSON.stringify({
    cartId: id, orderId: id, items: [{ sku: hot ? 'HOT' : sku(), quantity: 1 }],
    destination: { country: 'ES', postalCode: '28001' },
  }), { headers: { 'Content-Type': 'application/json', 'Idempotency-Key': id }, tags: { name: 'reserve' } });
  if (response.status === 503 && response.headers['Retry-After']) {
    rejected.add(1);
  } else if (hot && response.status === 409) {
    soldOut.add(1);
  } else {
    expect(response, 201);
  }
}

export function handleSummary(data) {
  const trend = (name) => data.metrics[name].values;
  const count = (name) => (data.metrics[name] ? data.metrics[name].values.count : 0);
  const ms = (v) => ['med', 'p(95)', 'p(99)'].map((k) => v[k].toFixed(0)).join('/');
  return {
    stdout: `RESULT rate=${RATE} reserve_ms=${ms(trend('http_req_duration{name:reserve}'))}`
      + ` availability_ms=${ms(trend('http_req_duration{name:availability}'))}`
      + ` requests_per_s=${data.metrics.http_reqs.values.rate.toFixed(0)}`
      + ` unexpected=${count('unexpected_responses')} sold_out=${count('sold_out')}`
      + ` rejected=${count('rejected')}`
      + ` dropped=${count('dropped_iterations')}\n`,
  };
}
