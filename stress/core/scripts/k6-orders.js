// External HTTP load against the business API (alternative to the built-in generator):
//   docker run --rm -i --network host grafana/k6 run - < scripts/k6-orders.js
// Spreads requests over the three replicas; each iteration walks one order through its
// whole lifecycle (3 outbox events for the same aggregate, in order) and adjusts one random SKU
// (a 4th event).
import http from 'k6/http';
import { check } from 'k6';

export const options = {
  scenarios: {
    orders: { executor: 'constant-arrival-rate', rate: 300, timeUnit: '1s', duration: '60s',
              preAllocatedVUs: 100, maxVUs: 400 },
  },
  thresholds: { http_req_failed: ['rate<0.01'], http_req_duration: ['p(95)<500'] },
};

const replicas = ['http://localhost:8081', 'http://localhost:8082', 'http://localhost:8083'];
const json = { headers: { 'Content-Type': 'application/json' } };

export default function () {
  const base = replicas[Math.floor(Math.random() * replicas.length)];
  const created = http.post(`${base}/shop/orders`,
      JSON.stringify({ customerId: `k6-${__VU}`, amountCents: 1999 }), json);
  if (!check(created, { created: (r) => r.status === 200 })) return;
  const id = created.json('id');
  check(http.post(`${base}/shop/orders/${id}/pay`, null, json), { paid: (r) => r.status === 200 });
  check(http.post(`${base}/shop/orders/${id}/ship`, null, json), { shipped: (r) => r.status === 200 });
  http.post(`${base}/shop/inventory/SKU-${Math.floor(Math.random() * 500)}/adjust?delta=-1`, null, json);
}
