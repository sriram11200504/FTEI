import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Rate } from 'k6/metrics';

const acceptedEvents = new Counter('ftei_k6_accepted_events');
const rateLimited = new Counter('ftei_k6_rate_limited');
const unexpectedErrors = new Rate('ftei_k6_unexpected_errors');

export const options = {
  scenarios: {
    steady_ingestion: {
      executor: 'constant-arrival-rate',
      rate: 100,
      timeUnit: '1s',
      duration: '30s',
      preAllocatedVUs: 20,
      maxVUs: 100,
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<100', 'p(99)<250'],
    ftei_k6_unexpected_errors: ['rate<0.01'],
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000';
const API_KEY = __ENV.API_KEY || 'acme-api-key-123';

export default function () {
  const uniqueId = `k6-${__VU}-${__ITER}-${Date.now()}`;
  const isRetry = __ITER % 10 === 0 && __ITER > 0;
  const eventId = isRetry ? `k6-${__VU}-${__ITER - 1}` : uniqueId;

  const payload = JSON.stringify({
    event_id: eventId,
    event_type: 'order.created',
    occurred_at: new Date().toISOString(),
    entity_id: `order-${__VU % 25}`,
    payload: {
      amount_cents: 4200,
      currency: 'USD',
      vu: __VU,
    },
    metadata: {
      source: 'k6-load-test',
    },
  });

  const res = http.post(`${BASE_URL}/v1/events`, payload, {
    headers: {
      'Content-Type': 'application/json',
      'X-Api-Key': API_KEY,
      'X-Request-Id': `req-${uniqueId}`,
    },
  });

  const ok = check(res, {
    'status is 202 or 429': (r) => r.status === 202 || r.status === 429,
    'has X-Request-Id': (r) => Boolean(r.headers['X-Request-Id']),
  });

  if (res.status === 202) {
    acceptedEvents.add(1);
  } else if (res.status === 429) {
    rateLimited.add(1);
  }

  unexpectedErrors.add(!ok);
  sleep(0.01);
}

