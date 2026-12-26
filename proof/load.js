import http from 'k6/http';
import { check } from 'k6';

const steps = Number(__ENV.STEPS);

export const options = {
  scenarios: {
    runs: {
      executor: 'constant-arrival-rate',
      rate: Math.round(Number(__ENV.STEPS_PER_SECOND) / steps),
      timeUnit: '1s',
      duration: __ENV.DURATION,
      preAllocatedVUs: 50,
      maxVUs: 200,
    },
  },
  thresholds: { http_req_failed: ['rate==0'], dropped_iterations: ['count==0'] },
};

export default function () {
  const response = http.post(`${__ENV.API}/v1/workflows/load/runs`, JSON.stringify({ steps, maxStepMillis: 0 }), {
    headers: {
      'Content-Type': 'application/json',
      'X-API-Key': __ENV.API_KEY,
      'Idempotency-Key': `${__ENV.TEST_ID}-${__VU}-${__ITER}`,
    },
  });
  check(response, { created: (r) => r.status === 201 });
}
