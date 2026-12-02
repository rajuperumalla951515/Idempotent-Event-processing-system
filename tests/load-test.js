import http from 'k6/http';
import { check } from 'k6';
import { hmac } from 'k6/crypto';

const secret = __ENV.WEBHOOK_SECRET || 'replace-with-a-long-random-secret';
const eventId = __ENV.EVENT_ID || 'load-test-event-unique';
const paymentId = __ENV.PAYMENT_ID || 'load-test-payment-unique';
const payload = JSON.stringify({
  event_id: eventId,
  payment_id: paymentId,
  amount: 12500,
  currency: 'INR',
  status: 'captured',
  metadata: { generated_by: 'k6' },
});
const signature = hmac('sha256', secret, payload, 'hex');

export const options = {
  scenarios: {
    duplicate_burst: {
      executor: 'per-vu-iterations',
      vus: 50,
      iterations: 1,
      maxDuration: '30s',
    },
  },
  thresholds: {
    http_req_failed: ['rate==0'],
    checks: ['rate==1'],
  },
};

export default function () {
  const url = `${__ENV.API_URL || 'http://localhost:8080'}/webhooks/payment`;
  const request = {
    method: 'POST',
    url,
    body: payload,
    params: {
      headers: {
        'Content-Type': 'application/json',
        'X-Webhook-Signature': signature,
      },
    },
  };
  const responses = http.batch(Array.from({ length: 10 }, () => request));
  responses.forEach((response) => {
    check(response, {
      'webhook accepted': (res) => res.status === 202,
    });
  });
}
