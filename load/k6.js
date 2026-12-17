import http from 'k6/http';
import { SharedArray } from 'k6/data';
import { Rate, Trend } from 'k6/metrics';

const ids = new SharedArray('items', () => JSON.parse(open('./items.json')));
const available = new Rate('available');
const fast = new Rate('fast');
const successDuration = new Trend('success_duration', true);
const rate = Number(__ENV.RATE || 100);

export const options = {
  scenarios: {
    simplePredict: {
      executor: 'constant-arrival-rate',
      rate,
      timeUnit: '1s',
      duration: __ENV.DURATION || '1m',
      preAllocatedVUs: Math.ceil(rate * 0.4) + 10,
      maxVUs: Math.max(rate, 100),
    },
  },
  thresholds: {
    available: ['rate>=0.995'],
    fast: ['rate>=0.99'],
  },
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const id = ids[Math.floor(Math.random() * ids.length)];
  const response = http.get(`${__ENV.BASE_URL}/simple_predict?item_id=${id}`, {
    tags: { name: 'GET /simple_predict' },
  });
  const duration = response.timings.duration;
  available.add(response.status > 0 && response.status < 500);
  fast.add(response.status > 0 && duration <= 400);
  if (response.status === 200) {
    successDuration.add(duration);
  }
}
