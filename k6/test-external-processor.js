import http from 'k6/http';
import { check, group } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

const TARGET_RATE = __ENV.RATE ? parseInt(__ENV.RATE) : 600;
const TARGET_DURATION = __ENV.DURATION || '60s';

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'p(99.99)', 'count'],
  thresholds: {
    http_req_duration: ['p(99.9) < 2000'],
    http_req_failed: ['rate < 0.05'],
  },
  scenarios: {
    external_processor: {
      executor: 'constant-arrival-rate',
      rate: TARGET_RATE,
      timeUnit: '1s',
      duration: TARGET_DURATION,
      preAllocatedVUs: 200,
      maxVUs: 500,
      gracefulStop: '15s',
    },
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:9999';
const PROCESSOR1_URL = __ENV.PROCESSOR1_URL || 'http://localhost:8001';
const PROCESSOR2_URL = __ENV.PROCESSOR2_URL || 'http://localhost:8002';
const PROCESSOR_DELAY = __ENV.PROCESSOR_DELAY ? parseInt(__ENV.PROCESSOR_DELAY) : 200;
const ROUTER1_URL = __ENV.ROUTER1_URL || 'http://localhost:8081';
const ROUTER2_URL = __ENV.ROUTER2_URL || 'http://localhost:8083';

export function setup() {
  // Purge
  const purge = http.post(`${BASE_URL}/admin/purge-payments`);
  console.log(`setup: purge-payments => ${purge.status}`);

  // Set processor delay to slow down the pipeline
  if (PROCESSOR_DELAY > 0) {
    const payload = JSON.stringify({ delay: PROCESSOR_DELAY });
    const params = { headers: { 'Content-Type': 'application/json' } };
    const d1 = http.put(`${PROCESSOR1_URL}/admin/configurations/delay`, payload, params);
    const d2 = http.put(`${PROCESSOR2_URL}/admin/configurations/delay`, payload, params);
    console.log(`setup: delay ${PROCESSOR_DELAY}ms => processor1=${d1.status} processor2=${d2.status}`);
  }

  return { startTime: new Date().toISOString() };
}

export default function () {
  const correlationId = uuidv4();
  const payload = JSON.stringify({
    correlationId: correlationId,
    amount: 19.90,
  });

  const res = http.post(`${BASE_URL}/payments`, payload, {
    headers: { 'Content-Type': 'application/json' },
    timeout: '5s',
  });

  check(res, {
    'status 2xx': (r) => r.status >= 200 && r.status < 300,
  });
}

export function teardown(data) {
  // Reset processor delay
  if (PROCESSOR_DELAY > 0) {
    const payload = JSON.stringify({ delay: 0 });
    const params = { headers: { 'Content-Type': 'application/json' } };
    http.put(`${PROCESSOR1_URL}/admin/configurations/delay`, payload, params);
    http.put(`${PROCESSOR2_URL}/admin/configurations/delay`, payload, params);
    console.log('teardown: processor delay reset to 0');
  }

  console.log('=== SUMMARY VALIDATION ===');

  const res = http.get(`${BASE_URL}/payments-summary`);
  check(res, { 'summary status 2xx': (r) => r.status >= 200 && r.status < 300 });

  if (res.status !== 200) {
    console.error(`summary request failed: ${res.status}`);
    return;
  }

  let summary;
  try {
    summary = JSON.parse(res.body);
  } catch (e) {
    console.error(`summary parse error: ${e}`);
    return;
  }

  const { total, processed, failed, requested } = summary;
  const accounted = processed + failed + requested;
  const consistency = total === accounted;

  console.log(`  total=${total} processed=${processed} failed=${failed} requested=${requested}`);
  console.log(`  accounted=${accounted} diff=${total - accounted} consistent=${consistency}`);

  if (!consistency) {
    console.warn(`WARNING: summary inconsistency! total(${total}) != processed+failed+requested(${accounted})`);
  }

  const failedRatio = total > 0 ? ((failed / total) * 100).toFixed(2) : '0.00';
  if (failed > 0) {
    console.log(`  FAILED ratio: ${failedRatio}%`);
  }

  console.log('==========================');
}

export function handleSummary(data) {
  const dur = data.metrics.http_req_duration?.values;
  if (!dur) {
    console.error('missing http_req_duration metrics');
    return {};
  }
  console.log('========================================');
  console.log('  EXTERNAL-PROCESSOR RESULTS');
  console.log('========================================');
  console.log(`  avg     : ${(dur.avg || 0).toFixed(2)} ms`);
  console.log(`  min     : ${(dur.min || 0).toFixed(2)} ms`);
  console.log(`  med     : ${(dur.med || 0).toFixed(2)} ms`);
  console.log(`  max     : ${(dur.max || 0).toFixed(2)} ms`);
  console.log(`  p(90)   : ${(dur['p(90)'] || 0).toFixed(2)} ms`);
  console.log(`  p(95)   : ${(dur['p(95)'] || 0).toFixed(2)} ms`);
  console.log(`  p(99)   : ${(dur['p(99)'] || 0).toFixed(2)} ms`);
  console.log(`  p(99.9) : ${(dur['p(99.9)'] || 0).toFixed(2)} ms`);
  console.log(`  p(99.99): ${(dur['p(99.99)'] || 0).toFixed(2)} ms`);
  console.log(`  requests: ${data.metrics.http_reqs?.values?.count || 0}`);
  console.log(`  fails   : ${data.metrics.http_req_failed?.values?.fails || 0}`);
  console.log('========================================');
  return { stdout: JSON.stringify({ metrics: data.metrics }, null, 2) };
}
