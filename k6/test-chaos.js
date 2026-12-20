import http from 'k6/http';
import { check, group, sleep } from 'k6';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';
import { Counter } from 'k6/metrics';
const TARGET_RATE = __ENV.RATE ? parseInt(__ENV.RATE) : 300;
const TARGET_DURATION = __ENV.DURATION || '70s';

export const options = {
  summaryTrendStats: ['avg', 'min', 'med', 'max', 'p(90)', 'p(95)', 'p(99)', 'p(99.9)', 'count'],
  thresholds: {
    http_req_duration: ['p(99.9) < 5000'],
    http_req_failed: ['rate < 0.10'],
  },
  scenarios: {
    chaos_payments: {
      executor: 'constant-arrival-rate',
      rate: TARGET_RATE,
      timeUnit: '1s',
      duration: TARGET_DURATION,
      preAllocatedVUs: 100,
      maxVUs: 400,
    },
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:9999';
const TOKEN = __ENV.TOKEN || 'local-demo-token';

const chaosStages = [
  { time: 0,  label: 'stage-00-baseline',         defaultDelay: 0,    defaultFailure: false, fallbackDelay: 0,    fallbackFailure: false },
  { time: 10, label: 'stage-01-default-slow',      defaultDelay: 100,  defaultFailure: false, fallbackDelay: 0,    fallbackFailure: false },
  { time: 20, label: 'stage-02-default-failing',   defaultDelay: 100,  defaultFailure: true,  fallbackDelay: 0,    fallbackFailure: false },
  { time: 30, label: 'stage-03-both-chaos',        defaultDelay: 2000, defaultFailure: true,  fallbackDelay: 1000, fallbackFailure: true },
  { time: 40, label: 'stage-04-recovery',          defaultDelay: 20,   defaultFailure: false, fallbackDelay: 20,   fallbackFailure: false },
  { time: 50, label: 'stage-05-fallback-slow',     defaultDelay: 0,    defaultFailure: false, fallbackDelay: 5000, fallbackFailure: false },
];

const transactionsSuccess = new Counter('transactions_success');
const transactionsFailed = new Counter('transactions_failed');

function configureProcessor(processor, delay, failure) {
  http.post(`${BASE_URL}/admin/delay`, JSON.stringify({ processor, delay }), {
    headers: { 'Content-Type': 'application/json' },
    timeout: '5s',
  });
  http.post(`${BASE_URL}/admin/failure`, JSON.stringify({ processor, failure }), {
    headers: { 'Content-Type': 'application/json' },
    timeout: '5s',
  });
}

export function setup() {
  http.post(`${BASE_URL}/admin/purge-payments`);
  configureProcessor('default', 0, false);
  configureProcessor('fallback', 0, false);
  console.log('setup: processors purged and reset to baseline');
}

export default function () {
  const elapsed = __ITER * 0.2;
  const activeStage = chaosStages
    .filter(s => elapsed >= s.time)
    .pop();

  if (activeStage && __ITER % 50 === 0) {
    configureProcessor('default', activeStage.defaultDelay, activeStage.defaultFailure);
    configureProcessor('fallback', activeStage.fallbackDelay, activeStage.fallbackFailure);
    if (__ITER % 200 === 0) {
      console.log(`stage=${activeStage.label} default=${activeStage.defaultDelay}ms/${activeStage.defaultFailure} fallback=${activeStage.fallbackDelay}ms/${activeStage.fallbackFailure}`);
    }
  }

  const correlationId = uuidv4();
  const payload = JSON.stringify({ correlationId, amount: 19.90 });

  const res = http.post(`${BASE_URL}/payments`, payload, {
    headers: { 'Content-Type': 'application/json' },
    timeout: '10s',
  });

  const ok = res.status >= 200 && res.status < 300;
  check(res, { 'payment accepted': () => ok });
  if (ok) {
    transactionsSuccess.add(1);
  } else {
    transactionsFailed.add(1);
  }
}

export function handleSummary(data) {
  const dur = data.metrics.http_req_duration?.values;
  const successCount = data.metrics.transactions_success?.values?.count || 0;
  const failCount = data.metrics.transactions_failed?.values?.count || 0;
  const total = successCount + failCount;

  console.log('========================================');
  console.log('  CHAOS TEST - REAL RINHA PROCESSORS');
  console.log('========================================');
  console.log(`  avg     : ${(dur?.avg || 0).toFixed(2)} ms`);
  console.log(`  min     : ${(dur?.min || 0).toFixed(2)} ms`);
  console.log(`  med     : ${(dur?.med || 0).toFixed(2)} ms`);
  console.log(`  max     : ${(dur?.max || 0).toFixed(2)} ms`);
  console.log(`  p(90)   : ${(dur?.['p(90)'] || 0).toFixed(2)} ms`);
  console.log(`  p(95)   : ${(dur?.['p(95)'] || 0).toFixed(2)} ms`);
  console.log(`  p(99)   : ${(dur?.['p(99)'] || 0).toFixed(2)} ms`);
  console.log(`  p(99.9) : ${(dur?.['p(99.9)'] || 0).toFixed(2)} ms`);
  console.log(`  requests: ${total}`);
  console.log(`  success : ${successCount} (${total > 0 ? (successCount/total*100).toFixed(1) : 0}%)`);
  console.log(`  fails   : ${failCount}`);
  console.log('========================================');
  console.log('  Chaos Stages:');
  chaosStages.forEach(s => console.log(`    ${s.label}: default(delay=${s.defaultDelay}ms fail=${s.defaultFailure}) fallback(delay=${s.fallbackDelay}ms fail=${s.fallbackFailure})`));
  console.log('========================================');

  return { stdout: JSON.stringify({ metrics: data.metrics }, null, 2) };
}
