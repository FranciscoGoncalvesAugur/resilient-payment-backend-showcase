const express = require('express');
const app = express();
app.use(express.json());

const PORT = parseInt(process.env.PORT || '8001');
const TOKEN = process.env.X_RINHA_TOKEN || 'local-demo-token';

// state
let payments = [];
let delayMs = 0;
let failureRate = 0.0;   // 0.0 = never fail, 1.0 = always fail
let failureMode = false;  // true = always fail

function sleep(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

// POST /payments
app.post('/payments', async (req, res) => {
  const token = req.headers['x-rinha-token'];
  if (!token || token !== TOKEN) {
    return res.status(401).json({ error: 'invalid token' });
  }

  if (failureMode) {
    return res.status(503).json({ error: 'simulated failure' });
  }

  if (delayMs > 0) {
    await sleep(delayMs);
  }

  const payment = {
    correlationId: req.body.correlationId,
    amount: req.body.amount,
    requestedAt: req.body.requestedAt,
    processedAt: new Date().toISOString(),
  };
  payments.push(payment);
  res.status(201).json({ status: 'SUCCESS', correlationId: payment.correlationId });
});

// GET /payments-summary
app.get('/payments-summary', (req, res) => {
  const from = req.query.from;
  const to = req.query.to;
  const filtered = payments.filter(p => {
    if (from && p.requestedAt < from) return false;
    if (to && p.requestedAt > to) return false;
    return true;
  });
  const total = filtered.reduce((s, p) => s + p.amount, 0);
  res.json({ total: total, count: filtered.length, from: from || '', to: to || '' });
});

// POST /purge-payments
app.post('/purge-payments', (req, res) => {
  const count = payments.length;
  payments = [];
  res.json({ purged: count });
});

// PUT /admin/configurations/delay
app.put('/admin/configurations/delay', (req, res) => {
  delayMs = parseInt(req.body.delay || '0');
  console.log(`[config] delay set to ${delayMs}ms`);
  res.json({ delay: delayMs });
});

// PUT /admin/configurations/failure
app.put('/admin/configurations/failure', (req, res) => {
  const raw = req.body.failure;
  failureMode = raw === true || raw === 'true';
  console.log(`[config] failure mode set to ${failureMode}`);
  res.json({ failure: failureMode });
});

// health
app.get('/health', (req, res) => res.json({ status: 'ok', port: PORT }));

app.listen(PORT, () => {
  console.log(`[processor-mock] listening on port ${PORT}`);
});
