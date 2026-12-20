# Verification result

## Evidence

`EVD-BE-401` — resilient reactive backend under synthetic load.

## Inspection criteria

- the router contains circuit-breaker, bulkhead, timeout, retry, and rate-limiter composition;
- routing can fall back to a secondary processor;
- requests, processed outcomes, and failures have explicit metrics;
- a correlation ID connects request, event, and projection records;
- Docker Compose provides isolated processors, PostgreSQL, gateway, routers, and summary service;
- k6 scenarios exercise normal and injected-failure paths.

## Result

Verified locally on 2026-12-20:

- Docker image builds completed for the gateway, payment router, summary service, and processor mock;
- the Compose model validated and the isolated stack reached healthy state;
- `GET /actuator/health` returned `UP`;
- `POST /payments` returned HTTP 202 with the submitted correlation ID;
- `GET /payments-summary` returned HTTP 200 and included the processed synthetic payments.

This establishes a reproducible local execution result (E2). It does not establish production behavior or a throughput claim.

## Limits

The evidence does not establish production scale, payment-domain authority, regulated operation, exactly-once transport, event replay, transactional outbox, or external assessment.
