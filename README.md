# Resilient Payment Backend Showcase

Public, synthetic engineering demonstration of a reactive payment-routing backend. It is a portfolio artifact: it demonstrates design choices and locally reproducible behavior, not operation in a regulated payment environment.

## What this repository demonstrates

- reactive ingestion with bounded windowing and concurrency;
- routing between a default and a fallback processor;
- circuit breaker, bulkhead, timeout, retry, and rate limiting;
- append-only payment events plus a query projection;
- Micrometer/Prometheus metrics and a Grafana dashboard;
- k6 scenarios for steady load and injected delay/failure.

## Architecture

```text
client -> gateway -> payment-router (2 instances) -> processor mocks
                    |                 |
                    +-> events        +-> projections -> PostgreSQL
                                                |
client -> gateway -> summary-service -----------+
```

The processor token is configuration (`PROCESSORS_TOKEN`), never a runtime admin mutation. The bundled default is a local-only demonstration value.

## Run locally

Requirements: Docker Compose. k6 is optional.

```bash
cd infra
PROCESSORS_TOKEN=local-demo-token docker compose up --build
```

Then:

```bash
curl -X POST http://localhost:9999/payments \
  -H 'content-type: application/json' \
  -d '{"correlationId":"demo-1","amount":42.50}'

curl http://localhost:9999/payments-summary
```

Run a synthetic load scenario:

```bash
k6 run -e RATE=100 -e DURATION=30s k6/test-external-processor.js
```

## Evidence boundary

The code supports inspection of the mechanisms above. Performance numbers are environment-specific and are not asserted by the source alone. See [verification/RESULT.md](verification/RESULT.md) and [DISCLOSURE.md](DISCLOSURE.md).

## Known gaps

- no transactional outbox or message broker;
- no event schema evolution or aggregate version checks;
- no event replay/rebuild workflow;
- no dead-letter queue;
- no claim of exactly-once delivery;
- no production, regulatory, or third-party validation.

No open-source license is granted by default. The repository is provided for inspection and evaluation.
