# RabbitMQ Event-Driven Microservices Lab

Educational e-commerce workflow with RabbitMQ, Node.js/Express, Next.js, PostgreSQL, Docker Compose, Prometheus, Grafana and OpenTelemetry. Revised from Rabbit Enterprise v2 to address retry, message loss and idempotency problems. Local lab, not a production-ready application.

## Architecture

```mermaid
flowchart TD
  UI[Next.js] -->|HTTP| API[Order API]
  API --> DB[(PostgreSQL: orders / inbox / outbox)]
  DB --> Relay[Outbox Relay]
  Relay -->|Publisher Confirms| R[RabbitMQ topic exchanges and queues]
  R --> Stock[Stock workers]
  R --> Pay[Payment workers]
  R --> Ship[Shipping workers]
  R --> Notify[Notification workers]
  R --> Analytics[Analytics workers]
  R --> API
  Stock --> DB
  Pay --> DB
  Ship --> DB
  Notify --> DB
  Analytics --> DB
  API -->|SSE| UI
  API -->|Best-effort HTTP| Webhook[Webhook receiver]
```

Business stages: order.created → stock.reserved → payment.approved → shipment.created → notification.sent. Each stage commits an inbox entry and outgoing messages in one PostgreSQL transaction. A single relay publishes committed outbox rows using mandatory routing and publisher confirms. Each stage also writes timeline events through the outbox. Stock and payment failures produce up to three delayed retries, then a terminal event and notification. All services declare the same durable topology before accepting traffic.

## Quick start (macOS / Docker Desktop)

Requires Docker Desktop with Compose v2; Node.js 22 on the host is optional for tests. Use a fresh project/volumes; stop the previous Kafka or RabbitMQ lab if it occupies the same ports.

```bash
cp .env.example .env
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
```

`schema-init` exiting with code 0 is expected. It applies idempotent schema DDL. Initial image downloads/builds can take time. The sample environment contains local-only credentials; do not reuse real credentials or expose the services to the internet. All published ports bind to loopback.

| Interface | URL | Local credentials |
|---|---|---|
| Next.js | http://localhost:3001 | none |
| Order API | http://localhost:3000/orders | none |
| RabbitMQ management | http://localhost:15672 | app / app123 |
| Grafana | http://localhost:3002 | admin / admin |
| Prometheus | http://localhost:9090 | none |
| Webhooks | http://localhost:4000/received | none |

Create orders in the UI or use curl:

```bash
curl -fsS -X POST http://localhost:3000/orders -H 'Content-Type: application/json' -d '{}'
curl -fsS -X POST http://localhost:3000/orders -H 'Content-Type: application/json' -d '{"failStock":true}'
curl -fsS -X POST http://localhost:3000/orders -H 'Content-Type: application/json' -d '{"failPayment":true}'
```

Expected results with default configuration:

- Success: NOTIFIED, progress 100%, one simulated notification.
- Stock failure: 3 stock.retrying.v1 events, then stock.failed.v1, order.deadlettered.v1, notification.failed.v1; one message retained in stock.dlq.queue. No payment stage.
- Payment failure: successful stock stage, 3 payment.retrying.v1 events, then payment.failed.v1, order.deadlettered.v1, notification.failed.v1; one message retained in payment.dlq.queue. No shipping stage.

There are four total attempts (initial attempt 0 plus retries 1–3); each retry waits approximately four seconds in a TTL queue. Inspect exchanges, bindings, queues and ready/unacked counts in RabbitMQ management. Do not consume the terminal DLQs during smoke tests.

## Scale workers

```bash
docker compose up -d --scale stock-service=3 --scale payment-service=3 --scale shipping-service=2 --scale notification-service=2
docker compose logs -f stock-service payment-service outbox-relay
```

Consumers compete for messages in the same queue. Prefetch is one per consumer (notification has two subscriptions). Prometheus uses Docker DNS service discovery to scrape replica IPs; verify targets in its UI. Keep order-api and outbox-relay at one replica for this lab (SSE cache is local and ordered relay delivery is easier to reason about). Collector accepts OTLP HTTP but no automatic AMQP trace propagation is implemented.

## Tests

```bash
node --test tests/*.test.js
# Requires a running Compose stack, Node 22 and the default local management port:
node --env-file=.env tests/smoke.js
```

The smoke test creates real orders, waits for terminal status, queries PostgreSQL to validate timeline/notifications/analytics, and verifies that both DLQs retain messages. Run with no unrelated traffic or manual DLQ consumption. It is also possible to stop the relay, create an order (HTTP 201 means database committed, not broker delivery), inspect pending outbox rows, restart relay and watch processing resume:

```bash
docker compose stop outbox-relay
curl -fsS -X POST http://localhost:3000/orders -H 'Content-Type: application/json' -d '{}'
docker compose exec postgres psql -U app -d orders_lab -c 'SELECT id,message_id,published_at FROM message_outbox ORDER BY id DESC LIMIT 10;'
docker compose start outbox-relay
```

## Source layout

- `apps/`: original microservices and UI. Stock/payment/shipping entry points invoke `shared/stage.js`.
- `shared/common.js`: PostgreSQL transaction and inbox, outbox enqueue, common RabbitMQ topology, confirm publication, consumer wrapper, metrics and tracing.
- `shared/logic.js`: pure event validation, retry plan, state ranks and stable IDs.
- `apps/order-api/src/relay.js`: asynchronous outbox publisher (separate Compose service).
- `infra/db/init.sql`: schema, inbox uniqueness, outbox and monotonic order status rank.
- `tests/`: unit and Compose smoke tests; `.gitlab-ci.yml` runs unit/syntax checks.
- `FIXES.md`: changes, guarantees and remaining limitations.

## Stop / reset

```bash
docker compose down
```

This preserves PostgreSQL and RabbitMQ volumes. Only for disposable lab data, `docker compose down -v` deletes those volumes permanently. Do not reuse an old v2 message backlog: inbox identity and envelope semantics changed. Back up old data separately. Changing `RETRY_DELAY_MS` on a persisted broker requires recreating the retry queues with the new immutable TTL arguments (or resetting disposable volumes).

## GitLab

Suggested project name: `rabbitmq-event-driven-microservices-lab`. The actual `.env` is ignored; commit `.env.example`. Check `git status` before committing. No external credentials or generated build outputs should be committed.
