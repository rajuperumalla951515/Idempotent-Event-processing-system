# Idempotent Event Processing System

A Go 1.22 payment-webhook pipeline using Gin, Kafka, Redis, and PostgreSQL, with a React 18 + TypeScript + Vite operations console. Kafka provides at-least-once delivery; a Redis lease suppresses ordinary duplicates, while PostgreSQL uniqueness and a single transaction protect the business effect if Redis is unavailable or a worker retries.

## Architecture

```text
Payment provider
      |
      | POST /webhooks/payment + X-Webhook-Signature
      v
 Gin API -- HMAC-SHA256 + canonical financial-field hash
      |
      | Kafka message keyed by payment_id
      v
 payment-webhooks topic (partitioned by key)
      |
      v
 Worker consumer group
      |                       |
      | Redis SET NX +        | Redis unavailable/timeout
      | monotonic fence       | (150ms operation timeout)
      +-----------+-----------+
                  v
        PostgreSQL transaction
        processed_events + orders + outbox_events
                  |
             Kafka offset commit

 Dashboard :3001 -- authenticated admin API --> Gin API
       |                                         |
       +-- database inspector / simulator --------+-- Prometheus metrics
```

```text
Provider        API/Kafka            Worker          Redis          PostgreSQL
   |                |                   |               |                |
   |-- signed POST->|                   |               |                |
   |                |-- keyed event --->|               |                |
   |<---- 202 ------|                   |-- INCR/SET NX->|                |
   |                |                   |-- BEGIN ---------------------->|
   |                |                   |  processed event, order, outbox|
   |                |                   |-- COMMIT --------------------->|
   |                |                   |-- fenced COMPLETED ---------->|
   |                |                   |-- commit Kafka offset          |
```

## Correctness properties and boundaries

- The API verifies the HMAC over the exact request bytes, validates the required critical fields, computes a SHA-256 hash from `event_id`, `payment_id`, `amount`, `currency`, and `status`, then publishes the event before returning `202`. `amount` is expressed in paise.
- Kafka messages are keyed by `payment_id`. Configure multiple partitions and worker replicas to increase concurrency.
- Redis lock acquisition uses `INCR` for fencing tokens and `SET NX EX 30`; completion is a Lua operation that checks the token and sets a 24-hour TTL. A Redis timeout or error (bounded by `REDIS_TIMEOUT`, default/cap 150ms) switches processing to PostgreSQL. Three consecutive failures open a one-second circuit breaker.
- The database event record, order update, and outbox insert commit atomically. Duplicate `event_id` values and unique `payment_id` constraints prevent a duplicate business effect. The outbox makes downstream publication recoverable; downstream consumers must also be idempotent.
- This is exactly-once **database business execution**, not exactly-once delivery to an external payment provider or arbitrary downstream service.
- Since ingestion is asynchronous, payload mismatch is detected and logged by the worker after the API has acknowledged `202`; that request cannot subsequently receive HTTP `422`. The mismatch counter and logs identify the rejected message.
- PostgreSQL fallback serializes duplicate event IDs through the primary key. Fallback order updates preserve the stored fencing-token high-water mark; event-ID uniqueness remains the authoritative duplicate guard when Redis is unavailable.

## Local startup

Prerequisites: Docker Compose, Go 1.22+, and optionally [k6](https://k6.io/) for the load test.

```powershell
Copy-Item .env.example .env
# Replace WEBHOOK_SECRET, DEMO_ADMIN_TOKEN, and POSTGRES_PASSWORD in .env.
# Use URL-safe password characters for POSTGRES_PASSWORD.
docker compose up --build -d
```

The local compose file starts PostgreSQL, Redis, a single-node Kafka KRaft broker, an initializer that creates the topic before clients join, the API, one worker, Prometheus, Grafana, and the dashboard. PostgreSQL initializes from `db/init.sql` on the first startup. Open the dashboard at `http://localhost:3001`; API endpoint: `http://localhost:8080`; API metrics: `http://localhost:8080/metrics`; worker metrics are scraped internally at `http://worker:8081/metrics`; Prometheus: `http://localhost:9090`; Grafana: `http://localhost:3000`.

Generate a local admin token with PowerShell and copy it into `.env` as `DEMO_ADMIN_TOKEN` before starting Compose:

```powershell
$rng = [Security.Cryptography.RandomNumberGenerator]::Create()
$bytes = New-Object byte[] 32
$rng.GetBytes($bytes)
[Convert]::ToBase64String($bytes)
```

The admin endpoints (`/api/state`, `/api/demo/trigger`, `/api/demo/redis-toggle`, and `/api/metrics-summary`) require `X-Admin-Token`. The dashboard proxies these requests server-side, so the token is not sent to browser JavaScript. CORS is restricted to `DASHBOARD_ORIGIN`; it is not used as authentication.

The dashboard is a fixed-frame developer console built with React 18, TypeScript, Vite, Tailwind CSS, and Lucide. Its Nginx container serves the static frontend on `http://localhost:3001` and proxies authenticated console API requests to the Go API; `DEMO_ADMIN_TOKEN` stays server-side and is never exposed to browser code. KPI and table data refresh every two seconds by default. Prometheus scrapes service metrics every 5 seconds, so KPI changes can lag slightly.

The console provides an event stream, orders ledger, transactional outbox, Redis lock inspector, mismatch view, and webhook workbench. The workbench can send a signed payment, fire 50 concurrent copies of one event, reuse an event ID with a changed amount, submit a deliberately invalid HMAC, and toggle the shared Redis outage simulation. Payload drift is accepted by HTTP ingress and detected asynchronously by the worker. The Redis simulation stores a shared flag; workers skip lock acquisition while it is active and exercise PostgreSQL fallback without stopping the Redis container.

The authenticated console API is available through the dashboard proxy at `/api/console/overview`, `/api/console/events`, `/api/console/orders`, `/api/console/outbox`, `/api/console/redis-locks`, `/api/console/workbench/preview`, `/api/console/workbench/fire`, and `/api/console/chaos/redis`. Requests made directly to the Go API require the `X-Admin-Token` header.

To run additional workers in the same consumer group:

```powershell
docker compose up --build --scale worker=3
```

Each worker uses its container hostname as its worker identifier. Kafka is available to other containers at `kafka:9092` and to host tools at `localhost:29092`. The local broker has one replica and is for development/testing, not a production availability configuration.

## Tests

Unit tests:

```powershell
go test ./...
```

The database/Redis integration tests are opt-in and use unique test records. Start the compose dependencies, then run:

```powershell
$env:RUN_INTEGRATION = "1"
$env:DATABASE_URL = "postgres://events:replace-with-a-local-password@localhost:5432/events?sslmode=disable"
$env:REDIS_ADDR = "localhost:6379"
go test ./tests -v
```

They verify sequential duplicate suppression and payload mismatch, 50 concurrent executions with Redis unavailable, and a stale fencing-token rejection. `TestConcurrentPostgresFallback` uses a deliberately unreachable Redis endpoint; it does not stop or modify your Redis server.

## Concurrency blast test

Set a fresh `EVENT_ID` and `PAYMENT_ID` for each run. The script sends 500 requests (50 virtual users, 10 parallel requests per user), all with the same signed event.

```powershell
$env:WEBHOOK_SECRET = "the-same-secret-as-.env"
$env:EVENT_ID = "k6-event-2026-unique"
$env:PAYMENT_ID = "k6-payment-2026-unique"
k6 run tests/load-test.js
```

Verify the single order after the worker has drained the topic:

```powershell
$env:DATABASE_URL = "postgres://events:replace-with-a-local-password@localhost:5432/events?sslmode=disable"
$env:VERIFY_PAYMENT_ID = $env:PAYMENT_ID
go run ./cmd/verify-order
```

## Redis outage and chaos demos

The integration test above exercises the fallback path without disrupting Redis for other services. For a live dashboard demo, open `http://localhost:3001` and enable **Simulate Redis outage**. Trigger a duplicate burst and observe the fallback counter and database rows; disable the switch to restore normal Redis locking. The simulation flag is shared by worker replicas and does not stop or disconnect Redis itself.

To demonstrate a real Redis outage instead, you can stop Redis and send a burst with unique IDs; restore Redis after processing:

```powershell
docker compose stop redis
# Send signed requests or run the k6 script. API/worker must be running.
docker compose start redis
```

Optional worker fault injection uses `CHAOS_DELAY_MS` to delay processing after lock acquisition and `CHAOS_CRASH_AFTER_LOCK=true` to crash after acquiring a lock. Set these only in a disposable local environment; the lock lease expires after 30 seconds and Kafka retries uncommitted work.

## Metrics

Both services expose Prometheus metrics: `webhooks_received_total`, `idempotency_duplicates_blocked_total`, `idempotency_payload_mismatch_total`, `redis_lock_contention_total`, `redis_fallback_executions_total`, and `event_processing_duration_seconds`.

## Configuration and security

Configuration is read from environment variables; see [.env.example](.env.example). Do not use the development credentials in production. Use TLS and authenticated Kafka/Redis/PostgreSQL connections, secret management, appropriate Kafka replication/retention, database backups, and monitored outbox delivery before production deployment.
