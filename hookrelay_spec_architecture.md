# HookRelay — Multi-Channel Webhook & Email Relay Microservices (Go + PostgreSQL)

## 1. App Idea & Scenario
**HookRelay** is a reliable, multi-tenant **event delivery & notification relay** service. Internal applications (e.g., an e-commerce store, payment service, or B2B SaaS backend) drop off domain events like `order.paid`, `shipment.delayed`, or `payout.failed` and immediately receive `202 Accepted`. HookRelay handles the hard parts asynchronously:
1. **Webhook Delivery:** Delivers signed HTTP webhooks to customer/partner URLs with exponential backoff, jitter, rate limiting, and Dead-Letter Queue (DLQ) quarantine.
2. **Email Notifications (Pluggable Providers):** Sends transactional emails (e.g., order receipts or *"your webhook endpoint was paused"* alerts). **Brevo** is the initial provider, hidden behind a clean `EmailProvider` interface so adding **Resend**, **AWS SES**, **SendGrid**, or **Mailpit (local dev)** requires zero changes to core business logic.
3. **Observability & Replay:** Gives operators a cursor-paginated delivery log, health/failure metrics, zero-downtime secret rotation, and safe manual replay for failed/DLQ deliveries.

---

## 2. Tech Stack
* **Language & HTTP:** Go 1.22+ (`net/http` or `chi`, `log/slog`)
* **Database:** PostgreSQL 16+ (`pgx/v5` + `pgxpool`, `sqlc`, `goose` migrations)
* **Messaging / Broker:** RabbitMQ or Kafka/Redpanda *(topic/fan-out exchanges for webhooks vs. emails + DLQ routing)*
* **Email Provider:** **Brevo** (initial adapter) + **Mailpit** (local SMTP testing in Docker)
* **Infra & Testing:** `docker-compose.yml`, `/healthz`, `/readyz`, `/metrics` (Prometheus), `go test -race ./...`, `tools/chaos-receiver`

---

## 3. High-Level Architecture (4 Microservices + Test Harness)

```text
Internal Apps / Producers
         │
         ▼
1. ingest-svc (HTTP API)
   - Validates event_id, tenant auth, schema & payload size
   - Writes event + outbox/delivery records to PostgreSQL
   - Publishes event to Message Broker (returns 202 Accepted)
         │
         ▼
  [ Message Broker: RabbitMQ / Redpanda ]
     ├──► webhook queue ──► 2. webhook-dispatcher-svc
     │                         - Bounded worker pool & per-endpoint rate limit
     │                         - HMAC SHA-256 signing (X-Signature-256)
     │                         - Timeouts, backoff + jitter, 429 Retry-After
     │                         - Routes permanent failures to Webhook DLQ
     │
     └──► email queue   ──► 3. email-dispatcher-svc
                               - Consumes notification / alert events
                               - Uses pluggable EmailProvider interface
                               - Default: Brevo adapter (swappable via config)
                               - Retries transient 5xx/429 -> Email DLQ

4. ops-svc (Control Plane HTTP API)
   - Manages tenants, webhook endpoints, subscriptions, and secret rotation
   - Cursor-paginated delivery & attempt history (PostgreSQL)
   - Safe replay API (re-enqueues DLQ/failed deliveries)

5. tools/chaos-receiver (Local/CI Test Only)
   - Simulates 200 OK, flaky 5xx, 429 Retry-After, slow timeouts, and dead 410s
```

---

## 4. Code Architecture & Monorepo Layout

To keep the codebase clean, maintainable, and easy to scale without duplicating boilerplate, use a **Go workspace / monorepo** with strict boundaries:
* **No microservice imports another microservice's `internal/` package.**
* **Shared, thin contracts/utilities** live in `pkg/` (or `internal/platform` per service if you prefer full isolation).
* **Ports & Adapters (Hexagonal) inside each worker:** Core delivery/retry logic depends on Go interfaces (`Repository`, `Publisher`, `EmailProvider`), never directly on Brevo's SDK or `pgx`.

```text
hookrelay/
├── docker-compose.yml              # Postgres, RabbitMQ/Redpanda, Mailpit, Chaos Receiver, services
├── Makefile                        # migrate, sqlc, test-race, run-local
├── migrations/                     # Versioned SQL migrations (goose)
│   ├── 00001_init_schema.sql
│   └── 00002_partition_attempts.sql
├── pkg/                            # Small, stable shared libraries (zero business logic)
│   ├── events/                     # Shared broker event envelopes & JSON schemas
│   ├── logging/                    # Structured slog setup + trace_id propagation
│   ├── metrics/                    # Prometheus registry helpers
│   └── httpx/                      # Health handlers (/healthz, /readyz) & JSON error helpers
├── services/
│   ├── ingest-svc/
│   │   ├── cmd/api/main.go         # Composition root (wiring config, DB, broker, HTTP server)
│   │   └── internal/
│   │       ├── config/             # Env parsing & validation
│   │       ├── http/               # Route handlers & request validation
│   │       ├── service/            # Ingest use-case (idempotency, size guard, outbox)
│   │       ├── repository/         # pgx/sqlc queries
│   │       └── publisher/          # Broker publisher adapter
│   ├── webhook-dispatcher-svc/
│   │   ├── cmd/worker/main.go
│   │   └── internal/
│   │       ├── config/
│   │       ├── consumer/           # Broker consumer loop & ack/nack/DLQ handling
│   │       ├── dispatch/           # Core delivery engine, backoff + jitter, rate limiter
│   │       ├── signer/             # HMAC SHA-256 signing & dual-secret support
│   │       └── repository/         # Attempt logging & delivery state updates
│   ├── email-dispatcher-svc/
│   │   ├── cmd/worker/main.go
│   │   └── internal/
│   │       ├── config/             # Selects EMAIL_PROVIDER=brevo | mailpit | resend
│   │       ├── consumer/           # Broker consumer loop & ack/nack/DLQ handling
│   │       ├── service/            # Notification orchestration & retry policy
│   │       ├── provider/           # <-- Pluggable Email Provider Strategy
│   │       │   ├── provider.go     # EmailProvider interface + Message/Error types
│   │       │   ├── brevo/          # Brevo REST API adapter
│   │       │   ├── mailpit/        # Local SMTP adapter for dev/testing
│   │       │   └── resend/         # (Future) Drop-in adapter
│   │       └── repository/         # Email delivery status & dedup tracking
│   └── ops-svc/
│       ├── cmd/api/main.go
│       └── internal/
│           ├── config/
│           ├── http/               # Endpoints, deliveries, secret rotation, replay routes
│           ├── service/            # Replay orchestration & key rotation rules
│           ├── cursor/             # Opaque base64url keyset pagination codec
│           └── repository/         # Read/control-plane PostgreSQL queries
└── tools/
    └── chaos-receiver/             # Flaky mock HTTP receiver for integration & load tests
        └── cmd/main.go
```

---

## 5. Pluggable Email Provider Design (Brevo Today, Any Provider Tomorrow)

Inside `services/email-dispatcher-svc/internal/provider/provider.go`:

* **Interface Contract:**
  ```go
  package provider

  import "context"

  type Message struct {
      IdempotencyKey string
      To             []string
      From           string
      Subject        string
      HTMLBody       string
      TextBody       string
      Tags           []string
  }

  type SendResult struct {
      ProviderName string
      MessageID    string
  }

  // EmailProvider abstracts third-party email APIs (Brevo, Resend, SES, Mailpit).
  type EmailProvider interface {
      Name() string
      Send(ctx context.Context, msg Message) (SendResult, error)
  }
  ```
* **Typed Error Classification:** Providers return standardized errors (e.g., `ErrRateLimited`, `ErrTemporary`, `ErrPermanent`) so the consumer knows whether to **retry with backoff** or **send straight to the DLQ** without knowing Brevo's HTTP status codes.
* **Factory Wiring (`cmd/worker/main.go`):** Switch providers via `EMAIL_PROVIDER=brevo` (or `mailpit` locally, `resend`/`ses` later). Adding a new provider only requires creating one new package under `internal/provider/` and registering it in the factory.

---

## 6. Core PostgreSQL Schema (Simplified)

* **`tenants`**: `id`, `name`, `api_key_hash`, `status`, `created_at`
* **`endpoints`**: `id`, `tenant_id`, `url`, `subscribed_events[]`, `signing_secret_current`, `signing_secret_next`, `status` (`ACTIVE` | `PAUSED` | `QUARANTINED`), `created_at`
* **`events`**: `id`, `event_id` (`UNIQUE` per tenant for idempotency), `tenant_id`, `event_type`, `payload` (`JSONB`), `occurred_at`, `created_at`
* **`deliveries`**: `id`, `event_id`, `channel` (`WEBHOOK` | `EMAIL`), `target` (endpoint ID or email address), `status` (`PENDING` | `RETRYING` | `DELIVERED` | `DLQ`), `attempt_count`, `next_retry_at`, `last_error`, `created_at`, `updated_at`
* **`delivery_attempts`** *(range-partitioned by `attempted_at`)*: `id`, `delivery_id`, `status_code`, `latency_ms`, `error_message`, `attempted_at`

---

## 7. API Contracts

* **`POST /v1/events`** (`ingest-svc`)
  * Accepts `event_id`, `tenant_id`, `event_type`, `payload`, optional `email_recipient` / `notify_email`.
  * Returns `202 Accepted` with `{ "event_id": "...", "status": "queued" }`.
* **`POST /v1/endpoints`** (`ops-svc`)
  * Registers a webhook URL, subscribed event types, and generates the initial signing secret.
* **`POST /v1/endpoints/{id}/rotate-secret`** (`ops-svc`)
  * Generates `signing_secret_next` for zero-downtime dual-key rotation.
* **`GET /v1/deliveries`** (`ops-svc`)
  * Query params: `tenant_id` (required), `channel` (`WEBHOOK` | `EMAIL`), `status`, `limit` (`1..200`), `cursor`.
  * Returns `{ "items": [...], "next_cursor": "...", "has_more": true }`.
* **`POST /v1/deliveries/{id}/replay`** (`ops-svc`)
  * Safely re-enqueues a `DLQ` or `FAILED` delivery back onto the broker.

---

## 8. Non-Functional Requirements & Failure Cases to Prove
1. **Idempotency:** Duplicate `event_id` submissions or broker redeliveries must not produce duplicate state corruption.
2. **Backoff & Jitter:** Transient `5xx`, timeouts, and `429 Retry-After` must back off with bounded jitter and move to DLQ after max attempts.
3. **Noisy-Neighbor Isolation:** Per-endpoint concurrency caps and strict HTTP client timeouts so one slow receiver never blocks healthy tenants.
4. **Security:** HMAC SHA-256 payload signatures (`X-Signature-256`), dual-key rotation, request body size limits, and SSRF protection on outbound webhook URLs.
5. **Observability:** Structured JSON logs (`log/slog`), `trace_id` propagation across HTTP -> broker -> worker, `/healthz`, `/readyz`, and Prometheus metrics (`/metrics`).

---

## 9. Recommended Build Phases
1. **Phase 1 (Vertical Slice):** `docker-compose.yml` + PostgreSQL migrations + `ingest-svc` -> broker -> `webhook-dispatcher-svc` -> `chaos-receiver` (200 OK).
2. **Phase 2 (Reliability):** Retries with exponential backoff + jitter, `delivery_attempts` logging, DLQ routing, and idempotency checks.
3. **Phase 3 (Email Service):** `email-dispatcher-svc` with `EmailProvider` interface, `mailpit` adapter (local dev), and `brevo` adapter (production/staging).
4. **Phase 4 (Control Plane):** `ops-svc` cursor pagination, secret rotation, and safe `POST /v1/deliveries/{id}/replay` + automated `go test -race ./...` failure tests.