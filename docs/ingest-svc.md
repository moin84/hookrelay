# Ingest service

## What it does

`ingest-svc` accepts tenant events on `POST /v1/events`. It determines which destinations should receive each event and persists the work. Its background outbox publisher sends initial deliveries, retries, dead-letter messages, and replays to RabbitMQ when they become due.

## How it works

1. The API validates the event and its request size. It requires a tenant UUID, an event ID, an event type, and a non-null JSON payload. It authenticates the caller's bearer key against the active tenant's stored key hash.
2. PostgreSQL enforces uniqueness on `(tenant_id, event_id)`. A matching resubmission returns `202 Accepted` and reuses the original delivery set. A reused ID returns `409 Conflict` if the event type, JSON payload, effective email recipient, or explicitly supplied occurrence time differs.
3. For a new event, one transaction writes the event, a webhook delivery for each active endpoint subscribed to its event type or `*`, and an email delivery when requested. A recipient enables email by default. Set `notify_email` to `false` to suppress it for the request, or to `true` with a recipient to request it explicitly.
4. The same transaction writes one outbox row per delivery. A successful commit returns `202 Accepted` with the producer's event ID and status `queued`. An event with no matching destinations is still accepted and stored.
5. The publisher locks due outbox rows, sends persistent messages containing the delivery ID, version, route, and trace ID, and deletes each row after RabbitMQ confirms publication. A publication failure leaves the row available for another try.

## When to use it

Call the ingest API after a business event has occurred, such as a confirmed payment. Preserve the same `event_id` and event data if the request needs to be retried. Use a new ID for a new business event. Inspect individual destination outcomes through the [operations service](ops-svc.md).

The publisher runs continuously. When RabbitMQ is unavailable, ingest can still accept events as long as PostgreSQL can commit. Due work publishes when the broker recovers. If ingest itself is down, pending outbox records wait for an ingest instance to resume publishing.

## Why it is separate

Producer requests finish at the PostgreSQL commit. Receiver latency, email-provider failures, and broker outages stay outside the request path. Writing the event and outbox together also closes the gap where an event could be saved without recording the intent to deliver it.

## Run and inspect

The local Compose API is on port 8080. Set `DATABASE_URL` and `AMQP_URL` when running the binary directly. `MAX_EVENT_BYTES` defaults to 262144 bytes. `/readyz` checks PostgreSQL. `hookrelay_events_total` tracks new and duplicate acceptances, and `hookrelay_outbox_published_total` tracks confirmed publications whose outbox deletion committed.

Read the [HTTP handler](../services/ingest-svc/internal/http/http.go), [PostgreSQL implementation](../internal/platform/store/store.go), and [publisher loop](../internal/platform/broker/outbox.go).
