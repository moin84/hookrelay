# Webhook dispatcher service

## What it does

`webhook-dispatcher-svc` consumes `hookrelay.WEBHOOK` messages from RabbitMQ and sends signed JSON requests to registered endpoints. It classifies responses, records attempts, and schedules retries or routes failures to `hookrelay.WEBHOOK.DLQ`.

## How it works

1. The worker locks the eligible delivery in PostgreSQL by ID and version. It acknowledges a stale message without making a network request.
2. A PostgreSQL advisory lock permits one in-flight request per endpoint across replicas. After acquiring it, the worker reads the endpoint's current status, URL, and signing secrets. If the lock is busy or the delivery arrives before the minimum request interval elapses, the worker defers it through the outbox without increasing the attempt count.
3. The worker validates the URL, checks resolved addresses at connection time, and dials a checked address. The HTTP client disables redirects and outbound proxies. Compose allows the exact hostname `chaos-receiver` for local testing.
4. It sends the event envelope in an HTTP `POST`, signing the exact body with HMAC-SHA-256. `X-Signature-256` carries the current signature as `sha256=<hex-digest>`. If a second secret has been staged, `X-Signature-256-Next` carries its signature. Receivers verify the raw body using the UTF-8 bytes of the corresponding secret.
5. The worker commits the attempt, the delivery state, and any retry or dead-letter outbox record before acknowledging the broker message.

| Result | Delivery behavior |
| --- | --- |
| HTTP 2xx | Records `DELIVERED` |
| Connection failure, timeout, HTTP 408, 429, or 5xx | Schedules a retry with capped exponential backoff and jitter. A valid `Retry-After` can extend the delay up to 24 hours. The delivery moves to the DLQ when the attempt limit is reached. |
| HTTP 410 | Sends the delivery to the DLQ and quarantines the endpoint if it is still active at the same URL |
| Other non-2xx responses or a blocked destination | Sends the delivery to the DLQ |
| Paused tenant or inactive endpoint | Records a blocked attempt and sends the delivery to the DLQ without issuing a request |

## When it runs

It handles a webhook delivery when its initial message, scheduled retry, or manual replay arrives. A replay uses the endpoint's current URL and secrets. If a receiver accepts a request just before a worker crashes, that request can be repeated. Receivers can deduplicate work using `X-Delivery-ID` with `X-Delivery-Run`, which remain stable across retries within a run.

## Why it is separate

Webhook receivers vary in latency and reliability. A bounded worker pool, endpoint-level locking, and strict outbound timeouts help keep one slow destination from consuming the entire pool. The dispatcher can scale independently of the producer API and the email channel.

## Run and inspect

The local health and metrics port is 8082. Worker settings include `WORKERS`, `OUTBOUND_TIMEOUT_SECONDS`, `MAX_ATTEMPTS`, `RETRY_BASE_MS`, and `RETRY_MAX_MS`. `ENDPOINT_INTERVAL_MS` controls the minimum start-to-start spacing for one endpoint and defaults to 250 ms. `/readyz` checks PostgreSQL and requires an active RabbitMQ consumer. Inspect attempts and repair or resume an endpoint through the [operations service](ops-svc.md).

Read the [HTTP dispatcher](../services/webhook-dispatcher-svc/internal/dispatch/webhook.go) and [shared delivery transaction](../internal/platform/store/process.go).
