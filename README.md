# HookRelay

HookRelay accepts tenant events and delivers them asynchronously to subscribed webhooks and, optionally, to an email recipient. The four Go services run with PostgreSQL 16 and RabbitMQ. The local stack also includes Mailpit and a configurable webhook receiver.

## Run locally

```sh
make run-local
make smoke
make test-race
```

Docker Compose starts and migrates PostgreSQL automatically. The smoke test requires Python 3 and uses the default Mailpit provider. `make migrate` runs migrations independently. `make sqlc` regenerates the checked-in PostgreSQL bindings. Use `docker compose down` to stop the stack and retain database and broker data.

| Local address | Service |
| --- | --- |
| http://127.0.0.1:8080 | Ingest API |
| http://127.0.0.1:8081 | Operations API |
| http://127.0.0.1:8082 | Webhook worker health and metrics |
| http://127.0.0.1:8083 | Email worker health and metrics |
| http://127.0.0.1:8084 | Chaos receiver |
| http://127.0.0.1:8025 | Mailpit inbox |
| http://127.0.0.1:15672 | RabbitMQ management, local credentials `hookrelay` / `hookrelay` |

Every process serves `/healthz`, `/readyz`, and `/metrics`. API responses include `X-Trace-ID`. You can send a 32-character hexadecimal trace ID on ingress to correlate the request, broker messages, and attempts.

### Send an event

The following example uses [jq](https://jqlang.org/) to extract values from the responses.

```sh
OPS=http://127.0.0.1:8081
ADMIN="Authorization: Bearer ${OPS_API_KEY:-hookrelay-local-dev-ops-key-00000000}"
TENANT=$(curl -fsS "$OPS/v1/tenants" -H "$ADMIN" -H 'Content-Type: application/json' \
  -d '{"name":"Store"}')
TENANT_ID=$(echo "$TENANT" | jq -r .id)
TENANT_KEY=$(echo "$TENANT" | jq -r .api_key)

curl -fsS "$OPS/v1/endpoints" -H "$ADMIN" -H 'Content-Type: application/json' \
  -d "{\"tenant_id\":\"$TENANT_ID\",\"url\":\"http://chaos-receiver:8080/ok\",\"subscribed_events\":[\"order.paid\"]}"

curl -fsS http://127.0.0.1:8080/v1/events -H "Authorization: Bearer $TENANT_KEY" \
  -H 'Content-Type: application/json' \
  -d "{\"tenant_id\":\"$TENANT_ID\",\"event_id\":\"order-42\",\"event_type\":\"order.paid\",\"payload\":{\"order_id\":42},\"email_recipient\":\"buyer@example.test\"}"

curl -fsS "$OPS/v1/deliveries?tenant_id=$TENANT_ID" -H "$ADMIN"
```

## API

The ingest API authenticates requests with the tenant API key. The operations API uses `OPS_API_KEY`. Tenant keys and webhook signing secrets are returned when created. Store them on receipt.

| Method and path | Request and behavior |
| --- | --- |
| `POST /v1/events` | Requires `tenant_id`, `event_id`, `event_type`, and a non-null JSON `payload`. Optional `occurred_at` uses RFC 3339 and defaults to the database time. Supplying `email_recipient` queues a basic notification unless `notify_email` is false. A matching resubmission returns 202. Reusing the ID with different content returns 409. |
| `POST /v1/tenants` | Supply `name` to create a tenant and receive its API key. |
| `PATCH /v1/tenants/{id}` | Set `status` to `ACTIVE` or `PAUSED`. |
| `POST /v1/endpoints` | Supply `tenant_id`, `url`, and `subscribed_events`. Use `["*"]` to subscribe to all events. |
| `PATCH /v1/endpoints/{id}?tenant_id=…` | Update `url`, `subscribed_events`, or `status` (`ACTIVE` or `PAUSED`). Set an endpoint to `ACTIVE` to resume it after quarantine. |
| `POST /v1/endpoints/{id}/rotate-secret?tenant_id=…` | Stage a next secret. Repeating the request returns the same staged value. |
| `POST /v1/endpoints/{id}/promote-secret?tenant_id=…` | Promote the staged secret after the receiver trusts it. |
| `GET /v1/deliveries?tenant_id=…` | Filter by `channel` and `status`. Supply `limit` from 1 to 200 and pass `next_cursor` back as `cursor` with the same filters. |
| `GET /v1/deliveries/{id}/attempts?tenant_id=…` | Page through attempt history with `limit` and `cursor`. |
| `POST /v1/deliveries/{id}/replay?tenant_id=…` | Queue a new run for a DLQ or failed delivery with an active tenant and endpoint. Previous attempts remain in history. |

## Delivery behavior

- A successful ingest commits the event, delivery rows, and outbox rows in one transaction. The outbox publisher uses RabbitMQ confirms and retains its rows until publication is confirmed. Ingest can accept events while RabbitMQ is unavailable.
- Dispatchers serialize work per delivery and commit attempt history, delivery state, and any retry or DLQ message together. Webhooks allow one in-flight request per endpoint across worker replicas. A busy endpoint is rescheduled without taking up a worker slot or consuming an attempt.
- Connection failures, timeouts, HTTP 408, 429, and 5xx are retried with exponential backoff and bounded jitter. A valid `Retry-After` can extend the delay up to 24 hours. Permanent failures go to the channel DLQ immediately. A webhook HTTP 410 also quarantines its endpoint.
- Webhook signatures use HMAC-SHA-256 over the exact request body and the UTF-8 bytes of the returned signing secret. Compare the `sha256=<hex-digest>` value in `X-Signature-256`. During rotation, `X-Signature-256-Next` carries the staged secret's signature. The request also includes `X-Event-ID`, `X-Delivery-ID`, `X-Delivery-Attempt`, and `X-Delivery-Run`.
- Network delivery is at least once. A worker crash after the recipient accepts a message can lead to a repeat. Webhook receivers can deduplicate on `X-Delivery-ID` and `X-Delivery-Run`. The Brevo adapter sends a stable idempotency key per run. Mailpit's SMTP adapter uses a stable Message-ID. The PostgreSQL state and attempt log suppress stale broker messages.
- Webhook URL checks run at registration and dispatch. The dispatcher resolves targets at connect time, checks all resolved addresses, dials a checked address, and disables redirects and outbound proxies. Compose allows the exact internal hostname `chaos-receiver` for testing.

The chaos receiver accepts POST requests on `/ok`, `/flaky` (two failures first), `/rate-limit` (one 429 with `Retry-After`), `/slow`, `/dead` (410), and `/unavailable` (503).

## Configuration

`DATABASE_URL` is required in all four services. `AMQP_URL` is required by ingest and both workers. Set `OPS_API_KEY` to a high-entropy value of at least 32 characters outside the local Compose stack. Workers accept `WORKERS`, `OUTBOUND_TIMEOUT_SECONDS`, `MAX_ATTEMPTS`, `RETRY_BASE_MS`, and `RETRY_MAX_MS`. Webhook rate spacing is configured with `ENDPOINT_INTERVAL_MS`. Keep `WEBHOOK_LOCAL_HOSTS` empty outside local testing. Use trusted infrastructure credentials and TLS for deployment.

The email worker defaults to `EMAIL_PROVIDER=brevo` and requires `BREVO_API_KEY` plus a verified `EMAIL_FROM`. Compose defaults to `EMAIL_PROVIDER=mailpit` using `MAILPIT_SMTP_ADDR`. New providers implement the worker's `EmailProvider` interface and are selected in its composition root.

Attempt history is range-partitioned by UTC month. The migration creates monthly partitions through twelve months after installation and a default partition for later records. The default partition keeps writes available until new monthly partitions are provisioned.
