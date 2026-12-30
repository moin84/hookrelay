# Operations service

## What it does

`ops-svc` exposes an administrative API for tenant setup, endpoint subscriptions, secret rotation, delivery inspection, and replay. Its `/v1` routes require the `OPS_API_KEY` bearer token. Tenant keys are used by the [ingest API](ingest-svc.md).

| Operation | API |
| --- | --- |
| Create a tenant and issue its ingest key | `POST /v1/tenants` |
| Pause or resume a tenant | `PATCH /v1/tenants/{id}` |
| Register an endpoint, subscriptions, and initial secret | `POST /v1/endpoints` |
| Update an endpoint or resume a quarantined endpoint | `PATCH /v1/endpoints/{id}?tenant_id=…` |
| Stage a new endpoint secret | `POST /v1/endpoints/{id}/rotate-secret?tenant_id=…` |
| Promote the staged endpoint secret | `POST /v1/endpoints/{id}/promote-secret?tenant_id=…` |
| List deliveries | `GET /v1/deliveries?tenant_id=…` |
| Inspect a delivery's attempt history | `GET /v1/deliveries/{id}/attempts?tenant_id=…` |
| Start a new run for an eligible delivery | `POST /v1/deliveries/{id}/replay?tenant_id=…` |

## How it works

- **Setup and status changes.** The API creates tenants and returns their ingest keys. PostgreSQL stores the key hash. Endpoint creation validates the URL and subscriptions and returns the initial signing secret. Endpoint and delivery operations scope their queries to the requested tenant. Pausing a tenant blocks new ingest for that tenant. Workers also check tenant and endpoint status when processing queued deliveries.
- **Inspection.** Delivery lists support `channel` and `status` filters. Delivery and attempt lists return newest records first. Both accept a `limit` from 1 to 200, with a default of 50. Send back `next_cursor` as `cursor` and keep the same tenant, filters, and resource when reading the next page.
- **Rotation.** Stage a new secret, configure the receiver to verify the staged signature, and promote the secret after the receiver can use it. Webhooks carry both signatures during staging. After promotion, the new secret signs the primary header.
- **Replay.** The API checks for a `DLQ` or `FAILED` delivery and an active tenant. Webhook replay also requires an active endpoint. One database operation resets the delivery to `PENDING`, increments its run and version, and inserts an outbox record. The delivery ID and earlier attempt history remain available. `202 Accepted` means the replay was queued. An ineligible delivery returns `409 Conflict`.

## When to use it

Use it before a producer sends its first event to create the tenant and subscriptions. During an incident, filter for failed or retrying deliveries, open the attempt history, and fix the destination or provider configuration. For a quarantined webhook, update the URL if needed, set the endpoint to `ACTIVE`, and replay the affected deliveries. Use staged rotation when a receiver needs time to adopt a new signing secret.

## Why it is separate

Administrative credentials and workflows stay outside the producer API. Operators work from durable delivery history and use the same asynchronous delivery path for replays. The operations API uses PostgreSQL for these actions and can queue eligible replays while RabbitMQ is unavailable. The ingest publisher sends the replay when broker connectivity returns.

## Run and inspect

The local Compose API is on port 8081. Set `DATABASE_URL` and an `OPS_API_KEY` of at least 32 characters when running the binary directly. `/readyz` checks PostgreSQL. The [project README](../README.md#api) includes request fields and a tenant setup example.

Read the [operations HTTP handlers](../services/ops-svc/internal/http/http.go), [cursor codec](../services/ops-svc/internal/cursor/cursor.go), and [PostgreSQL queries](../internal/platform/store/store.go).
