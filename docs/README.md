# HookRelay service guide

HookRelay accepts an event from an application and delivers it asynchronously to the tenant's subscribed webhook endpoints and, when requested, to an email recipient. PostgreSQL holds the event, delivery state, attempt history, and pending publications. RabbitMQ tells the workers which delivery to process.

| Service | Responsibility | Default local port |
| --- | --- | --- |
| [Ingest](ingest-svc.md) | Accept tenant events, create deliveries, and publish due outbox records | 8080 |
| [Webhook dispatcher](webhook-dispatcher-svc.md) | Send signed HTTP requests and handle webhook delivery outcomes | 8082 |
| [Email dispatcher](email-dispatcher-svc.md) | Send event notifications through Brevo or Mailpit | 8083 |
| [Operations](ops-svc.md) | Manage tenants and endpoints, inspect attempts, rotate secrets, and replay deliveries | 8081 |

## Follow an event

```mermaid
flowchart LR
    Producer["Producer"] -->|"POST /v1/events"| Ingest["Ingest API"]
    Ingest -->|"Commit event, deliveries, and outbox"| DB[("PostgreSQL")]
    DB -->|"Due outbox records"| Publisher["Ingest outbox publisher"]
    Publisher -->|"Publish with confirmation"| Broker["RabbitMQ"]
    Broker -->|"WEBHOOK"| Webhook["Webhook dispatcher"]
    Broker -->|"EMAIL"| Email["Email dispatcher"]
    Webhook --> Receiver["Webhook receiver"]
    Email --> Provider["Brevo or Mailpit"]
    Webhook -->|"Commit outcome and next work"| DB
    Email -->|"Commit outcome and next work"| DB
    Operator["Operator"] --> Ops["Operations API"]
    Ops -->|"Read history or write configuration and replays"| DB
```

An **event** is the producer's submitted record. A **delivery** is one event going to one destination. A **run** is the original series of attempts or a new series started by replay. An **attempt** records the result of processing a delivery. A **delivery version** lets a worker recognize a broker message that has already been superseded.

For example, an `order.paid` event with two matching endpoints and an email recipient creates three independent deliveries. One unreachable endpoint can retry while the second webhook and the email succeed. The operations API shows the result and attempt history for each destination.

## Local checks

Start the stack with `make run-local` and exercise the four services with `make smoke`. All four expose `/healthz`, `/readyz`, and `/metrics`. Use the delivery ID to inspect attempt history and the `X-Trace-ID` response header to correlate an API request with worker logs. A replay receives a trace ID from its own API request.

The chaos receiver is a local test harness on port 8084. The Mailpit inbox is on port 8025. Setup, sample requests, and environment variables are documented in the [project README](../README.md).
