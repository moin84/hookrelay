# Email dispatcher service

## What it does

`email-dispatcher-svc` consumes `hookrelay.EMAIL` messages from RabbitMQ and sends a transactional notification to the delivery's recipient. It builds a plain-text and HTML message from the event ID, event type, and occurrence time. The event payload remains in PostgreSQL and is omitted from the email.

## How it works

1. The worker checks the delivery ID and version in PostgreSQL. Stale messages are acknowledged without sending again. An eligible delivery for a paused tenant moves to the DLQ without contacting the provider.
2. The email service builds a message and calls the configured `EmailProvider`. The Brevo adapter sends a transactional API request with a stable idempotency key per run. The Mailpit adapter submits the email over SMTP with a stable `Message-ID` per run.
3. An accepted message records `DELIVERED` and stores the provider message ID when available. `DELIVERED` means the provider or SMTP relay accepted the message. The operations API reports that handoff result.
4. The adapter classifies failures as rate-limited, temporary, or permanent. Rate limits and temporary failures retry with exponential backoff and jitter. A provider-supplied retry delay can extend the schedule. Permanent failures and exhausted retries go to `hookrelay.EMAIL.DLQ`.
5. The worker commits attempt history and the next state or outbox record before acknowledging RabbitMQ. A provider acceptance followed by a worker crash before that commit can still cause another send attempt. SMTP's stable `Message-ID` identifies the run.

## When it runs

An event creates an email delivery when the producer supplies `email_recipient` and leaves `notify_email` enabled. The worker runs when the initial delivery, a due retry, or a manual replay arrives. Retries within a run reuse the same send key. Replaying an email starts a new run with a new send key and the original recipient.

## Why it is separate

Email has its own configuration, credentials, rate limits, and failure modes. The `EmailProvider` interface keeps provider-specific HTTP and SMTP details out of notification and retry logic. Email and webhook workers can also be scaled independently.

## Run and inspect

Compose uses `EMAIL_PROVIDER=mailpit` with `MAILPIT_SMTP_ADDR=mailpit:1025`. Open the local inbox on port 8025. The standalone worker defaults to `EMAIL_PROVIDER=brevo`, which requires `BREVO_API_KEY` and an `EMAIL_FROM` address configured with Brevo. Both providers require `EMAIL_FROM`.

The local health and metrics port is 8083. `/readyz` checks PostgreSQL and requires an active RabbitMQ consumer. Use the [operations service](ops-svc.md) to filter deliveries by `channel=EMAIL` and inspect provider errors.

Read the [notification service](../services/email-dispatcher-svc/internal/service/email.go), [provider interface](../services/email-dispatcher-svc/internal/provider/provider.go), and [provider configuration](../services/email-dispatcher-svc/cmd/worker/main.go).
