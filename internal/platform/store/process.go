package store

import (
	"context"
	"errors"
	"math/rand"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"hookrelay/internal/platform/dbgen"
	"hookrelay/internal/platform/delivery"
	"hookrelay/pkg/events"
)

func (s Store) Process(ctx context.Context, msg events.Envelope, spacing time.Duration,
	send func(context.Context, delivery.Work) delivery.Outcome) (delivery.Processed, error) {
	var processed delivery.Processed
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return processed, err
	}
	defer tx.Rollback(ctx)
	var work delivery.Work
	var endpoint, tenantStatus string
	err = tx.QueryRow(ctx, `
  SELECT e.event_id, e.tenant_id::text, e.event_type, e.payload, e.occurred_at,
   d.id::text, d.send_key::text, d.target, COALESCE(d.endpoint_id::text, ''), d.attempt_count + 1, d.run, t.status
  FROM deliveries d JOIN events e ON e.id = d.event_id JOIN tenants t ON t.id = d.tenant_id
  WHERE d.id = $1 AND d.version = $2 AND d.channel = $3 AND d.status IN ('PENDING', 'RETRYING')
  FOR UPDATE OF d`, msg.DeliveryID, msg.Version, msg.Route).
		Scan(&work.Event.ID, &work.Event.TenantID, &work.Event.Type, &work.Event.Payload, &work.Event.OccurredAt,
			&work.ID, &work.SendKey, &work.Target, &endpoint, &work.Attempt, &work.Run, &tenantStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return processed, nil
	}
	if err != nil {
		return processed, err
	}
	var blocked string
	if tenantStatus != "ACTIVE" {
		blocked = "tenant is paused"
	} else if endpoint != "" {
		var locked bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1)`, advisoryKey(endpoint)).Scan(&locked); err != nil {
			return processed, err
		}
		if !locked {
			delay := 250*time.Millisecond + time.Duration(rand.Int63n(int64(750*time.Millisecond)))
			return processed, deferWork(ctx, tx, msg, time.Now().Add(delay))
		}
		var status string
		var next time.Time
		err := tx.QueryRow(ctx, `
   SELECT status, url, signing_secret_current, COALESCE(signing_secret_next, ''), next_allowed_at
   FROM endpoints WHERE id = $1`, endpoint).
			Scan(&status, &work.URL, &work.CurrentSecret, &work.NextSecret, &next)
		if err != nil {
			return processed, err
		}
		if status != "ACTIVE" {
			blocked = "endpoint is " + status
		} else if now := time.Now(); next.After(now) {
			return processed, deferWork(ctx, tx, msg, next)
		}
	}
	var out delivery.Outcome
	started := time.Now()
	if blocked != "" {
		out = delivery.Outcome{Status: delivery.DLQ, Result: delivery.Result{Error: blocked}}
	} else {
		out = send(ctx, work)
		if endpoint != "" {
			_, err := tx.Exec(ctx, `
    UPDATE endpoints SET next_allowed_at = $2,
     status = CASE WHEN $3 AND status = 'ACTIVE' AND url = $4 THEN 'QUARANTINED' ELSE status END
    WHERE id = $1`, endpoint, started.Add(spacing), out.Result.Quarantine, work.URL)
			if err != nil {
				return processed, err
			}
		}
	}

	result := out.Result
	if err := dbgen.New(tx).RecordAttempt(ctx, dbgen.RecordAttemptParams{
		DeliveryID: uuid(work.ID), Run: int32(work.Run), AttemptNumber: int32(work.Attempt),
		StatusCode: pgtype.Int4{Int32: int32(result.StatusCode), Valid: result.StatusCode != 0},
		LatencyMs:  out.Latency.Milliseconds(), ErrorMessage: nullable(result.Error),
	}); err != nil {
		return processed, err
	}
	var next *time.Time
	if out.Status == delivery.Retry {
		next = &out.Next
	}
	if _, err := tx.Exec(ctx, `
  UPDATE deliveries SET status = $2, attempt_count = $3, next_retry_at = $4,
   last_error = $5, provider_message_id = $6, version = version + 1, updated_at = now()
  WHERE id = $1`, work.ID, out.Status, work.Attempt, next, nullable(result.Error), nullable(result.ProviderMessageID)); err != nil {
		return processed, err
	}
	switch out.Status {
	case delivery.Retry:
		err = queue(ctx, tx, msg, msg.Route, out.Next)
	case delivery.DLQ:
		err = queue(ctx, tx, msg, msg.Route+".DLQ", time.Now())
	}
	if err != nil {
		return processed, err
	}
	if err := tx.Commit(ctx); err != nil {
		return processed, err
	}
	return delivery.Processed{Attempted: true, Outcome: out}, nil
}

func deferWork(ctx context.Context, tx pgx.Tx, msg events.Envelope, next time.Time) error {
	if _, err := tx.Exec(ctx, `
  UPDATE deliveries SET version = version + 1, next_retry_at = $2, updated_at = now()
  WHERE id = $1`, msg.DeliveryID, next); err != nil {
		return err
	}
	if err := queue(ctx, tx, msg, msg.Route, next); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func queue(ctx context.Context, tx pgx.Tx, msg events.Envelope, route string, next time.Time) error {
	_, err := tx.Exec(ctx, `
  INSERT INTO outbox (delivery_id, version, route, trace_id, available_at)
  VALUES ($1, $2, $3, $4, $5)`, msg.DeliveryID, msg.Version+1, route, msg.TraceID, next)
	return err
}
