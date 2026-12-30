package store

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"hookrelay/internal/platform/dbgen"
	"hookrelay/pkg/events"
)

var (
	ErrUnauthorized = errors.New("invalid tenant or API key")
	ErrNotFound     = errors.New("resource not found")
	ErrConflict     = errors.New("resource state conflicts with request")
)

type Store struct{ Pool *pgxpool.Pool }

func uuid(value string) pgtype.UUID {
	var id pgtype.UUID
	_ = id.Scan(value) // Values are validated at ingress.
	return id
}

func nullable(value string) pgtype.Text {
	return pgtype.Text{String: value, Valid: value != ""}
}

func (s Store) Ingest(ctx context.Context, event events.Event, key, recipient, trace string) (bool, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)
	expected, err := dbgen.New(tx).ActiveTenantKey(ctx, uuid(event.TenantID))
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return false, err
	}
	hash := sha256.Sum256([]byte(key))
	if subtle.ConstantTimeCompare(expected, hash[:]) != 1 {
		return false, ErrUnauthorized
	}
	var occurredAt *time.Time
	if !event.OccurredAt.IsZero() {
		occurredAt = &event.OccurredAt
	}
	var id string
	err = tx.QueryRow(ctx, `
  INSERT INTO events (event_id, tenant_id, event_type, payload, occurred_at, email_recipient)
  VALUES ($1, $2, $3, $4, COALESCE($5::timestamptz, now()), $6)
  ON CONFLICT (tenant_id, event_id) DO NOTHING RETURNING id::text`,
		event.ID, event.TenantID, event.Type, event.Payload, occurredAt, nullable(recipient)).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		var matches bool
		err = tx.QueryRow(ctx, `
   SELECT event_type = $3 AND payload = $4 AND email_recipient IS NOT DISTINCT FROM $5
    AND ($6::timestamptz IS NULL OR occurred_at = $6)
   FROM events WHERE tenant_id = $1 AND event_id = $2`,
			event.TenantID, event.ID, event.Type, event.Payload, nullable(recipient), occurredAt).Scan(&matches)
		if err != nil {
			return false, err
		}
		if !matches {
			return false, ErrConflict
		}
		return false, tx.Commit(ctx)
	}
	if err != nil {
		return false, err
	}
	_, err = tx.Exec(ctx, `
  WITH added AS (
   INSERT INTO deliveries (event_id, tenant_id, channel, target, endpoint_id, trace_id)
   SELECT $1::uuid, tenant_id, 'WEBHOOK', id::text, id, $4
   FROM endpoints WHERE tenant_id = $2 AND status = 'ACTIVE'
    AND subscribed_events && ARRAY[$3, '*']::text[]
   UNION ALL
   SELECT $1::uuid, $2::uuid, 'EMAIL', $5::text, NULL::uuid, $4
   WHERE $5::text IS NOT NULL
   RETURNING id, version, channel, trace_id
  )
  INSERT INTO outbox (delivery_id, version, route, trace_id)
  SELECT id, version, channel, trace_id FROM added`,
		id, event.TenantID, event.Type, trace, nullable(recipient))
	if err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

type publishFunc func(context.Context, events.Envelope) error

func (s Store) PublishOne(ctx context.Context, publish publishFunc) (string, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return "", err
	}
	defer tx.Rollback(ctx)
	var id int64
	var msg events.Envelope
	err = tx.QueryRow(ctx, `
  SELECT id, delivery_id::text, version, route, trace_id FROM outbox
  WHERE available_at <= now()
  ORDER BY available_at, id LIMIT 1 FOR UPDATE SKIP LOCKED`).
		Scan(&id, &msg.DeliveryID, &msg.Version, &msg.Route, &msg.TraceID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if err := publish(ctx, msg); err != nil {
		return "", err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM outbox WHERE id = $1`, id); err != nil {
		return "", err
	}
	return msg.Route, tx.Commit(ctx)
}

func (s Store) CreateTenant(ctx context.Context, name string) (id, key string, err error) {
	key, err = events.Token(32)
	if err != nil {
		return "", "", err
	}
	hash := sha256.Sum256([]byte(key))
	err = s.Pool.QueryRow(ctx, `INSERT INTO tenants (name, api_key_hash) VALUES ($1, $2) RETURNING id::text`,
		name, hash[:]).Scan(&id)
	return id, key, err
}

func newSecret() (string, error) {
	// Secrets are returned and used as their UTF-8 representation.
	return events.Token(32)
}

func noRows(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return err
}

func (s Store) CreateEndpoint(ctx context.Context, tenant, url string, types []string) (id, secret string, err error) {
	secret, err = newSecret()
	if err != nil {
		return "", "", err
	}
	err = s.Pool.QueryRow(ctx, `
  INSERT INTO endpoints (tenant_id, url, subscribed_events, signing_secret_current)
  SELECT id, $2, $3, $4 FROM tenants WHERE id = $1
  RETURNING id::text`, tenant, url, types, secret).Scan(&id)
	return id, secret, noRows(err)
}

func (s Store) Rotate(ctx context.Context, tenant, id string, promote bool) (string, error) {
	next, err := newSecret()
	if err != nil {
		return "", err
	}
	query := `UPDATE endpoints SET signing_secret_next = COALESCE(signing_secret_next, $3)
  WHERE tenant_id = $1 AND id = $2 RETURNING signing_secret_next`
	args := []any{tenant, id, next}
	if promote {
		query = `UPDATE endpoints SET signing_secret_current = COALESCE(signing_secret_next, signing_secret_current),
   signing_secret_next = NULL WHERE tenant_id = $1 AND id = $2 RETURNING signing_secret_current`
		args = args[:2]
	}
	var secret string
	err = s.Pool.QueryRow(ctx, query, args...).Scan(&secret)
	return secret, noRows(err)
}

func (s Store) SetEndpoint(ctx context.Context, tenant, id string, url *string, types []string, status *string) error {
	tag, err := s.Pool.Exec(ctx, `UPDATE endpoints SET url = COALESCE($3, url),
  subscribed_events = COALESCE($4, subscribed_events), status = COALESCE($5, status)
  WHERE tenant_id = $1 AND id = $2`, tenant, id, url, types, status)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

func (s Store) SetTenant(ctx context.Context, tenant, status string) error {
	tag, err := s.Pool.Exec(ctx, `UPDATE tenants SET status = $2 WHERE id = $1`, tenant, status)
	if err == nil && tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return err
}

type Delivery struct {
	ID                string     `json:"id"`
	EventID           string     `json:"event_id"`
	TenantID          string     `json:"tenant_id"`
	Channel           string     `json:"channel"`
	Target            string     `json:"target"`
	Status            string     `json:"status"`
	AttemptCount      int        `json:"attempt_count"`
	Run               int        `json:"run"`
	NextRetryAt       *time.Time `json:"next_retry_at"`
	LastError         *string    `json:"last_error"`
	ProviderMessageID *string    `json:"provider_message_id,omitempty"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
}

func (s Store) Deliveries(ctx context.Context, tenant, channel, status string, limit int, before *time.Time, id string) ([]Delivery, error) {
	rows, err := s.Pool.Query(ctx, `
  SELECT d.id::text, e.event_id, d.tenant_id::text, d.channel, d.target, d.status,
   d.attempt_count, d.run, d.next_retry_at, d.last_error, d.provider_message_id, d.created_at, d.updated_at
  FROM deliveries d JOIN events e ON e.id = d.event_id
  WHERE d.tenant_id = $1 AND ($2 = '' OR d.channel = $2) AND ($3 = '' OR d.status = $3)
   AND ($4::timestamptz IS NULL OR (d.created_at, d.id) < ($4, $5::uuid))
  ORDER BY d.created_at DESC, d.id DESC LIMIT $6`, tenant, channel, status, before, uuid(id), limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Delivery, error) {
		var d Delivery
		err := row.Scan(&d.ID, &d.EventID, &d.TenantID, &d.Channel, &d.Target, &d.Status,
			&d.AttemptCount, &d.Run, &d.NextRetryAt, &d.LastError, &d.ProviderMessageID, &d.CreatedAt, &d.UpdatedAt)
		return d, err
	})
}

type Attempt struct {
	ID         int64     `json:"id"`
	Run        int       `json:"run"`
	Number     int       `json:"attempt_number"`
	StatusCode *int      `json:"status_code"`
	LatencyMS  int64     `json:"latency_ms"`
	Error      *string   `json:"error_message"`
	At         time.Time `json:"attempted_at"`
}

func (s Store) Attempts(ctx context.Context, tenant, id string, limit int, before *time.Time, attemptID int64) ([]Attempt, error) {
	var exists bool
	if err := s.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM deliveries WHERE tenant_id = $1 AND id = $2)`,
		tenant, id).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrNotFound
	}
	rows, err := s.Pool.Query(ctx, `
  SELECT id, run, attempt_number, status_code, latency_ms, error_message, attempted_at FROM delivery_attempts
  WHERE delivery_id = $1 AND ($2::timestamptz IS NULL OR (attempted_at, id) < ($2, $3::bigint))
  ORDER BY attempted_at DESC, id DESC LIMIT $4`, id, before, attemptID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Attempt, error) {
		var a Attempt
		err := row.Scan(&a.ID, &a.Run, &a.Number, &a.StatusCode, &a.LatencyMS, &a.Error, &a.At)
		return a, err
	})
}

func (s Store) Replay(ctx context.Context, tenant, id, trace string) error {
	var accepted bool
	err := s.Pool.QueryRow(ctx, `
  WITH reset AS (
   UPDATE deliveries d SET status = 'PENDING', attempt_count = 0, run = run + 1,
    version = version + 1, send_key = gen_random_uuid(), next_retry_at = NULL, last_error = NULL,
    provider_message_id = NULL, trace_id = $3, updated_at = now()
   FROM tenants t WHERE t.id = d.tenant_id AND t.status = 'ACTIVE'
    AND d.tenant_id = $1 AND d.id = $2 AND d.status IN ('DLQ', 'FAILED')
    AND (d.channel = 'EMAIL' OR EXISTS (
     SELECT 1 FROM endpoints p WHERE p.id = d.endpoint_id AND p.status = 'ACTIVE'
    ))
   RETURNING d.id, d.version, d.channel, d.trace_id
  ), queued AS (
   INSERT INTO outbox (delivery_id, version, route, trace_id)
   SELECT id, version, channel, trace_id FROM reset RETURNING id
  )
  SELECT EXISTS (SELECT 1 FROM queued)`, tenant, id, trace).Scan(&accepted)
	if err != nil || accepted {
		return err
	}
	var exists bool
	err = s.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM deliveries WHERE tenant_id = $1 AND id = $2)`,
		tenant, id).Scan(&exists)
	if err != nil {
		return err
	}
	if !exists {
		return ErrNotFound
	}
	return ErrConflict
}

func advisoryKey(id string) int64 {
	var first [8]byte
	_, _ = hex.Decode(first[:], []byte(id[:8]+id[9:13]+id[14:18]))
	var key uint64
	for _, b := range first {
		key = key<<8 | uint64(b)
	}
	return int64(key)
}
