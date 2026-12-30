-- name: ActiveTenantKey :one
SELECT api_key_hash FROM tenants WHERE id = $1 AND status = 'ACTIVE' FOR SHARE;

-- name: RecordAttempt :exec
INSERT INTO delivery_attempts (delivery_id, run, attempt_number, status_code, latency_ms, error_message)
VALUES ($1, $2, $3, $4, $5, $6);
