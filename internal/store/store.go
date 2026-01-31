package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"apinotify/internal/model"
)

var ErrNotFound = errors.New("not found")

type Store struct {
	pool *pgxpool.Pool
}

type CreateRequestParams struct {
	TargetURL      string
	Method         string
	Headers        map[string]string
	Body           json.RawMessage
	TimeoutMS      int
	MaxRetries     int
	IdempotencyKey string
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

func (s *Store) EnsureSchema(ctx context.Context) error {
	schema := `
CREATE TABLE IF NOT EXISTS notification_requests (
    id uuid PRIMARY KEY,
    status text NOT NULL,
    attempts integer NOT NULL,
    max_retries integer NOT NULL,
    target_url text NOT NULL,
    method text NOT NULL,
    headers jsonb,
    body jsonb,
    timeout_ms integer NOT NULL,
    idempotency_key text UNIQUE,
    last_error text,
    next_retry_at timestamptz,
    queued_at timestamptz,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_notification_requests_status_retry
    ON notification_requests (status, next_retry_at);
`

	_, err := s.pool.Exec(ctx, schema)
	return err
}

func (s *Store) CreateRequest(ctx context.Context, params CreateRequestParams) (model.NotificationRequest, bool, error) {
	if params.IdempotencyKey != "" {
		existing, err := s.getByIdempotency(ctx, params.IdempotencyKey)
		if err == nil {
			return existing, false, nil
		}
		if !errors.Is(err, ErrNotFound) {
			return model.NotificationRequest{}, false, err
		}
	}

	id := uuid.New()
	now := time.Now().UTC()
	headersJSON, err := json.Marshal(params.Headers)
	if err != nil {
		return model.NotificationRequest{}, false, err
	}

	body := params.Body
	if len(body) == 0 {
		body = json.RawMessage("null")
	}

	_, err = s.pool.Exec(ctx, `
INSERT INTO notification_requests (
    id, status, attempts, max_retries, target_url, method,
    headers, body, timeout_ms, idempotency_key, next_retry_at, queued_at,
    created_at, updated_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
`,
		id,
		model.StatusPending,
		0,
		params.MaxRetries,
		params.TargetURL,
		params.Method,
		headersJSON,
		body,
		params.TimeoutMS,
		nullableString(params.IdempotencyKey),
		now,
		nil,
		now,
		now,
	)
	if err != nil {
		return model.NotificationRequest{}, false, err
	}

	return model.NotificationRequest{
		ID:             id,
		Status:         model.StatusPending,
		Attempts:       0,
		MaxRetries:     params.MaxRetries,
		TargetURL:      params.TargetURL,
		Method:         params.Method,
		Headers:        params.Headers,
		Body:           body,
		TimeoutMS:      params.TimeoutMS,
		IdempotencyKey: nullableString(params.IdempotencyKey),
		NextRetryAt:    &now,
		CreatedAt:      now,
		UpdatedAt:      now,
	}, true, nil
}

func (s *Store) GetRequest(ctx context.Context, id uuid.UUID) (model.NotificationRequest, error) {
	row := s.pool.QueryRow(ctx, `
SELECT id, status, attempts, max_retries, target_url, method, headers, body,
       timeout_ms, idempotency_key, last_error, next_retry_at, queued_at,
       created_at, updated_at
FROM notification_requests
WHERE id = $1
`, id)
	return scanNotification(row)
}

func (s *Store) MarkProcessing(ctx context.Context, id uuid.UUID) (model.NotificationRequest, bool, error) {
	row := s.pool.QueryRow(ctx, `
UPDATE notification_requests
SET status = $2,
    updated_at = now()
WHERE id = $1
  AND status = $3
  AND (next_retry_at IS NULL OR next_retry_at <= now())
RETURNING id, status, attempts, max_retries, target_url, method, headers, body,
          timeout_ms, idempotency_key, last_error, next_retry_at, queued_at,
          created_at, updated_at
`, id, model.StatusProcessing, model.StatusPending)

	req, err := scanNotification(row)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return model.NotificationRequest{}, false, nil
		}
		return model.NotificationRequest{}, false, err
	}
	return req, true, nil
}

func (s *Store) MarkSuccess(ctx context.Context, id uuid.UUID) error {
	_, err := s.pool.Exec(ctx, `
UPDATE notification_requests
SET status = $2,
    last_error = NULL,
    next_retry_at = NULL,
    updated_at = now()
WHERE id = $1
`, id, model.StatusSuccess)
	return err
}

func (s *Store) MarkFailed(ctx context.Context, id uuid.UUID, attempts int, lastError string) error {
	_, err := s.pool.Exec(ctx, `
UPDATE notification_requests
SET status = $2,
    attempts = $3,
    last_error = $4,
    next_retry_at = NULL,
    updated_at = now()
WHERE id = $1
`, id, model.StatusFailed, attempts, lastError)
	return err
}

func (s *Store) MarkRetry(ctx context.Context, id uuid.UUID, attempts int, nextRetryAt time.Time, lastError string) error {
	_, err := s.pool.Exec(ctx, `
UPDATE notification_requests
SET status = $2,
    attempts = $3,
    last_error = $4,
    next_retry_at = $5,
    queued_at = NULL,
    updated_at = now()
WHERE id = $1
`, id, model.StatusPending, attempts, lastError, nextRetryAt)
	return err
}

func (s *Store) UpdateQueuedAt(ctx context.Context, id uuid.UUID, queuedAt time.Time) error {
	_, err := s.pool.Exec(ctx, `
UPDATE notification_requests
SET queued_at = $2,
    updated_at = now()
WHERE id = $1
`, id, queuedAt)
	return err
}

func (s *Store) ListDueRetries(ctx context.Context, limit int) ([]uuid.UUID, error) {
	rows, err := s.pool.Query(ctx, `
SELECT id
FROM notification_requests
WHERE status = $1
  AND next_retry_at IS NOT NULL
  AND next_retry_at <= now()
  AND (queued_at IS NULL OR queued_at < next_retry_at)
ORDER BY next_retry_at ASC
LIMIT $2
`, model.StatusPending, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	ids := make([]uuid.UUID, 0, limit)
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ids, nil
}

func (s *Store) getByIdempotency(ctx context.Context, key string) (model.NotificationRequest, error) {
	row := s.pool.QueryRow(ctx, `
SELECT id, status, attempts, max_retries, target_url, method, headers, body,
       timeout_ms, idempotency_key, last_error, next_retry_at, queued_at,
       created_at, updated_at
FROM notification_requests
WHERE idempotency_key = $1
`, key)
	return scanNotification(row)
}

func (s *Store) GetByIdempotency(ctx context.Context, key string) (model.NotificationRequest, error) {
	return s.getByIdempotency(ctx, key)
}

func scanNotification(row pgx.Row) (model.NotificationRequest, error) {
	var req model.NotificationRequest
	var headersJSON []byte
	var bodyJSON []byte
	var idempotencyKey *string
	var lastError *string
	var nextRetryAt *time.Time
	var queuedAt *time.Time

	err := row.Scan(
		&req.ID,
		&req.Status,
		&req.Attempts,
		&req.MaxRetries,
		&req.TargetURL,
		&req.Method,
		&headersJSON,
		&bodyJSON,
		&req.TimeoutMS,
		&idempotencyKey,
		&lastError,
		&nextRetryAt,
		&queuedAt,
		&req.CreatedAt,
		&req.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return model.NotificationRequest{}, ErrNotFound
		}
		return model.NotificationRequest{}, err
	}

	if len(headersJSON) > 0 {
		if err := json.Unmarshal(headersJSON, &req.Headers); err != nil {
			return model.NotificationRequest{}, err
		}
	}
	if len(bodyJSON) > 0 {
		req.Body = bodyJSON
	}

	req.IdempotencyKey = idempotencyKey
	req.LastError = lastError
	req.NextRetryAt = nextRetryAt
	req.QueuedAt = queuedAt

	return req, nil
}

func nullableString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}
