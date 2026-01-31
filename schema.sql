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
