CREATE TYPE delivery_status AS ENUM (
    'success', 'failed', 'scheduled', 'retrying', 'dead'
);

CREATE TABLE delivery_logs (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    topic           TEXT NOT NULL,
    message_id      TEXT NOT NULL,
    url             TEXT NOT NULL,
    method          TEXT NOT NULL,
    payload_sent    JSONB NOT NULL DEFAULT '{}',
    headers_sent    JSONB NOT NULL DEFAULT '{}',
    response_code   INTEGER,
    response_body   TEXT,
    duration_ms     BIGINT,
    status          delivery_status NOT NULL,
    attempt_number  INTEGER NOT NULL DEFAULT 1,
    attempted_at    TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_delivery_logs_status ON delivery_logs(status);
CREATE INDEX idx_delivery_logs_topic ON delivery_logs(topic);
CREATE INDEX idx_delivery_logs_created_at ON delivery_logs(created_at DESC);
