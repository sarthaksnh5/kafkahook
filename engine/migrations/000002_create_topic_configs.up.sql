CREATE TYPE retry_strategy AS ENUM ('exponential', 'fixed');

CREATE TABLE topic_configs (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    topic_name              TEXT NOT NULL UNIQUE,
    max_retries             INTEGER NOT NULL DEFAULT 3,
    retry_strategy          retry_strategy NOT NULL DEFAULT 'exponential',
    retry_interval_seconds  INTEGER NOT NULL DEFAULT 60,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
