CREATE TABLE outbox_events (
    event_id UUID PRIMARY KEY,
    job_id UUID NOT NULL REFERENCES jobs(id),
    event_type VARCHAR(100) NOT NULL,
    event_version INTEGER NOT NULL CHECK (event_version > 0),
    topic VARCHAR(249) NOT NULL CHECK (
        topic ~ '^[a-zA-Z0-9._-]+$'
        AND topic NOT IN ('.', '..')
        AND left(topic, 2) <> '__'
    ),
    partition_key TEXT NOT NULL CHECK (partition_key <> ''),
    payload JSONB NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_retry_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    published_at TIMESTAMPTZ,
    publisher_id TEXT,
    lease_token UUID,
    lease_expires_at TIMESTAMPTZ,
    kafka_partition INTEGER CHECK (kafka_partition >= 0),
    kafka_offset BIGINT CHECK (kafka_offset >= 0),
    CONSTRAINT outbox_status_check CHECK (
        (status = 'PENDING'
            AND publisher_id IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL
            AND published_at IS NULL AND kafka_partition IS NULL AND kafka_offset IS NULL)
        OR
        (status = 'PUBLISHING'
            AND publisher_id IS NOT NULL AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL
            AND published_at IS NULL AND kafka_partition IS NULL AND kafka_offset IS NULL)
        OR
        (status = 'PUBLISHED'
            AND publisher_id IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL
            AND published_at IS NOT NULL AND kafka_partition IS NOT NULL AND kafka_offset IS NOT NULL)
    )
);

-- One upload event per job; later event types can have their own rules.
CREATE UNIQUE INDEX idx_outbox_file_uploaded ON outbox_events (job_id)
    WHERE event_type = 'file.uploaded';

CREATE INDEX idx_outbox_pending ON outbox_events (next_retry_at, created_at, event_id)
    WHERE status = 'PENDING';

CREATE INDEX idx_outbox_expired ON outbox_events (lease_expires_at, created_at, event_id)
    WHERE status = 'PUBLISHING';

CREATE INDEX idx_outbox_job ON outbox_events (job_id);
