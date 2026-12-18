
ALTER TABLE jobs
    ADD COLUMN worker_id TEXT,
    ADD COLUMN lease_token UUID,
    ADD COLUMN lease_expires_at TIMESTAMPTZ,
    ADD COLUMN heartbeat_at TIMESTAMPTZ,
    ADD COLUMN attempt_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN max_attempts INTEGER NOT NULL DEFAULT 3,
    ADD COLUMN next_retry_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

ALTER TABLE jobs
    ADD CONSTRAINT chk_jobs_attempt_count
        CHECK (attempt_count >= 0),
    ADD CONSTRAINT chk_jobs_max_attempts
        CHECK (max_attempts > 0);

CREATE INDEX idx_jobs_expired_leases
    ON jobs (lease_expires_at)
    WHERE status = 'PROCESSING';

CREATE INDEX idx_jobs_retry_schedule
    ON jobs (next_retry_at, created_at, id)
    WHERE status = 'PENDING';
