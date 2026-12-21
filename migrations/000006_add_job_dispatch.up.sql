ALTER TABLE jobs
    ADD COLUMN requires_kafka_dispatch BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN dispatch_event_id UUID,
    ADD COLUMN dispatched_at TIMESTAMPTZ,
    ADD CONSTRAINT chk_jobs_dispatch_metadata CHECK (
        (dispatch_event_id IS NULL) = (dispatched_at IS NULL)
    ),
    ADD CONSTRAINT uq_jobs_dispatch_event_id UNIQUE (dispatch_event_id);
