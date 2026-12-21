ALTER TABLE jobs
    DROP CONSTRAINT IF EXISTS uq_jobs_dispatch_event_id,
    DROP CONSTRAINT IF EXISTS chk_jobs_dispatch_metadata,
    DROP COLUMN IF EXISTS dispatched_at,
    DROP COLUMN IF EXISTS dispatch_event_id,
    DROP COLUMN IF EXISTS requires_kafka_dispatch;
