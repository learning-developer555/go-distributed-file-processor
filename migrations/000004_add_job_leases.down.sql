
DROP INDEX IF EXISTS idx_jobs_retry_schedule;
DROP INDEX IF EXISTS idx_jobs_expired_leases;

ALTER TABLE jobs
    DROP CONSTRAINT IF EXISTS chk_jobs_attempt_count,
    DROP CONSTRAINT IF EXISTS chk_jobs_max_attempts,
    DROP COLUMN IF EXISTS worker_id,
    DROP COLUMN IF EXISTS lease_token,
    DROP COLUMN IF EXISTS lease_expires_at,
    DROP COLUMN IF EXISTS heartbeat_at,
    DROP COLUMN IF EXISTS attempt_count,
    DROP COLUMN IF EXISTS max_attempts,
    DROP COLUMN IF EXISTS next_retry_at;
