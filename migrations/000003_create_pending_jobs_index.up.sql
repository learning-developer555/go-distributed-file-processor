CREATE INDEX idx_jobs_pending
ON jobs (created_at, id)
WHERE status = 'PENDING';