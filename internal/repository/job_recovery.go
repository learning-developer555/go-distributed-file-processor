package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
	"github.com/learning-developer555/go-distributed-file-processor/internal/retry"
)

type RecoveryResult struct {
	JobID        uuid.UUID
	Status       models.JobStatus
	AttemptCount int
	MaxAttempts  int
	NextRetryAt  time.Time
}

func (r *JobRepository) RecoverNextExpiredJob(
	ctx context.Context,
) (*RecoveryResult, error) {

	ctx, cancel := context.WithTimeout(
		ctx,
		10*time.Second,
	)

	defer cancel()

	tx, err := r.db.Begin(ctx)

	if err != nil {
		return nil, fmt.Errorf(
			"begin recovery transaction: %w",
			err,
		)
	}

	defer rollbackLifecycleTransaction(tx)

	query := `
		SELECT
			id,
			attempt_count,
			max_attempts
		FROM jobs
		WHERE status = 'PROCESSING'
		  AND lease_token IS NOT NULL
		  AND lease_expires_at <= clock_timestamp()
		ORDER BY lease_expires_at ASC, id ASC
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`

	var result RecoveryResult

	err = tx.QueryRow(
		ctx,
		query,
	).Scan(
		&result.JobID,
		&result.AttemptCount,
		&result.MaxAttempts,
	)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf(
			"find expired job: %w",
			err,
		)
	}

	retryDelay := retry.CalculateDelay(
		result.AttemptCount,
	)

	stats, err := getPersistedStats(
		ctx,
		tx,
		result.JobID,
	)

	if err != nil {
		return nil, err
	}

	updateQuery := `
		UPDATE jobs
		SET
			status = CASE
				WHEN attempt_count < max_attempts
				THEN 'PENDING'
				ELSE 'FAILED'
			END,

			next_retry_at = CASE
				WHEN attempt_count < max_attempts
				THEN clock_timestamp() +
					($2::bigint * INTERVAL '1 millisecond')
				ELSE clock_timestamp()
			END,

			completed_at = CASE
				WHEN attempt_count < max_attempts
				THEN NULL
				ELSE clock_timestamp()
			END,

			total_records = $3,
			processed_records = $4,
			failed_records = $5,

			error_message = CASE
				WHEN attempt_count < max_attempts
				THEN 'Worker lease expired; retry scheduled'
				ELSE 'Worker lease expired; maximum attempts reached'
			END,

			worker_id = NULL,
			lease_token = NULL,
			lease_expires_at = NULL,
			heartbeat_at = NULL,

			updated_at = clock_timestamp()

		WHERE id = $1
		  AND status = 'PROCESSING'
		  AND lease_token IS NOT NULL
		  AND lease_expires_at <= clock_timestamp()

		RETURNING status, next_retry_at
	`

	err = tx.QueryRow(
		ctx,
		updateQuery,
		result.JobID,
		retryDelay.Milliseconds(),
		stats.TotalRecords,
		stats.ProcessedRecords,
		stats.FailedRecords,
	).Scan(
		&result.Status,
		&result.NextRetryAt,
	)

	if err != nil {
		return nil, fmt.Errorf(
			"recover expired job: %w",
			err,
		)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf(
			"commit recovery transaction: %w",
			err,
		)
	}

	return &result, nil
}
