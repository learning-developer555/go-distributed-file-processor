package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
)

func getPersistedStats(
	ctx context.Context,
	tx pgx.Tx,
	jobID uuid.UUID,
) (models.ProcessingStats, error) {

	var stats models.ProcessingStats

	query := `
		SELECT
			(
				SELECT COUNT(*)
				FROM transactions
				WHERE job_id = $1
			),
			(
				SELECT COUNT(*)
				FROM failed_records
				WHERE job_id = $1
			)
	`

	err := tx.QueryRow(
		ctx,
		query,
		jobID,
	).Scan(
		&stats.ProcessedRecords,
		&stats.FailedRecords,
	)

	if err != nil {
		return stats, fmt.Errorf(
			"get persisted statistics: %w",
			err,
		)
	}

	stats.TotalRecords =
		stats.ProcessedRecords +
			stats.FailedRecords

	return stats, nil
}

func rollbackLifecycleTransaction(tx pgx.Tx) {

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)

	defer cancel()

	_ = tx.Rollback(ctx)
}

func (r *JobRepository) CompleteJobWithLease(
	ctx context.Context,
	jobID uuid.UUID,
	leaseToken uuid.UUID,
) error {

	ctx, cancel := context.WithTimeout(
		ctx,
		10*time.Second,
	)

	defer cancel()

	tx, err := r.db.Begin(ctx)

	if err != nil {
		return fmt.Errorf(
			"begin completion transaction: %w",
			err,
		)
	}

	defer rollbackLifecycleTransaction(tx)

	err = lockJobLease(
		ctx,
		tx,
		jobID,
		leaseToken,
	)

	if err != nil {
		return err
	}

	stats, err := getPersistedStats(
		ctx,
		tx,
		jobID,
	)

	if err != nil {
		return err
	}

	query := `
		UPDATE jobs
		SET
			status = 'COMPLETED',
			total_records = $3,
			processed_records = $4,
			failed_records = $5,
			error_message = NULL,
			completed_at = clock_timestamp(),
			updated_at = clock_timestamp(),
			worker_id = NULL,
			lease_token = NULL,
			lease_expires_at = NULL,
			heartbeat_at = NULL
		WHERE id = $1
		  AND lease_token = $2
		  AND status = 'PROCESSING'
		  AND lease_expires_at > clock_timestamp()
	`

	result, err := tx.Exec(
		ctx,
		query,
		jobID,
		leaseToken,
		stats.TotalRecords,
		stats.ProcessedRecords,
		stats.FailedRecords,
	)

	if err != nil {
		return fmt.Errorf(
			"complete leased job: %w",
			err,
		)
	}

	if result.RowsAffected() != 1 {
		return ErrLeaseLost
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf(
			"commit job completion: %w",
			err,
		)
	}

	return nil
}

func (r *JobRepository) FailOrRetryJobWithLease(
	ctx context.Context,
	jobID uuid.UUID,
	leaseToken uuid.UUID,
	errorMessage string,
	retryable bool,
	retryDelay time.Duration,
) (models.JobStatus, error) {

	if retryDelay < 0 ||
		retryDelay > time.Hour {

		return "", fmt.Errorf(
			"invalid retry delay",
		)
	}

	ctx, cancel := context.WithTimeout(
		ctx,
		10*time.Second,
	)

	defer cancel()

	tx, err := r.db.Begin(ctx)

	if err != nil {
		return "", fmt.Errorf(
			"begin failure transaction: %w",
			err,
		)
	}

	defer rollbackLifecycleTransaction(tx)

	err = lockJobLease(
		ctx,
		tx,
		jobID,
		leaseToken,
	)

	if err != nil {
		return "", err
	}

	stats, err := getPersistedStats(
		ctx,
		tx,
		jobID,
	)

	if err != nil {
		return "", err
	}

	query := `
		UPDATE jobs
		SET
			status = CASE
				WHEN $3
				 AND attempt_count < max_attempts
				THEN 'PENDING'
				ELSE 'FAILED'
			END,

			next_retry_at = CASE
				WHEN $3
				 AND attempt_count < max_attempts
				THEN clock_timestamp() +
					($4::bigint * INTERVAL '1 millisecond')
				ELSE clock_timestamp()
			END,

			completed_at = CASE
				WHEN $3
				 AND attempt_count < max_attempts
				THEN NULL
				ELSE clock_timestamp()
			END,

			total_records = $5,
			processed_records = $6,
			failed_records = $7,
			error_message = $8,

			worker_id = NULL,
			lease_token = NULL,
			lease_expires_at = NULL,
			heartbeat_at = NULL,
			updated_at = clock_timestamp()

		WHERE id = $1
		  AND lease_token = $2
		  AND status = 'PROCESSING'
		  AND lease_expires_at > clock_timestamp()

		RETURNING status
	`

	var status models.JobStatus

	err = tx.QueryRow(
		ctx,
		query,
		jobID,
		leaseToken,
		retryable,
		retryDelay.Milliseconds(),
		stats.TotalRecords,
		stats.ProcessedRecords,
		stats.FailedRecords,
		errorMessage,
	).Scan(&status)

	if err == pgx.ErrNoRows {
		return "", ErrLeaseLost
	}

	if err != nil {
		return "", fmt.Errorf(
			"update failed job: %w",
			err,
		)
	}

	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf(
			"commit job failure: %w",
			err,
		)
	}

	return status, nil
}
