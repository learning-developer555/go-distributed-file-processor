package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
)

func (r *JobRepository) ResetJobForReplay(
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
			"begin replay transaction: %w",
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

	_, err = tx.Exec(
		ctx,
		`
		DELETE FROM transactions
		WHERE job_id = $1
		`,
		jobID,
	)

	if err != nil {
		return fmt.Errorf(
			"reset transactions: %w",
			err,
		)
	}

	_, err = tx.Exec(
		ctx,
		`
		DELETE FROM failed_records
		WHERE job_id = $1
		`,
		jobID,
	)

	if err != nil {
		return fmt.Errorf(
			"reset failed records: %w",
			err,
		)
	}

	query := `
		UPDATE jobs
		SET
			total_records = 0,
			processed_records = 0,
			failed_records = 0,
			error_message = NULL,
			updated_at = clock_timestamp()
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
	)

	if err != nil {
		return fmt.Errorf(
			"reset job statistics: %w",
			err,
		)
	}

	if result.RowsAffected() != 1 {
		return ErrLeaseLost
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf(
			"commit replay reset: %w",
			err,
		)
	}

	return nil
}
