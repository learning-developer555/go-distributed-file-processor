package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func lockJobLease(
	ctx context.Context,
	tx pgx.Tx,
	jobID uuid.UUID,
	leaseToken uuid.UUID,
) error {

	if jobID == uuid.Nil ||
		leaseToken == uuid.Nil {

		return ErrLeaseLost
	}

	query := `
		SELECT id
		FROM jobs
		WHERE id = $1
		  AND lease_token = $2
		  AND status = 'PROCESSING'
		FOR UPDATE
	`

	var lockedJobID uuid.UUID

	err := tx.QueryRow(
		ctx,
		query,
		jobID,
		leaseToken,
	).Scan(&lockedJobID)

	if errors.Is(err, pgx.ErrNoRows) {
		return ErrLeaseLost
	}

	if err != nil {
		return fmt.Errorf(
			"lock job lease: %w",
			err,
		)
	}

	return verifyJobLease(
		ctx,
		tx,
		jobID,
		leaseToken,
	)
}

func verifyJobLease(
	ctx context.Context,
	tx pgx.Tx,
	jobID uuid.UUID,
	leaseToken uuid.UUID,
) error {

	query := `
		SELECT EXISTS (
			SELECT 1
			FROM jobs
			WHERE id = $1
			  AND lease_token = $2
			  AND status = 'PROCESSING'
			  AND lease_expires_at > clock_timestamp()
		)
	`

	var valid bool

	err := tx.QueryRow(
		ctx,
		query,
		jobID,
		leaseToken,
	).Scan(&valid)

	if err != nil {
		return fmt.Errorf(
			"verify job lease: %w",
			err,
		)
	}

	if !valid {
		return ErrLeaseLost
	}

	return nil
}
