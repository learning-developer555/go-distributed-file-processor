package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
)

var ErrJobDispatchConflict = errors.New("job dispatch conflict")

// RecordJobDispatch durably records the first upload event for a job.
// Redelivery of the same event leaves the dispatch timestamp and job lifecycle intact.
func (r *JobRepository) RecordJobDispatch(ctx context.Context, event *events.JobEvent) error {
	if err := event.Validate(); err != nil {
		return err
	}

	tx, err := r.db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("begin job dispatch: %w", err)
	}
	defer rollbackLifecycleTransaction(tx)

	var recordedEventID *uuid.UUID
	var storagePath string
	var fileSize int64
	err = tx.QueryRow(ctx, `
		SELECT dispatch_event_id, storage_path, file_size
		FROM jobs
		WHERE id = $1
		FOR UPDATE
	`, event.JobID).Scan(&recordedEventID, &storagePath, &fileSize)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: %s", ErrJobNotFound, event.JobID)
	}
	if err != nil {
		return fmt.Errorf("read job for dispatch: %w", err)
	}
	if event.StoragePath != storagePath || event.FileSize != fileSize {
		return fmt.Errorf("%w: upload metadata differs for job %s", ErrJobDispatchConflict, event.JobID)
	}
	if recordedEventID != nil {
		if *recordedEventID != event.EventID {
			return fmt.Errorf("%w: job %s already has a different event", ErrJobDispatchConflict, event.JobID)
		}
		return nil
	}

	_, err = tx.Exec(ctx, `
		UPDATE jobs
		SET dispatch_event_id = $2, dispatched_at = clock_timestamp()
		WHERE id = $1
	`, event.JobID, event.EventID)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "uq_jobs_dispatch_event_id" {
		return fmt.Errorf("%w: event %s already belongs to another job", ErrJobDispatchConflict, event.EventID)
	}
	if err != nil {
		return fmt.Errorf("record dispatch for job %s: %w", event.JobID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit dispatch for job %s: %w", event.JobID, err)
	}
	return nil
}
