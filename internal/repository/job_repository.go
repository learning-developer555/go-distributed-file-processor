package repository

import (
	"context"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"time"

	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
)

var ErrJobNotFound = errors.New("job not found")
var ErrLeaseLost = errors.New("job lease ownership lost")

type JobRepository struct {
	db *pgxpool.Pool
}

func NewJobRepository(db *pgxpool.Pool) *JobRepository {
	return &JobRepository{
		db: db,
	}
}

func (r *JobRepository) Create(
	ctx context.Context,
	job *models.Job,
) error {
	return createJob(ctx, r.db, job)
}

type jobInserter interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func createJob(ctx context.Context, db jobInserter, job *models.Job) error {
	query := `
		INSERT INTO jobs (
			id,
			filename,
			storage_path,
			file_size,
			status,
			requires_kafka_dispatch
		)
		VALUES ($1, $2, $3, $4, $5, $6)
		RETURNING created_at, updated_at,
          attempt_count, max_attempts, next_retry_at
	`

	err := db.QueryRow(
		ctx,
		query,
		job.ID,
		job.Filename,
		job.StoragePath,
		job.FileSize,
		job.Status,
		job.RequiresKafkaDispatch,
	).Scan(
		&job.CreatedAt,
		&job.UpdatedAt,
		&job.AttemptCount,
		&job.MaxAttempts,
		&job.NextRetryAt,
	)

	if err != nil {
		return fmt.Errorf("create job: %w", err)
	}

	return nil
}

func (r *JobRepository) GetByID(
	ctx context.Context,
	id uuid.UUID,
) (*models.Job, error) {

	query := `
		SELECT
			id,
			filename,
			storage_path,
			file_size,
			status,
			total_records,
			processed_records,
			failed_records,
			error_message,
			created_at,
			updated_at,
			started_at,
			completed_at,
			worker_id,
			lease_token,
			lease_expires_at,
			heartbeat_at,
			attempt_count,
			max_attempts,
			next_retry_at,
			requires_kafka_dispatch
		FROM jobs
		WHERE id = $1
	`

	var job models.Job

	err := r.db.QueryRow(
		ctx,
		query,
		id,
	).Scan(
		&job.ID,
		&job.Filename,
		&job.StoragePath,
		&job.FileSize,
		&job.Status,
		&job.TotalRecords,
		&job.ProcessedRecords,
		&job.FailedRecords,
		&job.ErrorMessage,
		&job.CreatedAt,
		&job.UpdatedAt,
		&job.StartedAt,
		&job.CompletedAt,
		&job.WorkerID,
		&job.LeaseToken,
		&job.LeaseExpiresAt,
		&job.HeartbeatAt,
		&job.AttemptCount,
		&job.MaxAttempts,
		&job.NextRetryAt,
		&job.RequiresKafkaDispatch,
	)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrJobNotFound
	}

	if err != nil {
		return nil, fmt.Errorf(
			"get job: %w",
			err,
		)
	}

	return &job, nil
}

func (r *JobRepository) ClaimNextJobWithLease(
	ctx context.Context,
	workerID string,
	leaseDuration time.Duration,
) (*models.Job, error) {

	if workerID == "" || leaseDuration < time.Second {
		return nil, fmt.Errorf(
			"invalid lease configuration",
		)
	}

	leaseToken := uuid.New()

	query := `
		WITH next_job AS (
			SELECT id
			FROM jobs
			WHERE status = 'PENDING'
			  AND (NOT requires_kafka_dispatch OR dispatched_at IS NOT NULL)
			  AND next_retry_at <= NOW()
			  AND attempt_count < max_attempts
			ORDER BY created_at ASC, id ASC
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs AS j
		SET
			status = 'PROCESSING',
			worker_id = $1,
			lease_token = $2,
			lease_expires_at =
				NOW() + ($3::bigint * INTERVAL '1 millisecond'),
			heartbeat_at = NOW(),
			attempt_count = j.attempt_count + 1,
			started_at = NOW(),
			completed_at = NULL,
			error_message = NULL,
			updated_at = NOW()
		FROM next_job
		WHERE j.id = next_job.id
		RETURNING
			j.id,
			j.filename,
			j.storage_path,
			j.file_size,
			j.status,
			j.total_records,
			j.processed_records,
			j.failed_records,
			j.error_message,
			j.created_at,
			j.updated_at,
			j.started_at,
			j.completed_at,
			j.worker_id,
			j.lease_token,
			j.lease_expires_at,
			j.heartbeat_at,
			j.attempt_count,
			j.max_attempts,
			j.next_retry_at,
			j.requires_kafka_dispatch
	`

	var job models.Job

	err := r.db.QueryRow(
		ctx,
		query,
		workerID,
		leaseToken,
		leaseDuration.Milliseconds(),
	).Scan(
		&job.ID,
		&job.Filename,
		&job.StoragePath,
		&job.FileSize,
		&job.Status,
		&job.TotalRecords,
		&job.ProcessedRecords,
		&job.FailedRecords,
		&job.ErrorMessage,
		&job.CreatedAt,
		&job.UpdatedAt,
		&job.StartedAt,
		&job.CompletedAt,
		&job.WorkerID,
		&job.LeaseToken,
		&job.LeaseExpiresAt,
		&job.HeartbeatAt,
		&job.AttemptCount,
		&job.MaxAttempts,
		&job.NextRetryAt,
		&job.RequiresKafkaDispatch,
	)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf(
			"claim job with lease: %w",
			err,
		)
	}

	return &job, nil
}

func (r *JobRepository) RenewLease(
	ctx context.Context,
	jobID uuid.UUID,
	leaseToken uuid.UUID,
	leaseDuration time.Duration,
) error {

	if leaseToken == uuid.Nil ||
		leaseDuration < time.Second {

		return fmt.Errorf("invalid lease configuration")
	}

	tx, err := r.db.Begin(ctx)

	if err != nil {
		return fmt.Errorf("begin lease renewal: %w", err)
	}

	defer rollbackLifecycleTransaction(tx)

	if err := lockJobLease(
		ctx,
		tx,
		jobID,
		leaseToken,
	); err != nil {
		return err
	}

	query := `
		UPDATE jobs
		SET
			heartbeat_at = clock_timestamp(),
			lease_expires_at = clock_timestamp() +
				($3::bigint * INTERVAL '1 millisecond'),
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
		leaseDuration.Milliseconds(),
	)

	if err != nil {
		return fmt.Errorf("renew job lease: %w", err)
	}

	if result.RowsAffected() != 1 {
		return ErrLeaseLost
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit lease renewal: %w", err)
	}

	return nil
}
