package repository

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
)

type TransactionRepository struct {
	db *pgxpool.Pool
}

func NewTransactionRepository(
	db *pgxpool.Pool,
) *TransactionRepository {

	return &TransactionRepository{
		db: db,
	}
}

func (r *TransactionRepository) SaveBatchWithLease(
	ctx context.Context,
	jobID uuid.UUID,
	leaseToken uuid.UUID,
	transactions []models.Transaction,
	failedRecords []models.FailedRecord,
) error {

	if jobID == uuid.Nil ||
		leaseToken == uuid.Nil {

		return ErrLeaseLost
	}

	for _, transaction := range transactions {

		if transaction.JobID != jobID {
			return fmt.Errorf(
				"transaction belongs to another job",
			)
		}
	}

	for _, record := range failedRecords {

		if record.JobID != jobID {
			return fmt.Errorf(
				"failed record belongs to another job",
			)
		}
	}

	return r.saveBatch(
		ctx,
		jobID,
		leaseToken,
		transactions,
		failedRecords,
	)
}

func (r *TransactionRepository) saveBatch(
	ctx context.Context,
	jobID uuid.UUID,
	leaseToken uuid.UUID,
	transactions []models.Transaction,
	failedRecords []models.FailedRecord,

) error {

	if len(transactions)+len(failedRecords) == 0 {
		return nil
	}

	batchCtx, cancel := context.WithTimeout(
		ctx,
		5*time.Second,
	)

	defer cancel()

	tx, err := r.db.Begin(batchCtx)

	if err != nil {
		return fmt.Errorf(
			"begin batch transaction: %w",
			err,
		)
	}

	defer func() {

		cleanupCtx, cleanupCancel :=
			context.WithTimeout(
				context.Background(),
				5*time.Second,
			)

		defer cleanupCancel()

		_ = tx.Rollback(cleanupCtx)
	}()

	if err := lockJobLease(
		batchCtx,
		tx,
		jobID,
		leaseToken,
	); err != nil {

		return fmt.Errorf(
			"authorize batch: %w",
			err,
		)
	}

	batch := &pgx.Batch{}

	for _, transaction := range transactions {

		batch.Queue(
			`
			INSERT INTO transactions (
				job_id,
				transaction_id,
				customer_id,
				amount,
				currency,
				source_file,
				line_number
			)
			VALUES (
				$1, $2, $3,
				$4::text::numeric,
				$5, $6, $7
			)
			ON CONFLICT (
				job_id,
				source_file,
				line_number
			)
			DO NOTHING
			`,
			transaction.JobID,
			transaction.TransactionID,
			transaction.CustomerID,
			transaction.Amount.String(),
			transaction.Currency,
			transaction.SourceFile,
			transaction.LineNumber,
		)
	}

	for _, record := range failedRecords {

		batch.Queue(
			`
			INSERT INTO failed_records (
				job_id,
				source_file,
				line_number,
				raw_data,
				error_message
			)
			VALUES ($1, $2, $3, $4, $5)
			ON CONFLICT (
				job_id,
				source_file,
				line_number
			)
			DO NOTHING
			`,
			record.JobID,
			record.SourceFile,
			record.LineNumber,
			record.RawData,
			record.ErrorMessage,
		)
	}

	results := tx.SendBatch(
		batchCtx,
		batch,
	)

	for i := 0; i < batch.Len(); i++ {

		if _, err := results.Exec(); err != nil {

			_ = results.Close()

			return fmt.Errorf(
				"execute batch statement: %w",
				err,
			)
		}
	}

	if err := results.Close(); err != nil {
		return fmt.Errorf(
			"close batch: %w",
			err,
		)
	}

	if err := verifyJobLease(
		batchCtx,
		tx,
		jobID,
		leaseToken,
	); err != nil {

		return fmt.Errorf(
			"verify lease before commit: %w",
			err,
		)
	}

	if err := tx.Commit(batchCtx); err != nil {
		return fmt.Errorf(
			"commit batch: %w",
			err,
		)
	}

	return nil
}
