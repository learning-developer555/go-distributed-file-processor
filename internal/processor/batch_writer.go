package processor

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
)

const DefaultBatchSize = 500

type TransactionRepository interface {
	SaveBatchWithLease(
		ctx context.Context,
		jobID uuid.UUID,
		leaseToken uuid.UUID,
		transactions []models.Transaction,
		failedRecords []models.FailedRecord,
	) error
}

type BatchWriter struct {
	repository    TransactionRepository
	batchSize     int
	jobID         uuid.UUID
	transactions  []models.Transaction
	failedRecords []models.FailedRecord
	stats         models.ProcessingStats
	leaseToken    uuid.UUID
}

func NewBatchWriter(
	repository TransactionRepository,
	batchSize int,
	jobID uuid.UUID,
	leaseToken uuid.UUID,
) *BatchWriter {

	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}

	return &BatchWriter{
		repository: repository,
		batchSize:  batchSize,
		jobID:      jobID,
		leaseToken: leaseToken,

		transactions: make(
			[]models.Transaction,
			0,
			batchSize,
		),

		failedRecords: make(
			[]models.FailedRecord,
			0,
			batchSize,
		),
	}
}

func (w *BatchWriter) Add(
	ctx context.Context,
	result RecordResult,
) error {

	if result.Err != nil {

		record := models.FailedRecord{
			JobID:      w.jobID,
			SourceFile: result.Job.SourceFile,
			LineNumber: result.Job.LineNumber,
			RawData:    sanitizeText(string(result.Job.Data)),
			ErrorMessage: sanitizeText(
				result.Err.Error(),
			),
		}

		w.failedRecords = append(
			w.failedRecords,
			record,
		)

	} else {

		if result.Transaction == nil {
			return fmt.Errorf(
				"missing validated transaction",
			)
		}

		transaction := *result.Transaction

		transaction.JobID = w.jobID
		transaction.SourceFile = result.Job.SourceFile
		transaction.LineNumber = result.Job.LineNumber

		w.transactions = append(
			w.transactions,
			transaction,
		)
	}

	if len(w.transactions)+len(w.failedRecords) >= w.batchSize {
		return w.Flush(ctx)
	}

	return nil
}

func (w *BatchWriter) Flush(
	ctx context.Context,
) error {

	if len(w.transactions)+len(w.failedRecords) == 0 {
		return nil
	}

	err := w.repository.SaveBatchWithLease(
		ctx,
		w.jobID,
		w.leaseToken,
		w.transactions,
		w.failedRecords,
	)

	if err != nil {
		return fmt.Errorf("flush batch: %w", err)
	}

	valid := int64(len(w.transactions))
	invalid := int64(len(w.failedRecords))

	w.stats.ProcessedRecords += valid
	w.stats.FailedRecords += invalid
	w.stats.TotalRecords += valid + invalid

	clear(w.transactions)
	clear(w.failedRecords)

	w.transactions = w.transactions[:0]
	w.failedRecords = w.failedRecords[:0]

	return nil
}

func (w *BatchWriter) Stats() models.ProcessingStats {
	return w.stats
}

func sanitizeText(value string) string {

	value = strings.ToValidUTF8(
		value,
		"\uFFFD",
	)

	return strings.ReplaceAll(
		value,
		"\x00",
		"\uFFFD",
	)
}
