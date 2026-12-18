package repository

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
)

func TestSaveBatchWithLease(t *testing.T) {

	dsn := os.Getenv("TEST_DATABASE_URL")

	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is not configured")
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
	)

	defer cancel()

	db, err := pgxpool.New(ctx, dsn)

	if err != nil {
		t.Fatal(err)
	}

	defer db.Close()

	var databaseName string

	err = db.QueryRow(
		ctx,
		"SELECT current_database()",
	).Scan(&databaseName)

	if err != nil {
		t.Fatal(err)
	}

	if databaseName != "fileprocessor_test" {
		t.Fatal("test requires fileprocessor_test database")
	}

	var existingJobs int

	err = db.QueryRow(
		ctx,
		"SELECT COUNT(*) FROM jobs",
	).Scan(&existingJobs)

	if err != nil {
		t.Fatal(err)
	}

	if existingJobs != 0 {
		t.Fatal("integration test requires an empty jobs table")
	}

	jobRepo := NewJobRepository(db)
	transactionRepo := NewTransactionRepository(db)

	job := &models.Job{
		ID:          uuid.New(),
		Filename:    "fencing-test.zip",
		StoragePath: "tests/fencing-test.zip",
		FileSize:    100,
		Status:      models.JobPending,
	}

	if err := jobRepo.Create(ctx, job); err != nil {
		t.Fatal(err)
	}

	defer func() {

		cleanupCtx, cancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)

		defer cancel()

		queries := []string{
			"DELETE FROM failed_records WHERE job_id = $1",
			"DELETE FROM transactions WHERE job_id = $1",
			"DELETE FROM jobs WHERE id = $1",
		}

		for _, query := range queries {

			if _, err := db.Exec(
				cleanupCtx,
				query,
				job.ID,
			); err != nil {

				t.Errorf("cleanup failed: %v", err)
			}
		}
	}()

	claimed, err := jobRepo.ClaimNextJobWithLease(
		ctx,
		"fencing-worker-A",
		30*time.Second,
	)

	if err != nil {
		t.Fatal(err)
	}

	if claimed == nil ||
		claimed.ID != job.ID ||
		claimed.LeaseToken == nil {

		t.Fatal("job was not successfully claimed")
	}

	token := *claimed.LeaseToken

	transaction := models.Transaction{
		JobID:         job.ID,
		TransactionID: "TXN-FENCE-001",
		CustomerID:    "CUST-001",
		Amount:        json.Number("250.50"),
		Currency:      "USD",
		SourceFile:    "transactions.jsonl",
		LineNumber:    1,
	}

	failedRecord := models.FailedRecord{
		JobID:        job.ID,
		SourceFile:   "transactions.jsonl",
		LineNumber:   2,
		RawData:      `{"amount":-100}`,
		ErrorMessage: "invalid transaction amount",
	}

	assertCounts := func(
		expectedValid int,
		expectedFailed int,
	) {

		t.Helper()

		var validCount int
		var failedCount int

		err := db.QueryRow(
			ctx,
			"SELECT COUNT(*) FROM transactions WHERE job_id = $1",
			job.ID,
		).Scan(&validCount)

		if err != nil {
			t.Fatal(err)
		}

		err = db.QueryRow(
			ctx,
			"SELECT COUNT(*) FROM failed_records WHERE job_id = $1",
			job.ID,
		).Scan(&failedCount)

		if err != nil {
			t.Fatal(err)
		}

		if validCount != expectedValid ||
			failedCount != expectedFailed {

			t.Fatalf(
				"expected valid=%d failed=%d; got valid=%d failed=%d",
				expectedValid,
				expectedFailed,
				validCount,
				failedCount,
			)
		}
	}

	// Scenario 1: Valid lease.

	err = transactionRepo.SaveBatchWithLease(
		ctx,
		job.ID,
		token,
		[]models.Transaction{transaction},
		[]models.FailedRecord{failedRecord},
	)

	if err != nil {
		t.Fatal(err)
	}

	assertCounts(1, 1)

	t.Log("Valid lease successfully persisted batch")

	// Scenario 2: Duplicate batch.

	err = transactionRepo.SaveBatchWithLease(
		ctx,
		job.ID,
		token,
		[]models.Transaction{transaction},
		[]models.FailedRecord{failedRecord},
	)

	if err != nil {
		t.Fatal(err)
	}

	assertCounts(1, 1)

	t.Log("Duplicate batch did not create duplicate records")

	// Prepare new records to detect unauthorized writes.

	transaction.TransactionID = "TXN-FENCE-002"
	transaction.LineNumber = 3
	failedRecord.LineNumber = 4

	// Scenario 3: Invalid lease token.

	err = transactionRepo.SaveBatchWithLease(
		ctx,
		job.ID,
		uuid.New(),
		[]models.Transaction{transaction},
		[]models.FailedRecord{failedRecord},
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf(
			"expected ErrLeaseLost, got %v",
			err,
		)
	}

	assertCounts(1, 1)

	t.Log("Invalid lease token rejected without inserting records")

	// Scenario 4: Expired lease.

	_, err = db.Exec(
		ctx,
		`
		UPDATE jobs
		SET lease_expires_at =
			clock_timestamp() - INTERVAL '1 second'
		WHERE id = $1
		`,
		job.ID,
	)

	if err != nil {
		t.Fatal(err)
	}

	err = transactionRepo.SaveBatchWithLease(
		ctx,
		job.ID,
		token,
		[]models.Transaction{transaction},
		[]models.FailedRecord{failedRecord},
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf(
			"expected expired lease rejection, got %v",
			err,
		)
	}

	assertCounts(1, 1)

	t.Log("Expired lease rejected without inserting records")

	// Scenario 5: Simulate ownership transfer.

	newToken := uuid.New()

	_, err = db.Exec(
		ctx,
		`
		UPDATE jobs
		SET worker_id = 'fencing-worker-B',
		    lease_token = $2,
		    heartbeat_at = clock_timestamp(),
		    lease_expires_at =
		        clock_timestamp() + INTERVAL '30 seconds',
		    attempt_count = attempt_count + 1
		WHERE id = $1
		`,
		job.ID,
		newToken,
	)

	if err != nil {
		t.Fatal(err)
	}

	err = transactionRepo.SaveBatchWithLease(
		ctx,
		job.ID,
		token,
		[]models.Transaction{transaction},
		[]models.FailedRecord{failedRecord},
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf(
			"expected stale worker rejection, got %v",
			err,
		)
	}

	assertCounts(1, 1)

	t.Log("Stale worker rejected after ownership transfer")

	// Scenario 6: New owner writes successfully.

	err = transactionRepo.SaveBatchWithLease(
		ctx,
		job.ID,
		newToken,
		[]models.Transaction{transaction},
		[]models.FailedRecord{failedRecord},
	)

	if err != nil {
		t.Fatal(err)
	}

	assertCounts(2, 2)

	t.Log("New worker successfully persisted batch")

	// Scenario 7: Cross-job write rejection.

	wrongTransaction := transaction
	wrongTransaction.JobID = uuid.New()

	err = transactionRepo.SaveBatchWithLease(
		ctx,
		job.ID,
		newToken,
		[]models.Transaction{wrongTransaction},
		nil,
	)

	if err == nil {
		t.Fatal("expected cross-job write rejection")
	}

	assertCounts(2, 2)

	t.Log("Cross-job transaction correctly rejected")

	// Scenario 8: Atomic rollback on database failure.

	validTransaction := transaction
	validTransaction.TransactionID = "TXN-ROLLBACK"
	validTransaction.LineNumber = 5

	invalidTransaction := transaction
	invalidTransaction.TransactionID = "TXN-INVALID"
	invalidTransaction.LineNumber = 6
	invalidTransaction.Amount = json.Number("-100")

	err = transactionRepo.SaveBatchWithLease(
		ctx,
		job.ID,
		newToken,
		[]models.Transaction{
			validTransaction,
			invalidTransaction,
		},
		nil,
	)

	if err == nil {
		t.Fatal("expected database constraint failure")
	}

	assertCounts(2, 2)

	t.Log("Failed batch rolled back all inserts")
}
