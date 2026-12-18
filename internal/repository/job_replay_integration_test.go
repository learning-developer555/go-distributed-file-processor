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

func TestResetJobForReplay(t *testing.T) {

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
		t.Fatal("test requires fileprocessor_test")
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
		t.Fatal("test requires an empty jobs table")
	}

	repo := NewJobRepository(db)
	transactionRepo := NewTransactionRepository(db)

	job := &models.Job{
		ID:          uuid.New(),
		Filename:    "replay-test.zip",
		StoragePath: "tests/replay.zip",
		FileSize:    100,
		Status:      models.JobPending,
	}

	if err := repo.Create(ctx, job); err != nil {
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

	claim := func(workerID string) *models.Job {

		t.Helper()

		claimed, err := repo.ClaimNextJobWithLease(
			ctx,
			workerID,
			30*time.Second,
		)

		if err != nil {
			t.Fatal(err)
		}

		if claimed == nil ||
			claimed.ID != job.ID ||
			claimed.LeaseToken == nil {

			t.Fatal("expected successful claim")
		}

		return claimed
	}

	assertCounts := func(valid, failed int) {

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

		if validCount != valid ||
			failedCount != failed {

			t.Fatalf(
				"expected valid=%d failed=%d; got valid=%d failed=%d",
				valid,
				failed,
				validCount,
				failedCount,
			)
		}
	}

	firstClaim := claim("replay-worker-A")
	firstToken := *firstClaim.LeaseToken

	transaction := models.Transaction{
		JobID:         job.ID,
		TransactionID: "TXN-REPLAY",
		CustomerID:    "CUST-001",
		Amount:        json.Number("100.50"),
		Currency:      "USD",
		SourceFile:    "transactions.jsonl",
		LineNumber:    1,
	}

	failedRecord := models.FailedRecord{
		JobID:        job.ID,
		SourceFile:   "transactions.jsonl",
		LineNumber:   2,
		RawData:      `{"amount":-1}`,
		ErrorMessage: "invalid amount",
	}

	err = transactionRepo.SaveBatchWithLease(
		ctx,
		job.ID,
		firstToken,
		[]models.Transaction{transaction},
		[]models.FailedRecord{failedRecord},
	)

	if err != nil {
		t.Fatal(err)
	}

	assertCounts(1, 1)

	t.Log("First attempt persisted partial records")

	// Scenario 1: Invalid token cannot reset records.

	err = repo.ResetJobForReplay(
		ctx,
		job.ID,
		uuid.New(),
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}

	assertCounts(1, 1)

	t.Log("Invalid token cannot delete persisted records")

	// Scenario 2: Expired token cannot reset records.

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

	err = repo.ResetJobForReplay(
		ctx,
		job.ID,
		firstToken,
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}

	assertCounts(1, 1)

	t.Log("Expired token cannot reset records")

	// Recover the job.

	recovered, err := repo.RecoverNextExpiredJob(ctx)

	if err != nil {
		t.Fatal(err)
	}

	if recovered == nil ||
		recovered.Status != models.JobPending {

		t.Fatal("expected recovered pending job")
	}

	_, err = db.Exec(
		ctx,
		`
		UPDATE jobs
		SET next_retry_at = clock_timestamp()
		WHERE id = $1
		`,
		job.ID,
	)

	if err != nil {
		t.Fatal(err)
	}

	secondClaim := claim("replay-worker-B")
	secondToken := *secondClaim.LeaseToken

	// Scenario 3: Stale worker cannot reset new attempt.

	err = repo.ResetJobForReplay(
		ctx,
		job.ID,
		firstToken,
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}

	assertCounts(1, 1)

	t.Log("Stale worker cannot reset recovered job")

	// Scenario 4: Current owner resets previous attempt.

	err = repo.ResetJobForReplay(
		ctx,
		job.ID,
		secondToken,
	)

	if err != nil {
		t.Fatal(err)
	}

	assertCounts(0, 0)

	resetJob, err := repo.GetByID(ctx, job.ID)

	if err != nil {
		t.Fatal(err)
	}

	if resetJob.TotalRecords != 0 ||
		resetJob.ProcessedRecords != 0 ||
		resetJob.FailedRecords != 0 ||
		resetJob.Status != models.JobProcessing ||
		resetJob.AttemptCount != 2 ||
		resetJob.LeaseToken == nil ||
		*resetJob.LeaseToken != secondToken {

		t.Fatal("incorrect replay reset state")
	}

	t.Log("Current owner reset records and statistics")

	// Scenario 5: Repeated reset is safe before replay.

	err = repo.ResetJobForReplay(
		ctx,
		job.ID,
		secondToken,
	)

	if err != nil {
		t.Fatal(err)
	}

	assertCounts(0, 0)

	t.Log("Repeated reset produced consistent empty state")

	// Scenario 6: Replay with changed validation outcome.
	// Previously valid line 1 is now rejected.
	// Previously rejected line 2 is now valid.

	transaction.LineNumber = 2
	failedRecord.LineNumber = 1

	err = transactionRepo.SaveBatchWithLease(
		ctx,
		job.ID,
		secondToken,
		[]models.Transaction{transaction},
		[]models.FailedRecord{failedRecord},
	)

	if err != nil {
		t.Fatal(err)
	}

	assertCounts(1, 1)

	var overlappingRecords int

	err = db.QueryRow(
		ctx,
		`
		SELECT COUNT(*)
		FROM transactions t
		JOIN failed_records f
		  ON t.job_id = f.job_id
		 AND t.source_file = f.source_file
		 AND t.line_number = f.line_number
		WHERE t.job_id = $1
		`,
		job.ID,
	).Scan(&overlappingRecords)

	if err != nil {
		t.Fatal(err)
	}

	if overlappingRecords != 0 {
		t.Fatal("record exists in both tables")
	}

	t.Log("Replay avoided conflicting validation outcomes")

	// Scenario 7: Complete the replayed job.

	err = repo.CompleteJobWithLease(
		ctx,
		job.ID,
		secondToken,
	)

	if err != nil {
		t.Fatal(err)
	}

	completed, err := repo.GetByID(ctx, job.ID)

	if err != nil {
		t.Fatal(err)
	}

	if completed.Status != models.JobCompleted ||
		completed.TotalRecords != 2 ||
		completed.ProcessedRecords != 1 ||
		completed.FailedRecords != 1 {

		t.Fatal("incorrect replay completion statistics")
	}

	t.Log("Replayed job completed with accurate statistics")

	// Scenario 8: Completed job cannot be reset.

	err = repo.ResetJobForReplay(
		ctx,
		job.ID,
		secondToken,
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}

	assertCounts(1, 1)

	t.Log("Completed job protected against reset")
}
