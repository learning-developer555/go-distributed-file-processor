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

func TestFencedJobLifecycle(t *testing.T) {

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

	var jobIDs []uuid.UUID

	defer func() {

		cleanupCtx, cancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)

		defer cancel()

		for _, id := range jobIDs {

			queries := []string{
				"DELETE FROM failed_records WHERE job_id = $1",
				"DELETE FROM transactions WHERE job_id = $1",
				"DELETE FROM jobs WHERE id = $1",
			}

			for _, query := range queries {

				if _, err := db.Exec(
					cleanupCtx,
					query,
					id,
				); err != nil {

					t.Errorf(
						"cleanup failed: %v",
						err,
					)
				}
			}
		}
	}()

	createJob := func() *models.Job {

		t.Helper()

		job := &models.Job{
			ID:          uuid.New(),
			Filename:    "lifecycle-test.zip",
			StoragePath: "tests/lifecycle.zip",
			FileSize:    100,
			Status:      models.JobPending,
		}

		if err := repo.Create(ctx, job); err != nil {
			t.Fatal(err)
		}

		jobIDs = append(jobIDs, job.ID)

		return job
	}

	claimJob := func(id uuid.UUID) *models.Job {

		t.Helper()

		job, err := repo.ClaimNextJobWithLease(
			ctx,
			"lifecycle-test-worker",
			30*time.Second,
		)

		if err != nil {
			t.Fatal(err)
		}

		if job == nil ||
			job.ID != id ||
			job.LeaseToken == nil {

			t.Fatal("expected job claim")
		}

		return job
	}

	getJob := func(id uuid.UUID) *models.Job {

		t.Helper()

		job, err := repo.GetByID(ctx, id)

		if err != nil {
			t.Fatal(err)
		}

		return job
	}

	assertReleased := func(job *models.Job) {

		t.Helper()

		if job.WorkerID != nil ||
			job.LeaseToken != nil ||
			job.LeaseExpiresAt != nil ||
			job.HeartbeatAt != nil {

			t.Fatal("lease was not released")
		}
	}

	// Scenario 1: Invalid token cannot complete a job.

	job := createJob()
	claimed := claimJob(job.ID)
	token := *claimed.LeaseToken

	err = repo.CompleteJobWithLease(
		ctx,
		job.ID,
		uuid.New(),
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}

	if getJob(job.ID).Status != models.JobProcessing {
		t.Fatal("unauthorized completion changed status")
	}

	t.Log("Invalid token cannot complete job")

	// Scenario 2: Persist records and complete.

	transaction := models.Transaction{
		JobID:         job.ID,
		TransactionID: "TXN-LIFECYCLE",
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
		token,
		[]models.Transaction{transaction},
		[]models.FailedRecord{failedRecord},
	)

	if err != nil {
		t.Fatal(err)
	}

	err = repo.CompleteJobWithLease(
		ctx,
		job.ID,
		token,
	)

	if err != nil {
		t.Fatal(err)
	}

	completed := getJob(job.ID)

	if completed.Status != models.JobCompleted ||
		completed.TotalRecords != 2 ||
		completed.ProcessedRecords != 1 ||
		completed.FailedRecords != 1 ||
		completed.CompletedAt == nil {

		t.Fatal("incorrect completed job state")
	}

	assertReleased(completed)

	t.Log("Valid completion uses persisted database counts")

	// Scenario 3: Completed job cannot be modified.

	_, err = repo.FailOrRetryJobWithLease(
		ctx,
		job.ID,
		token,
		"stale failure",
		true,
		5*time.Second,
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}

	t.Log("Completed job cannot be retried by stale owner")

	// Scenario 4: Schedule a retry.

	retryJob := createJob()
	claimed = claimJob(retryJob.ID)
	firstToken := *claimed.LeaseToken

	status, err := repo.FailOrRetryJobWithLease(
		ctx,
		retryJob.ID,
		firstToken,
		"temporary storage failure",
		true,
		60*time.Second,
	)

	if err != nil {
		t.Fatal(err)
	}

	if status != models.JobPending {
		t.Fatal("expected pending retry")
	}

	pending := getJob(retryJob.ID)

	assertReleased(pending)

	if pending.AttemptCount != 1 ||
		pending.CompletedAt != nil ||
		pending.ErrorMessage == nil {

		t.Fatal("incorrect retry metadata")
	}

	t.Log("Retry scheduled and ownership released")

	// Scenario 5: Future retry cannot be claimed.

	unavailable, err := repo.ClaimNextJobWithLease(
		ctx,
		"another-worker",
		30*time.Second,
	)

	if err != nil {
		t.Fatal(err)
	}

	if unavailable != nil {
		t.Fatal("job claimed before retry time")
	}

	t.Log("Future retry correctly blocked")

	// Make the synthetic job immediately eligible.

	_, err = db.Exec(
		ctx,
		`
		UPDATE jobs
		SET next_retry_at = clock_timestamp()
		WHERE id = $1
		`,
		retryJob.ID,
	)

	if err != nil {
		t.Fatal(err)
	}

	claimed = claimJob(retryJob.ID)

	if claimed.AttemptCount != 2 ||
		*claimed.LeaseToken == firstToken {

		t.Fatal("incorrect retry ownership")
	}

	t.Log("Retry claim increments attempts and rotates token")

	// Scenario 6: Old owner cannot schedule another retry.

	_, err = repo.FailOrRetryJobWithLease(
		ctx,
		retryJob.ID,
		firstToken,
		"stale worker",
		true,
		0,
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}

	t.Log("Stale owner cannot modify retried job")

	// Scenario 7: Second failure allows third attempt.

	status, err = repo.FailOrRetryJobWithLease(
		ctx,
		retryJob.ID,
		*claimed.LeaseToken,
		"temporary failure",
		true,
		0,
	)

	if err != nil {
		t.Fatal(err)
	}

	if status != models.JobPending {
		t.Fatal("expected another retry")
	}

	claimed = claimJob(retryJob.ID)

	if claimed.AttemptCount != 3 {
		t.Fatal("expected third attempt")
	}

	// Scenario 8: Maximum attempts exhausted.

	status, err = repo.FailOrRetryJobWithLease(
		ctx,
		retryJob.ID,
		*claimed.LeaseToken,
		"maximum attempts reached",
		true,
		0,
	)

	if err != nil {
		t.Fatal(err)
	}

	if status != models.JobFailed {
		t.Fatal("expected terminal failure")
	}

	exhausted := getJob(retryJob.ID)

	assertReleased(exhausted)

	if exhausted.CompletedAt == nil ||
		exhausted.AttemptCount != 3 {

		t.Fatal("incorrect terminal failure metadata")
	}

	t.Log("Maximum attempts correctly enforced")

	// Scenario 9: Permanent failure does not retry.

	permanentJob := createJob()
	claimed = claimJob(permanentJob.ID)

	status, err = repo.FailOrRetryJobWithLease(
		ctx,
		permanentJob.ID,
		*claimed.LeaseToken,
		"corrupted ZIP archive",
		false,
		0,
	)

	if err != nil {
		t.Fatal(err)
	}

	if status != models.JobFailed {
		t.Fatal("permanent failure should not retry")
	}

	permanent := getJob(permanentJob.ID)

	assertReleased(permanent)

	if permanent.AttemptCount != 1 ||
		permanent.CompletedAt == nil {

		t.Fatal("incorrect permanent failure state")
	}

	t.Log("Permanent failure bypasses retries")

	// Scenario 10: Expired lease cannot finalize job.

	expiredJob := createJob()
	claimed = claimJob(expiredJob.ID)

	_, err = db.Exec(
		ctx,
		`
		UPDATE jobs
		SET lease_expires_at =
			clock_timestamp() - INTERVAL '1 second'
		WHERE id = $1
		`,
		expiredJob.ID,
	)

	if err != nil {
		t.Fatal(err)
	}

	err = repo.CompleteJobWithLease(
		ctx,
		expiredJob.ID,
		*claimed.LeaseToken,
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}

	_, err = repo.FailOrRetryJobWithLease(
		ctx,
		expiredJob.ID,
		*claimed.LeaseToken,
		"expired owner",
		true,
		0,
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}

	if getJob(expiredJob.ID).Status != models.JobProcessing {
		t.Fatal("expired owner modified job status")
	}

	t.Log("Expired lease cannot complete or retry job")
}
