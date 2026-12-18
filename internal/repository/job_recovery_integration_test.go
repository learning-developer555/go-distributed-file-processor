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

func TestRecoverExpiredJobs(t *testing.T) {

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
		Filename:    "recovery-test.zip",
		StoragePath: "tests/recovery.zip",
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

			t.Fatal("expected successful job claim")
		}

		return claimed
	}

	expireLease := func() {

		t.Helper()

		_, err := db.Exec(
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
	}

	makeRetryEligible := func() {

		t.Helper()

		_, err := db.Exec(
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
	}

	assertNoRecovery := func() {

		t.Helper()

		result, err := repo.RecoverNextExpiredJob(ctx)

		if err != nil {
			t.Fatal(err)
		}

		if result != nil {
			t.Fatal("unexpected job recovery")
		}
	}

	// Scenario 1: Pending jobs are ignored.

	assertNoRecovery()

	t.Log("Pending job correctly ignored")

	// Scenario 2: Active leases are ignored.

	firstClaim := claim("recovery-worker-A")
	firstToken := *firstClaim.LeaseToken

	assertNoRecovery()

	t.Log("Active lease correctly ignored")

	// Persist a record before simulating a crash.

	transaction := models.Transaction{
		JobID:         job.ID,
		TransactionID: "TXN-RECOVERY",
		CustomerID:    "CUST-001",
		Amount:        json.Number("100.50"),
		Currency:      "USD",
		SourceFile:    "transactions.jsonl",
		LineNumber:    1,
	}

	err = transactionRepo.SaveBatchWithLease(
		ctx,
		job.ID,
		firstToken,
		[]models.Transaction{transaction},
		nil,
	)

	if err != nil {
		t.Fatal(err)
	}

	expireLease()

	// Scenario 3: Concurrent recovery operations.

	type recoveryOutcome struct {
		result *RecoveryResult
		err    error
	}

	start := make(chan struct{})
	outcomes := make(chan recoveryOutcome, 2)

	for i := 0; i < 2; i++ {

		go func() {

			<-start

			result, err :=
				repo.RecoverNextExpiredJob(ctx)

			outcomes <- recoveryOutcome{
				result: result,
				err:    err,
			}
		}()
	}

	close(start)

	var recovered *RecoveryResult
	recoveryCount := 0

	for i := 0; i < 2; i++ {

		outcome := <-outcomes

		if outcome.err != nil {
			t.Error(outcome.err)
			continue
		}

		if outcome.result != nil {
			recovered = outcome.result
			recoveryCount++
		}
	}

	if t.Failed() {
		t.FailNow()
	}

	if recoveryCount != 1 {
		t.Fatalf(
			"expected one recovery, got %d",
			recoveryCount,
		)
	}

	if recovered.JobID != job.ID ||
		recovered.Status != models.JobPending ||
		recovered.AttemptCount != 1 {

		t.Fatal("incorrect recovery result")
	}

	t.Log("Only one concurrent recovery succeeded")

	// Scenario 4: Verify released ownership and statistics.

	pending, err := repo.GetByID(ctx, job.ID)

	if err != nil {
		t.Fatal(err)
	}

	if pending.WorkerID != nil ||
		pending.LeaseToken != nil ||
		pending.LeaseExpiresAt != nil ||
		pending.HeartbeatAt != nil {

		t.Fatal("recovery did not release ownership")
	}

	if pending.Status != models.JobPending ||
		pending.AttemptCount != 1 ||
		pending.TotalRecords != 1 ||
		pending.ProcessedRecords != 1 ||
		pending.CompletedAt != nil {

		t.Fatal("incorrect recovered job state")
	}

	delay := pending.NextRetryAt.Sub(
		pending.UpdatedAt,
	)

	if delay < 4*time.Second ||
		delay > 6*time.Second {

		t.Fatalf(
			"expected approximately 5s retry delay, got %s",
			delay,
		)
	}

	t.Log("Recovery preserved persisted records and scheduled retry")

	// Scenario 5: Retry delay is respected.

	unavailable, err := repo.ClaimNextJobWithLease(
		ctx,
		"recovery-worker-B",
		30*time.Second,
	)

	if err != nil {
		t.Fatal(err)
	}

	if unavailable != nil {
		t.Fatal("job claimed before retry time")
	}

	t.Log("Recovered job respects retry delay")

	// Scenario 6: New worker receives a fresh token.

	makeRetryEligible()

	secondClaim := claim("recovery-worker-B")

	if secondClaim.AttemptCount != 2 ||
		*secondClaim.LeaseToken == firstToken {

		t.Fatal("incorrect recovered job claim")
	}

	t.Log("New worker received fresh lease token")

	// Scenario 7: Old worker cannot write or renew.

	transaction.LineNumber = 2

	err = transactionRepo.SaveBatchWithLease(
		ctx,
		job.ID,
		firstToken,
		[]models.Transaction{transaction},
		nil,
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}

	err = repo.RenewLease(
		ctx,
		job.ID,
		firstToken,
		30*time.Second,
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}

	t.Log("Original worker cannot write or renew after recovery")

	// Scenario 8: Second crash schedules longer retry.

	expireLease()

	recovered, err = repo.RecoverNextExpiredJob(ctx)

	if err != nil {
		t.Fatal(err)
	}

	if recovered == nil ||
		recovered.Status != models.JobPending ||
		recovered.AttemptCount != 2 {

		t.Fatal("expected second recovery")
	}

	pending, err = repo.GetByID(ctx, job.ID)

	if err != nil {
		t.Fatal(err)
	}

	delay = pending.NextRetryAt.Sub(
		pending.UpdatedAt,
	)

	if delay < 9*time.Second ||
		delay > 11*time.Second {

		t.Fatalf(
			"expected approximately 10s retry delay, got %s",
			delay,
		)
	}

	t.Log("Second recovery applied exponential backoff")

	// Scenario 9: Maximum attempts exhausted.

	makeRetryEligible()

	thirdClaim := claim("recovery-worker-C")

	if thirdClaim.AttemptCount != 3 {
		t.Fatal("expected third processing attempt")
	}

	expireLease()

	recovered, err = repo.RecoverNextExpiredJob(ctx)

	if err != nil {
		t.Fatal(err)
	}

	if recovered == nil ||
		recovered.Status != models.JobFailed ||
		recovered.AttemptCount != 3 {

		t.Fatal("expected terminal recovery failure")
	}

	failed, err := repo.GetByID(ctx, job.ID)

	if err != nil {
		t.Fatal(err)
	}

	if failed.CompletedAt == nil ||
		failed.LeaseToken != nil ||
		failed.WorkerID != nil ||
		failed.LeaseExpiresAt != nil ||
		failed.HeartbeatAt != nil ||
		failed.ProcessedRecords != 1 {

		t.Fatal("incorrect terminal recovery state")
	}

	t.Log("Expired job marked FAILED after maximum attempts")

	// Scenario 10: Failed jobs cannot be recovered again.

	assertNoRecovery()

	unavailable, err = repo.ClaimNextJobWithLease(
		ctx,
		"recovery-worker-D",
		30*time.Second,
	)

	if err != nil {
		t.Fatal(err)
	}

	if unavailable != nil {
		t.Fatal("terminal job was claimed again")
	}

	t.Log("Terminal job cannot be recovered or claimed again")
}
