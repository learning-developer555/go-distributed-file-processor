package repository

import (
	"context"
	"errors"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"os"
	"testing"
	"time"

	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
)

func TestClaimNextJobWithLease(t *testing.T) {

	dsn := os.Getenv("TEST_DATABASE_URL")

	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is not configured")
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		15*time.Second,
	)

	defer cancel()

	db, err := pgxpool.New(ctx, dsn)

	if err != nil {
		t.Fatal(err)
	}

	defer db.Close()

	if err := db.Ping(ctx); err != nil {
		t.Fatal(err)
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

	repo := NewJobRepository(db)

	job := &models.Job{
		ID:          uuid.New(),
		Filename:    "lease-test.zip",
		StoragePath: "tests/lease-test.zip",
		FileSize:    100,
		Status:      models.JobPending,
	}

	err = repo.Create(ctx, job)

	if err != nil {
		t.Fatal(err)
	}

	defer func() {

		cleanupCtx, cancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)

		defer cancel()

		_, err := db.Exec(
			cleanupCtx,
			"DELETE FROM jobs WHERE id = $1",
			job.ID,
		)

		if err != nil {
			t.Errorf("cleanup test job: %v", err)
		}
	}()

	type claimResult struct {
		job *models.Job
		err error
	}

	results := make(chan claimResult, 2)
	start := make(chan struct{})

	for _, workerID := range []string{
		"test-worker-A",
		"test-worker-B",
	} {

		go func(id string) {

			<-start

			claimedJob, err :=
				repo.ClaimNextJobWithLease(
					ctx,
					id,
					30*time.Second,
				)

			results <- claimResult{
				job: claimedJob,
				err: err,
			}

		}(workerID)
	}

	close(start)

	var claimedJobs []*models.Job

	for i := 0; i < 2; i++ {

		result := <-results

		if result.err != nil {
			t.Errorf("claim failed: %v", result.err)
			continue
		}

		if result.job != nil {
			claimedJobs = append(
				claimedJobs,
				result.job,
			)
		}
	}

	if len(claimedJobs) != 1 {
		t.Fatalf(
			"expected exactly one claim, got %d",
			len(claimedJobs),
		)
	}

	claimed := claimedJobs[0]

	if claimed.ID != job.ID {
		t.Fatal("unexpected job claimed")
	}

	if claimed.Status != models.JobProcessing {
		t.Fatal("expected PROCESSING status")
	}

	if claimed.WorkerID == nil ||
		*claimed.WorkerID == "" {

		t.Fatal("missing worker identity")
	}

	if claimed.LeaseToken == nil ||
		*claimed.LeaseToken == uuid.Nil {

		t.Fatal("missing lease token")
	}

	if claimed.LeaseExpiresAt == nil ||
		claimed.HeartbeatAt == nil {

		t.Fatal("missing lease timestamps")
	}

	if claimed.LeaseExpiresAt.Sub(
		*claimed.HeartbeatAt,
	) != 30*time.Second {

		t.Fatal("unexpected lease duration")
	}

	if claimed.AttemptCount != 1 {
		t.Fatalf(
			"expected attempt count 1, got %d",
			claimed.AttemptCount,
		)
	}

	if claimed.MaxAttempts != 3 {
		t.Fatal("unexpected maximum attempts")
	}

	t.Logf(
		"Job claimed by: %s",
		*claimed.WorkerID,
	)

	t.Log(
		"Only one worker successfully claimed the job",
	)

	originalExpiry := *claimed.LeaseExpiresAt

	err = repo.RenewLease(
		ctx,
		claimed.ID,
		*claimed.LeaseToken,
		60*time.Second,
	)

	if err != nil {
		t.Fatalf("valid lease renewal failed: %v", err)
	}

	updatedJob, err := repo.GetByID(
		ctx,
		claimed.ID,
	)

	if err != nil {
		t.Fatal(err)
	}

	if updatedJob.LeaseExpiresAt == nil ||
		!updatedJob.LeaseExpiresAt.After(originalExpiry) {

		t.Fatal("lease expiration was not extended")
	}

	t.Log("Valid lease successfully renewed")

	err = repo.RenewLease(
		ctx,
		claimed.ID,
		uuid.New(),
		30*time.Second,
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf(
			"expected ErrLeaseLost for invalid token, got %v",
			err,
		)
	}

	t.Log("Invalid lease token correctly rejected")

	_, err = db.Exec(
		ctx,
		`
	UPDATE jobs
	SET lease_expires_at =
		clock_timestamp() - INTERVAL '1 second'
	WHERE id = $1
	`,
		claimed.ID,
	)

	if err != nil {
		t.Fatal(err)
	}

	err = repo.RenewLease(
		ctx,
		claimed.ID,
		*claimed.LeaseToken,
		30*time.Second,
	)

	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf(
			"expected ErrLeaseLost for expired lease, got %v",
			err,
		)
	}

	t.Log("Expired lease correctly rejected")

}
