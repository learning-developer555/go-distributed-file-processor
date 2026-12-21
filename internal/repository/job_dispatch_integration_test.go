package repository

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
)

func TestRecordJobDispatch(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is not configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	repo := NewJobRepository(db)
	var jobIDs []uuid.UUID
	defer func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cleanupCancel()
		if _, err := db.Exec(cleanupCtx, "DELETE FROM jobs WHERE id = ANY($1)", jobIDs); err != nil {
			t.Errorf("cleanup dispatch test jobs: %v", err)
		}
	}()
	createJobEvent := func() *events.JobEvent {
		t.Helper()
		job := &models.Job{
			ID: uuid.New(), Filename: "dispatch.zip", StoragePath: "tests/dispatch.zip",
			FileSize: 100, Status: models.JobPending,
		}
		if err := repo.Create(ctx, job); err != nil {
			t.Fatal(err)
		}
		jobIDs = append(jobIDs, job.ID)
		event, err := events.NewFileUploadedEvent(job.ID, job.StoragePath, job.FileSize)
		if err != nil {
			t.Fatal(err)
		}
		return event
	}

	event := createJobEvent()
	var requiresDispatch bool
	if err := db.QueryRow(ctx, "SELECT requires_kafka_dispatch FROM jobs WHERE id = $1", event.JobID).
		Scan(&requiresDispatch); err != nil || requiresDispatch {
		t.Fatalf("expected legacy job to default to ungated: requires dispatch=%t, err=%v", requiresDispatch, err)
	}
	if _, err := db.Exec(ctx, "UPDATE jobs SET dispatch_event_id = $2 WHERE id = $1", event.JobID, event.EventID); err == nil {
		t.Fatal("expected partial dispatch metadata to be rejected")
	}
	if err := repo.RecordJobDispatch(ctx, event); err != nil {
		t.Fatal(err)
	}
	var recorded uuid.UUID
	var dispatchedAt time.Time
	if err := db.QueryRow(ctx, "SELECT dispatch_event_id, dispatched_at FROM jobs WHERE id = $1", event.JobID).
		Scan(&recorded, &dispatchedAt); err != nil || recorded != event.EventID || dispatchedAt.IsZero() {
		t.Fatalf("dispatch was not recorded: event=%s, time=%s, err=%v", recorded, dispatchedAt, err)
	}

	if _, err := db.Exec(ctx, `
		UPDATE jobs SET status = 'PROCESSING', attempt_count = 1, worker_id = 'dispatch-test',
			lease_token = $2, lease_expires_at = NOW() + INTERVAL '1 minute'
		WHERE id = $1
	`, event.JobID, uuid.New()); err != nil {
		t.Fatal(err)
	}
	snapshot := func() string {
		t.Helper()
		var row string
		if err := db.QueryRow(ctx, "SELECT to_jsonb(j)::text FROM jobs j WHERE id = $1", event.JobID).Scan(&row); err != nil {
			t.Fatal(err)
		}
		return row
	}
	before := snapshot()
	if err := repo.RecordJobDispatch(ctx, event); err != nil {
		t.Fatalf("redelivery: %v", err)
	}
	conflict := *event
	conflict.EventID = uuid.New()
	if err := repo.RecordJobDispatch(ctx, &conflict); !errors.Is(err, ErrJobDispatchConflict) {
		t.Fatalf("different event for the same job: %v", err)
	}
	conflict = *event
	conflict.FileSize++
	if err := repo.RecordJobDispatch(ctx, &conflict); !errors.Is(err, ErrJobDispatchConflict) {
		t.Fatalf("mismatched metadata: %v", err)
	}
	if snapshot() != before {
		t.Fatal("redelivery or conflict changed the job row")
	}

	otherEvent := createJobEvent()
	otherEvent.EventID = event.EventID
	if err := repo.RecordJobDispatch(ctx, otherEvent); !errors.Is(err, ErrJobDispatchConflict) {
		t.Fatalf("event reuse across jobs: %v", err)
	}
	otherEvent.JobID = uuid.New()
	if err := repo.RecordJobDispatch(ctx, otherEvent); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("missing job: %v", err)
	}
}
