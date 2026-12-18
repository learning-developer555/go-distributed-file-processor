package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
	"github.com/learning-developer555/go-distributed-file-processor/internal/processor"
	"github.com/learning-developer555/go-distributed-file-processor/internal/repository"
)

type lifecycleRepository struct {
	job         *models.Job
	resetCalled bool
	completed   bool
	failed      bool
	retryable   bool
	retryDelay  time.Duration
	renewErr    error
}

func (r *lifecycleRepository) ClaimNextJobWithLease(
	ctx context.Context,
	workerID string,
	leaseDuration time.Duration,
) (*models.Job, error) {

	job := r.job
	r.job = nil

	return job, nil
}

func (r *lifecycleRepository) RenewLease(
	ctx context.Context,
	jobID uuid.UUID,
	token uuid.UUID,
	duration time.Duration,
) error {

	return r.renewErr
}

func (r *lifecycleRepository) RecoverNextExpiredJob(
	ctx context.Context,
) (*repository.RecoveryResult, error) {

	return nil, nil
}

func (r *lifecycleRepository) ResetJobForReplay(
	ctx context.Context,
	jobID uuid.UUID,
	token uuid.UUID,
) error {

	r.resetCalled = true
	return nil
}

func (r *lifecycleRepository) CompleteJobWithLease(
	ctx context.Context,
	jobID uuid.UUID,
	token uuid.UUID,
) error {

	r.completed = true
	return nil
}

func (r *lifecycleRepository) FailOrRetryJobWithLease(
	ctx context.Context,
	jobID uuid.UUID,
	token uuid.UUID,
	message string,
	retryable bool,
	delay time.Duration,
) (models.JobStatus, error) {

	r.failed = true
	r.retryable = retryable
	r.retryDelay = delay

	if retryable {
		return models.JobPending, nil
	}

	return models.JobFailed, nil
}

type lifecycleProcessor struct {
	err        error
	repository *lifecycleRepository
	t          *testing.T
}

func (p *lifecycleProcessor) Process(
	ctx context.Context,
	job *models.Job,
) (models.ProcessingStats, error) {

	if !p.repository.resetCalled {
		p.t.Error("processing started before replay reset")
	}

	return models.ProcessingStats{
		TotalRecords:     3,
		ProcessedRecords: 2,
		FailedRecords:    1,
	}, p.err
}

func TestWorkerLifecycle(t *testing.T) {

	tests := []struct {
		name          string
		processErr    error
		renewErr      error
		wantCompleted bool
		wantFailed    bool
		wantRetryable bool
		wantError     bool
	}{
		{
			name:          "successful processing",
			wantCompleted: true,
		},
		{
			name:          "temporary processing failure",
			processErr:    errors.New("storage unavailable"),
			wantFailed:    true,
			wantRetryable: true,
		},
		{
			name: "permanent processing failure",
			processErr: processor.PermanentError(
				errors.New("invalid archive"),
			),
			wantFailed: true,
		},
		{
			name:       "lease lost during processing",
			processErr: repository.ErrLeaseLost,
			wantError:  true,
		},
		{
			name:      "lease lost before completion",
			renewErr:  repository.ErrLeaseLost,
			wantError: true,
		},
	}

	for _, tt := range tests {

		t.Run(tt.name, func(t *testing.T) {

			token := uuid.New()

			repo := &lifecycleRepository{
				job: &models.Job{
					ID:           uuid.New(),
					Status:       models.JobProcessing,
					LeaseToken:   &token,
					AttemptCount: 1,
					MaxAttempts:  3,
				},
				renewErr: tt.renewErr,
			}

			fileProcessor := &lifecycleProcessor{
				err:        tt.processErr,
				repository: repo,
				t:          t,
			}

			w, err := NewWorker(
				repo,
				fileProcessor,
				2*time.Second,
				30*time.Second,
				10*time.Second,
			)

			if err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithTimeout(
				context.Background(),
				5*time.Second,
			)

			defer cancel()

			processed, err := w.RunOnce(ctx)

			if !processed {
				t.Fatal("expected a claimed job")
			}

			if (err != nil) != tt.wantError {
				t.Fatalf("unexpected error: %v", err)
			}

			if !repo.resetCalled {
				t.Fatal("replay reset was not called")
			}

			if repo.completed != tt.wantCompleted {
				t.Fatal("incorrect completion behavior")
			}

			if repo.failed != tt.wantFailed {
				t.Fatal("incorrect failure behavior")
			}

			if repo.retryable != tt.wantRetryable {
				t.Fatal("incorrect retry classification")
			}

			if tt.wantRetryable &&
				repo.retryDelay != 5*time.Second {

				t.Fatal("incorrect retry delay")
			}
		})
	}
}
