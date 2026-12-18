package worker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"

	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
	"github.com/learning-developer555/go-distributed-file-processor/internal/processor"
	"github.com/learning-developer555/go-distributed-file-processor/internal/repository"
)

type JobRepository interface {
	LeaseRepository
	RecoveryRepository

	ClaimNextJobWithLease(
		ctx context.Context,
		workerID string,
		leaseDuration time.Duration,
	) (*models.Job, error)

	ResetJobForReplay(
		ctx context.Context,
		jobID uuid.UUID,
		leaseToken uuid.UUID,
	) error

	CompleteJobWithLease(
		ctx context.Context,
		jobID uuid.UUID,
		leaseToken uuid.UUID,
	) error

	FailOrRetryJobWithLease(
		ctx context.Context,
		jobID uuid.UUID,
		leaseToken uuid.UUID,
		errorMessage string,
		retryable bool,
		retryDelay time.Duration,
	) (models.JobStatus, error)
}

type FileProcessor interface {
	Process(
		ctx context.Context,
		job *models.Job,
	) (models.ProcessingStats, error)
}

type Worker struct {
	repository    JobRepository
	processor     FileProcessor
	heartbeat     *HeartbeatService
	recovery      *RecoveryService
	workerID      string
	pollInterval  time.Duration
	leaseDuration time.Duration
}

func NewWorker(
	repository JobRepository,
	processor FileProcessor,
	pollInterval time.Duration,
	leaseDuration time.Duration,
	heartbeatInterval time.Duration,
) (*Worker, error) {

	if repository == nil || processor == nil {
		return nil, fmt.Errorf(
			"missing worker dependencies",
		)
	}

	if pollInterval <= 0 {
		pollInterval = 2 * time.Second
	}

	heartbeat, err := NewHeartbeatService(
		repository,
		heartbeatInterval,
		leaseDuration,
	)

	if err != nil {
		return nil, err
	}

	return &Worker{
		repository: repository,
		processor:  processor,
		heartbeat:  heartbeat,

		recovery: NewRecoveryService(
			repository,
			DefaultRecoveryInterval,
		),

		workerID:      GenerateWorkerID(),
		pollInterval:  pollInterval,
		leaseDuration: leaseDuration,
	}, nil
}

func (w *Worker) Run(ctx context.Context) error {

	log.Printf(
		"Worker started: id=%s poll=%s lease=%s",
		w.workerID,
		w.pollInterval,
		w.leaseDuration,
	)

	recoveryCtx, stopRecovery :=
		context.WithCancel(ctx)

	recoveryDone := make(chan struct{})

	go func() {
		defer close(recoveryDone)
		w.recovery.Run(recoveryCtx)
	}()

	defer func() {
		stopRecovery()
		<-recoveryDone
	}()

	for {

		if err := ctx.Err(); err != nil {
			return err
		}

		processed, err := w.RunOnce(ctx)

		if ctx.Err() != nil {
			return ctx.Err()
		}

		if err != nil {
			log.Printf(
				"Worker iteration failed: %v",
				err,
			)
		}

		if processed && err == nil {
			continue
		}

		timer := time.NewTimer(w.pollInterval)

		select {

		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()

		case <-timer.C:
		}
	}
}

func (w *Worker) RunOnce(
	ctx context.Context,
) (bool, error) {

	job, err := w.repository.ClaimNextJobWithLease(
		ctx,
		w.workerID,
		w.leaseDuration,
	)

	if err != nil {
		return false, fmt.Errorf(
			"claim leased job: %w",
			err,
		)
	}

	if job == nil {
		return false, nil
	}

	if job.LeaseToken == nil ||
		*job.LeaseToken == uuid.Nil {

		return true, fmt.Errorf(
			"claimed job has no valid lease token",
		)
	}

	token := *job.LeaseToken

	log.Printf(
		"Job claimed: id=%s worker=%s attempt=%d/%d",
		job.ID,
		w.workerID,
		job.AttemptCount,
		job.MaxAttempts,
	)

	processingCtx, cancelProcessing :=
		context.WithCancelCause(ctx)

	defer cancelProcessing(nil)

	heartbeatCtx, stopHeartbeat :=
		context.WithCancel(context.Background())

	defer stopHeartbeat()

	heartbeatDone := make(chan error, 1)

	go func() {

		heartbeatDone <- w.heartbeat.Run(
			heartbeatCtx,
			job.ID,
			token,
			cancelProcessing,
		)
	}()

	// Reset records from previous attempts.
	// This must finish before processing starts.

	processErr := w.repository.ResetJobForReplay(
		processingCtx,
		job.ID,
		token,
	)

	var stats models.ProcessingStats

	if processErr == nil {

		log.Printf(
			"Replay reset completed: job=%s",
			job.ID,
		)

		stats, processErr = w.processor.Process(
			processingCtx,
			job,
		)
	}

	// Stop and join the heartbeat before finalizing.
	// This prevents a heartbeat from racing with
	// the release of job ownership.

	stopHeartbeat()

	heartbeatErr := <-heartbeatDone

	if heartbeatErr != nil {

		return true, fmt.Errorf(
			"heartbeat failed; leaving job for recovery: %w",
			heartbeatErr,
		)
	}

	if errors.Is(
		processErr,
		repository.ErrLeaseLost,
	) {

		return true, fmt.Errorf(
			"processing lease lost: %w",
			processErr,
		)
	}

	// Use a bounded independent context so that
	// graceful shutdown can still finalize the job.

	cleanupCtx, cancelCleanup :=
		context.WithTimeout(
			context.Background(),
			15*time.Second,
		)

	defer cancelCleanup()

	// Refresh and verify ownership before finalization.

	err = w.repository.RenewLease(
		cleanupCtx,
		job.ID,
		token,
		w.leaseDuration,
	)

	if err != nil {

		return true, fmt.Errorf(
			"cannot renew lease before finalization: %w",
			err,
		)
	}

	if processErr == nil {

		err = w.repository.CompleteJobWithLease(
			cleanupCtx,
			job.ID,
			token,
		)

		if err != nil {
			return true, fmt.Errorf(
				"complete leased job: %w",
				err,
			)
		}

		log.Printf(
			"Job completed: id=%s total=%d valid=%d invalid=%d",
			job.ID,
			stats.TotalRecords,
			stats.ProcessedRecords,
			stats.FailedRecords,
		)

		return true, nil
	}

	retryable :=
		!processor.IsPermanentError(processErr)

	errorMessage := "File processing failed"

	if processor.IsPermanentError(processErr) {
		errorMessage = "Permanent file processing failure"
	}

	if errors.Is(processErr, context.Canceled) {
		errorMessage = "Worker processing interrupted"
	}

	retryDelay := CalculateRetryDelay(
		job.AttemptCount,
	)

	status, err :=
		w.repository.FailOrRetryJobWithLease(
			cleanupCtx,
			job.ID,
			token,
			errorMessage,
			retryable,
			retryDelay,
		)

	if err != nil {
		return true, fmt.Errorf(
			"finalize failed job: %w; processing error: %v",
			err,
			processErr,
		)
	}

	log.Printf(
		"Job processing failed: id=%s attempt=%d status=%s error=%v",
		job.ID,
		job.AttemptCount,
		status,
		processErr,
	)

	if status == models.JobPending {

		log.Printf(
			"Job retry scheduled: id=%s delay=%s",
			job.ID,
			retryDelay,
		)
	}

	return true, nil
}
