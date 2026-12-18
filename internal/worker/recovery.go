package worker

import (
	"context"
	"log"
	"time"

	"github.com/learning-developer555/go-distributed-file-processor/internal/repository"
)

const (
	DefaultRecoveryInterval = 5 * time.Second
	MaxRecoveryBatch        = 20
)

type RecoveryRepository interface {
	RecoverNextExpiredJob(
		ctx context.Context,
	) (*repository.RecoveryResult, error)
}

type RecoveryService struct {
	repository RecoveryRepository
	interval   time.Duration
}

func NewRecoveryService(
	repository RecoveryRepository,
	interval time.Duration,
) *RecoveryService {

	if interval <= 0 {
		interval = DefaultRecoveryInterval
	}

	return &RecoveryService{
		repository: repository,
		interval:   interval,
	}
}

func (s *RecoveryService) Run(ctx context.Context) {

	log.Printf(
		"Recovery service started: interval=%s",
		s.interval,
	)

	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {

		if ctx.Err() != nil {
			return
		}

		s.recoverExpiredJobs(ctx)

		select {
		case <-ctx.Done():
			log.Println("Recovery service stopped")
			return

		case <-ticker.C:
		}
	}
}

func (s *RecoveryService) recoverExpiredJobs(
	ctx context.Context,
) {

	for i := 0; i < MaxRecoveryBatch; i++ {

		if ctx.Err() != nil {
			return
		}

		result, err :=
			s.repository.RecoverNextExpiredJob(ctx)

		if err != nil {

			if ctx.Err() == nil {
				log.Printf(
					"Job recovery failed: %v",
					err,
				)
			}

			return
		}

		if result == nil {
			return
		}

		log.Printf(
			"Expired job recovered: id=%s status=%s attempt=%d/%d next_retry_at=%s",
			result.JobID,
			result.Status,
			result.AttemptCount,
			result.MaxAttempts,
			result.NextRetryAt.Format(time.RFC3339),
		)
	}
}
