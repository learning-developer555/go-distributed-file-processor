package worker

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
)

type LeaseRepository interface {
	RenewLease(
		ctx context.Context,
		jobID uuid.UUID,
		leaseToken uuid.UUID,
		leaseDuration time.Duration,
	) error
}

type HeartbeatService struct {
	repository    LeaseRepository
	interval      time.Duration
	leaseDuration time.Duration
}

func NewHeartbeatService(
	repository LeaseRepository,
	interval time.Duration,
	leaseDuration time.Duration,
) (*HeartbeatService, error) {

	if repository == nil {
		return nil, fmt.Errorf("missing lease repository")
	}

	if interval <= 0 ||
		leaseDuration < time.Second ||
		interval > leaseDuration/3 {

		return nil, fmt.Errorf(
			"invalid heartbeat configuration",
		)
	}

	return &HeartbeatService{
		repository:    repository,
		interval:      interval,
		leaseDuration: leaseDuration,
	}, nil
}

func (h *HeartbeatService) Run(
	ctx context.Context,
	jobID uuid.UUID,
	leaseToken uuid.UUID,
	cancelProcessing context.CancelCauseFunc,
) error {

	if jobID == uuid.Nil ||
		leaseToken == uuid.Nil ||
		cancelProcessing == nil {

		return fmt.Errorf("invalid heartbeat arguments")
	}

	ticker := time.NewTicker(h.interval)

	defer ticker.Stop()

	for {
		select {

		case <-ctx.Done():
			return nil

		case <-ticker.C:

			renewCtx, cancel := context.WithTimeout(
				ctx,
				h.interval,
			)

			err := h.repository.RenewLease(
				renewCtx,
				jobID,
				leaseToken,
				h.leaseDuration,
			)

			cancel()

			if ctx.Err() != nil {
				return nil
			}

			if err != nil {

				heartbeatErr := fmt.Errorf(
					"heartbeat failed for job %s: %w",
					jobID,
					err,
				)

				cancelProcessing(heartbeatErr)

				return heartbeatErr
			}
		}
	}
}
