package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
)

var (
	ErrOffsetCommitFailed = errors.New(
		"Kafka offset commit failed",
	)

	ErrEventHandlingFailed = errors.New(
		"Kafka event handling failed",
	)

	ErrInvalidEventHandler = errors.New(
		"invalid Kafka event handler",
	)
)

const DefaultOffsetCommitTimeout = 10 * time.Second

// EventHandler handles a validated application event.
//
// A nil error means the event has been successfully
// handled and is eligible for offset commitment.
type EventHandler func(
	ctx context.Context,
	event *events.JobEvent,
) error

// ProcessNext receives, validates, handles and commits
// one Kafka record.
//
// This method must be called sequentially by a single
// consumer loop. Do not mix it with direct Poll calls.
//
// On failure, the consumer is closed to prevent later
// commits from skipping an unsuccessful record.
func (c *Consumer) ProcessNext(
	ctx context.Context,
	handler EventHandler,
) (bool, error) {
	if c == nil || c.client == nil {
		return false, ErrConsumerUnavailable
	}

	if handler == nil {
		return false, ErrInvalidEventHandler
	}

	record, err := c.Poll(ctx)

	if err != nil {
		c.Close()
		return false, err
	}

	if record == nil {
		return false, nil
	}

	success := false

	defer func() {
		c.AllowRebalance()

		if !success {
			c.Close()
		}
	}()

	if err := handleRecord(ctx, record, handler, c.reject); err != nil {
		return false, err
	}

	// Do not commit if processing was interrupted.
	if err := ctx.Err(); err != nil {
		return false, err
	}

	// Step 3: Commit only after successful handling.
	commitCtx, cancel := context.WithTimeout(
		ctx,
		DefaultOffsetCommitTimeout,
	)
	defer cancel()

	if err := c.client.CommitRecords(
		commitCtx,
		record,
	); err != nil {
		return false, fmt.Errorf(
			"%w: topic=%s partition=%d offset=%d: %w",
			ErrOffsetCommitFailed,
			record.Topic,
			record.Partition,
			record.Offset,
			err,
		)
	}

	success = true

	return true, nil
}

// RejectionHandler returns nil only after the failed record is durably handled.
// Return the original error for failures that must be retried.
type RejectionHandler func(context.Context, *kgo.Record, error) error

func handleRecord(ctx context.Context, record *kgo.Record, handler EventHandler, reject RejectionHandler) error {
	event, err := DecodeJobEvent(record)
	if err == nil {
		if err = handler(ctx, event); err != nil {
			err = fmt.Errorf("%w: event_id=%s job_id=%s: %w",
				ErrEventHandlingFailed, event.EventID, event.JobID, err)
		}
	}
	if err == nil || reject == nil || ctx.Err() != nil {
		return err
	}
	if rejectionErr := reject(ctx, record, err); rejectionErr != nil {
		return fmt.Errorf("handle Kafka record at %s/%d/%d: %w",
			record.Topic, record.Partition, record.Offset, rejectionErr)
	}
	return nil
}
