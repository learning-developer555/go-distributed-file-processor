package kafka

import (
	"context"
	"errors"
	"fmt"
)

// consumerProcessor defines the operations required
// by the continuous consumer loop.
type consumerProcessor interface {
	ProcessNext(
		ctx context.Context,
		handler EventHandler,
	) (bool, error)

	Close()
}

// Run continuously consumes and handles Kafka events
// until cancellation or a processing failure.
//
// Run owns the consumer lifecycle. It must not be
// called concurrently with Poll or ProcessNext.
func (c *Consumer) Run(
	ctx context.Context,
	handler EventHandler,
) error {
	if c == nil || c.client == nil {
		return ErrConsumerUnavailable
	}

	return runConsumerLoop(ctx, c, handler)
}

// runConsumerLoop separates lifecycle management
// from the Kafka client for unit testing.
func runConsumerLoop(
	ctx context.Context,
	consumer consumerProcessor,
	handler EventHandler,
) error {
	defer consumer.Close()

	if handler == nil {
		return ErrInvalidEventHandler
	}

	for {
		// Stop before polling another record.
		if ctx.Err() != nil {
			return nil
		}

		_, err := consumer.ProcessNext(
			ctx,
			handler,
		)

		if err != nil {
			// Cancellation during shutdown is expected.
			if ctx.Err() != nil &&
				errors.Is(err, ctx.Err()) {
				return nil
			}

			// Stop on processing or commit failure.
			return fmt.Errorf(
				"consumer loop stopped: %w",
				err,
			)
		}
	}
}
