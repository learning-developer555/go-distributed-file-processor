package kafka

import (
	"context"
	"errors"
	"testing"

	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
)

type mockConsumerProcessor struct {
	processCalls int
	closeCalls   int

	processFn func(
		context.Context,
		EventHandler,
	) (bool, error)
}

func (m *mockConsumerProcessor) ProcessNext(
	ctx context.Context,
	handler EventHandler,
) (bool, error) {
	m.processCalls++

	return m.processFn(ctx, handler)
}

func (m *mockConsumerProcessor) Close() {
	m.closeCalls++
}

func noopEventHandler(
	ctx context.Context,
	event *events.JobEvent,
) error {
	return nil
}

func TestConsumerLoopCanceledBeforeStart(t *testing.T) {
	ctx, cancel := context.WithCancel(
		context.Background(),
	)
	cancel()

	consumer := &mockConsumerProcessor{}

	err := runConsumerLoop(
		ctx,
		consumer,
		noopEventHandler,
	)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if consumer.processCalls != 0 {
		t.Fatal("consumer must not poll after cancellation")
	}

	if consumer.closeCalls != 1 {
		t.Fatal("consumer must be closed")
	}
}

func TestConsumerLoopGracefulShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(
		context.Background(),
	)
	defer cancel()

	consumer := &mockConsumerProcessor{
		processFn: func(
			ctx context.Context,
			handler EventHandler,
		) (bool, error) {
			cancel()

			return false, ctx.Err()
		},
	}

	err := runConsumerLoop(
		ctx,
		consumer,
		noopEventHandler,
	)

	if err != nil {
		t.Fatalf("unexpected shutdown error: %v", err)
	}

	if consumer.processCalls != 1 {
		t.Fatal("expected one processing call")
	}

	if consumer.closeCalls != 1 {
		t.Fatal("consumer must be closed")
	}
}

func TestConsumerLoopProcessingFailure(t *testing.T) {
	expectedErr := errors.New(
		"event processing failed",
	)

	consumer := &mockConsumerProcessor{
		processFn: func(
			ctx context.Context,
			handler EventHandler,
		) (bool, error) {
			return false, expectedErr
		},
	}

	err := runConsumerLoop(
		context.Background(),
		consumer,
		noopEventHandler,
	)

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected processing error, got %v", err)
	}

	if consumer.processCalls != 1 {
		t.Fatal("consumer must stop after failure")
	}

	if consumer.closeCalls != 1 {
		t.Fatal("consumer must be closed")
	}
}

func TestConsumerLoopMultipleEvents(t *testing.T) {
	ctx, cancel := context.WithCancel(
		context.Background(),
	)
	defer cancel()

	processed := 0

	consumer := &mockConsumerProcessor{
		processFn: func(
			ctx context.Context,
			handler EventHandler,
		) (bool, error) {
			processed++

			if processed == 5 {
				cancel()
			}

			return true, nil
		},
	}

	err := runConsumerLoop(
		ctx,
		consumer,
		noopEventHandler,
	)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if processed != 5 {
		t.Fatalf("expected 5 events, got %d", processed)
	}

	if consumer.closeCalls != 1 {
		t.Fatal("consumer must be closed")
	}
}

func TestConsumerLoopInvalidHandler(t *testing.T) {
	consumer := &mockConsumerProcessor{}

	err := runConsumerLoop(
		context.Background(),
		consumer,
		nil,
	)

	if !errors.Is(err, ErrInvalidEventHandler) {
		t.Fatalf("expected invalid handler error, got %v", err)
	}

	if consumer.processCalls != 0 {
		t.Fatal("consumer must not poll")
	}

	if consumer.closeCalls != 1 {
		t.Fatal("consumer must be closed")
	}
}

func TestRunUnavailableConsumer(t *testing.T) {
	consumers := []*Consumer{
		nil,
		{},
	}

	for _, consumer := range consumers {
		err := consumer.Run(
			context.Background(),
			noopEventHandler,
		)

		if !errors.Is(err, ErrConsumerUnavailable) {
			t.Fatalf("expected unavailable consumer error, got %v", err)
		}
	}
}
