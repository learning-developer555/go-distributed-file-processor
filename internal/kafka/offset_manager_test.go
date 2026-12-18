package kafka

import (
	"context"
	"errors"
	"testing"

	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
)

func TestProcessNextUnavailableConsumer(t *testing.T) {
	consumers := []*Consumer{
		nil,
		{},
	}

	handler := func(
		ctx context.Context,
		event *events.JobEvent,
	) error {
		t.Fatal("handler must not be called")
		return nil
	}

	for _, consumer := range consumers {
		processed, err := consumer.ProcessNext(
			context.Background(),
			handler,
		)

		if !errors.Is(err, ErrConsumerUnavailable) {
			t.Fatalf(
				"expected ErrConsumerUnavailable, got %v",
				err,
			)
		}

		if processed {
			t.Fatal("expected processed=false")
		}
	}
}
