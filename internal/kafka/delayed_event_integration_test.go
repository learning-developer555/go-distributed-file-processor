package kafka

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
)

func TestPublishDelayedEvent(t *testing.T) {
	brokers := strings.TrimSpace(
		os.Getenv("TEST_KAFKA_BROKERS"),
	)

	if brokers == "" {
		t.Skip("TEST_KAFKA_BROKERS is not configured")
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
	)
	defer cancel()

	cfg := config.KafkaConfig{
		Brokers:         strings.Split(brokers, ","),
		JobsTopic:       "file-processing.integration-test",
		ClientID:        "delayed-event-test",
		ProducerTimeout: 10 * time.Second,
	}

	producer, err := NewProducer(ctx, cfg)

	if err != nil {
		t.Fatalf("create producer: %v", err)
	}

	defer func() {
		closeCtx, closeCancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer closeCancel()

		if err := producer.Close(closeCtx); err != nil {
			t.Errorf("close producer: %v", err)
		}
	}()

	event := newTestEvent(t)

	// The business event is much older than the delivery timeout.
	event.CreatedAt = time.Now().UTC().Add(-24 * time.Hour)

	originalEventID := event.EventID
	originalCreatedAt := event.CreatedAt

	result, err := producer.Publish(ctx, event)

	if err != nil {
		t.Fatalf("publish delayed event: %v", err)
	}

	if result == nil {
		t.Fatal("expected Kafka acknowledgement")
	}

	if result.EventID != originalEventID {
		t.Fatal("event identity changed")
	}

	if result.Topic != cfg.JobsTopic {
		t.Fatalf("unexpected topic: %s", result.Topic)
	}

	if result.Partition < 0 || result.Offset < 0 {
		t.Fatal("invalid Kafka acknowledgement")
	}

	if !event.CreatedAt.Equal(originalCreatedAt) {
		t.Fatal("original event timestamp changed")
	}

	t.Logf(
		"Delayed event published: event=%s partition=%d offset=%d",
		result.EventID,
		result.Partition,
		result.Offset,
	)
}
