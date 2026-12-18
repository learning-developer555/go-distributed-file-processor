package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
)

const integrationTopic = "file-processing.integration-test"

func integrationKafkaConfig(t *testing.T) config.KafkaConfig {
	t.Helper()

	rawBrokers := strings.TrimSpace(
		os.Getenv("TEST_KAFKA_BROKERS"),
	)

	if rawBrokers == "" {
		t.Skip("TEST_KAFKA_BROKERS is not configured")
	}

	brokers := strings.Split(rawBrokers, ",")

	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}

	return config.KafkaConfig{
		Brokers:         brokers,
		JobsTopic:       integrationTopic,
		ClientID:        "fileprocessor-integration-test",
		ProducerTimeout: 10 * time.Second,
	}
}

func newIntegrationProducer(t *testing.T) *Producer {
	t.Helper()

	cfg := integrationKafkaConfig(t)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		15*time.Second,
	)
	defer cancel()

	producer, err := NewProducer(ctx, cfg)

	if err != nil {
		t.Fatalf("initialize producer: %v", err)
	}

	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(
			context.Background(),
			15*time.Second,
		)
		defer cancel()

		if err := producer.Close(closeCtx); err != nil {
			t.Errorf("close producer: %v", err)
		}
	})

	return producer
}

// TestKafkaProducerIntegration verifies real broker
// communication and acknowledged event publication.
func TestKafkaProducerIntegration(t *testing.T) {
	producer := newIntegrationProducer(t)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		20*time.Second,
	)
	defer cancel()

	if err := producer.Ping(ctx); err != nil {
		t.Fatalf("ping broker: %v", err)
	}

	event := newTestEvent(t)

	result, err := producer.Publish(ctx, event)

	if err != nil {
		t.Fatalf("publish event: %v", err)
	}

	if result == nil {
		t.Fatal("expected publication result")
	}

	if result.EventID != event.EventID {
		t.Fatal("unexpected event ID")
	}

	if result.Topic != integrationTopic {
		t.Fatalf("unexpected topic: %s", result.Topic)
	}

	if result.Partition < 0 || result.Partition >= 3 {
		t.Fatalf(
			"unexpected partition: %d",
			result.Partition,
		)
	}

	if result.Offset < 0 {
		t.Fatalf("invalid offset: %d", result.Offset)
	}

	if result.Timestamp.IsZero() {
		t.Fatal("expected record timestamp")
	}

	t.Logf(
		"Event acknowledged: event_id=%s partition=%d offset=%d",
		result.EventID,
		result.Partition,
		result.Offset,
	)
}

// TestKafkaDuplicatePublication verifies that separate
// application publications preserve the event identity
// but receive distinct Kafka offsets.
func TestKafkaDuplicatePublication(t *testing.T) {
	producer := newIntegrationProducer(t)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
	)
	defer cancel()

	event := newTestEvent(t)

	var previous *PublishResult

	for i := 0; i < 3; i++ {
		result, err := producer.Publish(ctx, event)

		if err != nil {
			t.Fatalf("publish record %d: %v", i, err)
		}

		if result.EventID != event.EventID {
			t.Fatal("event identity changed")
		}

		if previous != nil {
			if result.Partition != previous.Partition {
				t.Fatal("same key routed to another partition")
			}

			if result.Offset <= previous.Offset {
				t.Fatal("expected increasing offsets")
			}
		}

		t.Logf(
			"Duplicate publication %d: event_id=%s partition=%d offset=%d",
			i+1,
			result.EventID,
			result.Partition,
			result.Offset,
		)

		previous = result
	}
}

// TestKafkaEventRoundTrip publishes an event and
// independently reads it from the acknowledged offset.
func TestKafkaEventRoundTrip(t *testing.T) {
	cfg := integrationKafkaConfig(t)
	producer := newIntegrationProducer(t)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
	)
	defer cancel()

	event := newTestEvent(t)

	result, err := producer.Publish(ctx, event)

	if err != nil {
		t.Fatalf("publish event: %v", err)
	}

	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID("fileprocessor-verification-consumer"),

		kgo.ConsumePartitions(
			map[string]map[int32]kgo.Offset{
				result.Topic: {
					result.Partition: kgo.NewOffset().
						At(result.Offset),
				},
			},
		),
	)

	if err != nil {
		t.Fatalf("initialize consumer: %v", err)
	}

	defer consumer.Close()

	for {
		fetches := consumer.PollFetches(ctx)

		if err := ctx.Err(); err != nil {
			t.Fatalf("wait for published event: %v", err)
		}

		for _, fetchErr := range fetches.Errors() {
			t.Fatalf("consume record: %v", fetchErr.Err)
		}

		for _, record := range fetches.Records() {
			if record.Topic != result.Topic ||
				record.Partition != result.Partition ||
				record.Offset != result.Offset {
				continue
			}

			if string(record.Key) != event.Key() {
				t.Fatal("unexpected record key")
			}

			var decoded events.JobEvent

			if err := json.Unmarshal(
				record.Value,
				&decoded,
			); err != nil {
				t.Fatalf("decode event: %v", err)
			}

			if err := decoded.Validate(); err != nil {
				t.Fatalf("validate event: %v", err)
			}

			if decoded.EventID != event.EventID ||
				decoded.JobID != event.JobID ||
				decoded.EventType != event.EventType ||
				decoded.EventVersion != event.EventVersion ||
				decoded.StoragePath != event.StoragePath ||
				decoded.FileSize != event.FileSize ||
				!decoded.CreatedAt.Equal(event.CreatedAt) {

				t.Fatal("consumed event does not match published event")
			}

			expectedHeaders := map[string]string{
				"event_id":      event.EventID.String(),
				"event_type":    string(event.EventType),
				"event_version": "1",
				"content_type":  "application/json",
			}

			if len(record.Headers) != len(expectedHeaders) {
				t.Fatal("unexpected header count")
			}

			for _, header := range record.Headers {
				expected, exists := expectedHeaders[header.Key]

				if !exists ||
					string(header.Value) != expected {

					t.Fatalf(
						"unexpected header: %s",
						header.Key,
					)
				}

				delete(expectedHeaders, header.Key)
			}

			if len(expectedHeaders) != 0 {
				t.Fatal("missing expected headers")
			}

			t.Logf(
				"Round-trip verified: event_id=%s partition=%d offset=%d",
				decoded.EventID,
				record.Partition,
				record.Offset,
			)

			return
		}
	}
}

// TestKafkaRejectsInvalidEvent verifies validation
// when the producer has a real broker connection.
func TestKafkaRejectsInvalidEvent(t *testing.T) {
	producer := newIntegrationProducer(t)

	event := newTestEvent(t)
	event.FileSize = -1

	result, err := producer.Publish(
		context.Background(),
		event,
	)

	if !errors.Is(err, events.ErrInvalidEvent) {
		t.Fatalf("expected ErrInvalidEvent, got %v", err)
	}

	if result != nil {
		t.Fatal("expected nil publication result")
	}
}
