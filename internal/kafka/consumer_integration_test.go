package kafka

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
)

const consumerTestTopic = "file-processing.consumer-test"

func consumerIntegrationConfigs(
	t *testing.T,
) (config.KafkaConfig, config.KafkaConsumerConfig) {
	t.Helper()

	rawBrokers := os.Getenv("TEST_KAFKA_BROKERS")

	if strings.TrimSpace(rawBrokers) == "" {
		t.Skip("TEST_KAFKA_BROKERS is not configured")
	}

	brokers := strings.Split(rawBrokers, ",")

	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}

	producerConfig := config.KafkaConfig{
		Brokers:         brokers,
		JobsTopic:       consumerTestTopic,
		ClientID:        "consumer-test-producer",
		ProducerTimeout: 10 * time.Second,
	}

	consumerConfig := config.KafkaConsumerConfig{
		Brokers:           brokers,
		Topic:             consumerTestTopic,
		GroupID:           "consumer-test-" + uuid.NewString(),
		ClientID:          "integration-consumer",
		SessionTimeout:    30 * time.Second,
		HeartbeatInterval: 3 * time.Second,
		RebalanceTimeout:  60 * time.Second,
	}

	return producerConfig, consumerConfig
}

// consumeUntilEvent processes records until the target
// event is received.
//
// Historical test records are acknowledged only within
// the isolated integration-test consumer group.
func consumeUntilEvent(
	ctx context.Context,
	consumer *Consumer,
	eventID uuid.UUID,
	handler EventHandler,
) error {
	found := false

	for !found {
		if err := ctx.Err(); err != nil {
			return err
		}

		_, err := consumer.ProcessNext(
			ctx,
			func(
				ctx context.Context,
				event *events.JobEvent,
			) error {
				if event.EventID != eventID {
					return nil
				}

				found = true

				return handler(ctx, event)
			},
		)

		if err != nil {
			return err
		}
	}

	return nil
}

func TestConsumerIntegrationCommitAndRestart(t *testing.T) {
	producerCfg, consumerCfg :=
		consumerIntegrationConfigs(t)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		90*time.Second,
	)
	defer cancel()

	producer, err := NewProducer(ctx, producerCfg)
	if err != nil {
		t.Fatalf("create producer: %v", err)
	}

	defer func() {
		closeCtx, closeCancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer closeCancel()

		producer.Close(closeCtx)
	}()

	firstEvent := newTestEvent(t)

	firstAck, err := producer.Publish(ctx, firstEvent)
	if err != nil {
		t.Fatalf("publish first event: %v", err)
	}

	consumer, err := NewConsumer(ctx, consumerCfg)
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	defer consumer.Close()

	err = consumeUntilEvent(
		ctx,
		consumer,
		firstEvent.EventID,
		func(
			ctx context.Context,
			event *events.JobEvent,
		) error {
			if event.JobID != firstEvent.JobID ||
				event.StoragePath != firstEvent.StoragePath ||
				event.FileSize != firstEvent.FileSize ||
				!event.CreatedAt.Equal(firstEvent.CreatedAt) {
				return errors.New("event payload mismatch")
			}

			return nil
		},
	)

	if err != nil {
		t.Fatalf("consume first event: %v", err)
	}

	consumer.Close()

	t.Logf(
		"first event committed: partition=%d offset=%d",
		firstAck.Partition,
		firstAck.Offset,
	)

	secondEvent := newTestEvent(t)

	secondAck, err := producer.Publish(ctx, secondEvent)
	if err != nil {
		t.Fatalf("publish second event: %v", err)
	}

	// Restart using exactly the same consumer group.
	restarted, err := NewConsumer(ctx, consumerCfg)
	if err != nil {
		t.Fatalf("restart consumer: %v", err)
	}
	defer restarted.Close()

	// The very next record must be the second event.
	record, err := restarted.Poll(ctx)
	if err != nil {
		t.Fatalf("poll after restart: %v", err)
	}
	if record == nil {
		t.Fatal("expected a Kafka record")
	}

	if record.Partition != secondAck.Partition ||
		record.Offset != secondAck.Offset {
		t.Fatalf(
			"unexpected record after restart: partition=%d offset=%d",
			record.Partition,
			record.Offset,
		)
	}

	decoded, err := DecodeJobEvent(record)
	if err != nil {
		t.Fatal(err)
	}

	if decoded.EventID != secondEvent.EventID {
		t.Fatal("consumer did not resume at expected event")
	}

	restarted.AllowRebalance()

	t.Logf(
		"restart resumed correctly: partition=%d offset=%d",
		record.Partition,
		record.Offset,
	)
}

func TestConsumerIntegrationFailedEventRedelivery(t *testing.T) {
	producerCfg, consumerCfg :=
		consumerIntegrationConfigs(t)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		90*time.Second,
	)
	defer cancel()

	producer, err := NewProducer(ctx, producerCfg)
	if err != nil {
		t.Fatal(err)
	}

	defer func() {
		closeCtx, closeCancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer closeCancel()

		producer.Close(closeCtx)
	}()

	event := newTestEvent(t)

	ack, err := producer.Publish(ctx, event)
	if err != nil {
		t.Fatal(err)
	}

	consumer, err := NewConsumer(ctx, consumerCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	expectedErr := errors.New(
		"simulated application failure",
	)

	err = consumeUntilEvent(
		ctx,
		consumer,
		event.EventID,
		func(
			ctx context.Context,
			event *events.JobEvent,
		) error {
			return expectedErr
		},
	)

	if !errors.Is(err, ErrEventHandlingFailed) {
		t.Fatalf("expected handling failure, got %v", err)
	}

	if !errors.Is(err, expectedErr) {
		t.Fatalf("expected simulated failure, got %v", err)
	}

	consumer.Close()

	t.Logf(
		"event handling failed without commit: offset=%d",
		ack.Offset,
	)

	restarted, err := NewConsumer(ctx, consumerCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()

	processed, err := restarted.ProcessNext(
		ctx,
		func(
			ctx context.Context,
			received *events.JobEvent,
		) error {
			if received.EventID != event.EventID {
				return errors.New(
					"failed event was not redelivered",
				)
			}

			if received.JobID != event.JobID {
				return errors.New("job identity mismatch")
			}

			return nil
		},
	)

	if err != nil {
		t.Fatalf("redelivery failed: %v", err)
	}

	if !processed {
		t.Fatal("expected successfully processed event")
	}

	t.Logf(
		"failed event redelivered and committed: event_id=%s",
		event.EventID,
	)
}

func TestConsumerIntegrationGracefulShutdown(t *testing.T) {
	_, consumerCfg := consumerIntegrationConfigs(t)

	connectCtx, connectCancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer connectCancel()

	consumer, err := NewConsumer(
		connectCtx,
		consumerCfg,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()

	ctx, cancel := context.WithCancel(
		context.Background(),
	)
	defer cancel()

	done := make(chan error, 1)

	go func() {
		done <- consumer.Run(
			ctx,
			func(
				ctx context.Context,
				event *events.JobEvent,
			) error {
				return nil
			},
		)
	}()

	time.Sleep(2 * time.Second)

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("shutdown failed: %v", err)
		}

		t.Log("consumer shut down gracefully")

	case <-time.After(15 * time.Second):
		t.Fatal("consumer did not shut down within 15 seconds")
	}
}
