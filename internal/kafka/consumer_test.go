package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
)

func TestNewConsumerInvalidConfig(t *testing.T) {
	cfg := config.KafkaConsumerConfig{
		Brokers:           nil,
		Topic:             "file-processing.jobs",
		GroupID:           "test-workers",
		ClientID:          "test-consumer",
		SessionTimeout:    30 * time.Second,
		HeartbeatInterval: 3 * time.Second,
		RebalanceTimeout:  60 * time.Second,
	}

	consumer, err := NewConsumer(
		context.Background(),
		cfg,
	)

	if !errors.Is(err, config.ErrInvalidKafkaConfig) {
		t.Fatalf(
			"expected invalid configuration error, got %v",
			err,
		)
	}

	if consumer != nil {
		t.Fatal("expected nil consumer")
	}
}

func TestPollUnavailableConsumer(t *testing.T) {
	consumers := []*Consumer{
		nil,
		{},
	}

	for _, consumer := range consumers {
		record, err := consumer.Poll(
			context.Background(),
		)

		if !errors.Is(err, ErrConsumerUnavailable) {
			t.Fatalf(
				"expected ErrConsumerUnavailable, got %v",
				err,
			)
		}

		if record != nil {
			t.Fatal("expected nil record")
		}
	}
}

func TestPingUnavailableConsumer(t *testing.T) {
	consumers := []*Consumer{
		nil,
		{},
	}

	for _, consumer := range consumers {
		err := consumer.Ping(
			context.Background(),
		)

		if !errors.Is(err, ErrConsumerUnavailable) {
			t.Fatalf(
				"expected ErrConsumerUnavailable, got %v",
				err,
			)
		}
	}
}

func TestConsumerMetadata(t *testing.T) {
	consumer := &Consumer{
		topic: "file-processing.jobs",
		group: "fileprocessor-workers",
	}

	if consumer.Topic() != "file-processing.jobs" {
		t.Fatal("unexpected consumer topic")
	}

	if consumer.Group() != "fileprocessor-workers" {
		t.Fatal("unexpected consumer group")
	}
}

func TestNilConsumerMetadata(t *testing.T) {
	var consumer *Consumer

	if consumer.Topic() != "" {
		t.Fatal("expected empty topic")
	}

	if consumer.Group() != "" {
		t.Fatal("expected empty group")
	}
}

func TestCloseUnavailableConsumer(t *testing.T) {
	var consumer *Consumer

	consumer.Close()
	consumer.AllowRebalance()

	empty := &Consumer{}

	empty.Close()
	empty.AllowRebalance()
}
