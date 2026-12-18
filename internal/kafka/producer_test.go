package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
)

func newTestEvent(t *testing.T) *events.JobEvent {
	t.Helper()

	jobID := uuid.New()

	event, err := events.NewFileUploadedEvent(
		jobID,
		"uploads/"+jobID.String()+".zip",
		4096,
	)

	if err != nil {
		t.Fatalf("create test event: %v", err)
	}

	return event
}

func TestBuildRecord(t *testing.T) {
	event := newTestEvent(t)

	// Simulate a durable event created before a broker outage.
	event.CreatedAt = time.Now().UTC().Add(-24 * time.Hour)
	originalCreatedAt := event.CreatedAt

	before := time.Now().UTC()

	record, err := buildRecord(
		"file-processing.sandbox",
		event,
	)

	after := time.Now().UTC()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if record.Topic != "file-processing.sandbox" {
		t.Fatalf("unexpected topic: %s", record.Topic)
	}

	if string(record.Key) != event.JobID.String() {
		t.Fatalf("unexpected key: %s", record.Key)
	}

	// Kafka record timestamp must reflect the publication attempt.
	if record.Timestamp.Before(before) ||
		record.Timestamp.After(after) {
		t.Fatalf(
			"unexpected publication timestamp: %v",
			record.Timestamp,
		)
	}

	// Original business event must not be modified.
	if !event.CreatedAt.Equal(originalCreatedAt) {
		t.Fatal("original event timestamp was modified")
	}

	var decoded events.JobEvent

	if err := json.Unmarshal(
		record.Value,
		&decoded,
	); err != nil {
		t.Fatalf("decode record value: %v", err)
	}

	if err := decoded.Validate(); err != nil {
		t.Fatalf("invalid decoded event: %v", err)
	}

	if decoded.EventID != event.EventID ||
		decoded.JobID != event.JobID ||
		decoded.EventType != event.EventType ||
		decoded.EventVersion != event.EventVersion ||
		decoded.StoragePath != event.StoragePath ||
		decoded.FileSize != event.FileSize ||
		!decoded.CreatedAt.Equal(originalCreatedAt) {

		t.Fatal("record payload does not match original event")
	}
}

func TestBuildRecordHeaders(t *testing.T) {
	event := newTestEvent(t)

	record, err := buildRecord(
		"file-processing.sandbox",
		event,
	)

	if err != nil {
		t.Fatal(err)
	}

	expected := map[string]string{
		"event_id":      event.EventID.String(),
		"event_type":    string(event.EventType),
		"event_version": "1",
		"content_type":  "application/json",
	}

	if len(record.Headers) != len(expected) {
		t.Fatalf(
			"expected %d headers, got %d",
			len(expected),
			len(record.Headers),
		)
	}

	for _, header := range record.Headers {
		value, exists := expected[header.Key]

		if !exists {
			t.Fatalf(
				"unexpected header: %s",
				header.Key,
			)
		}

		if string(header.Value) != value {
			t.Fatalf(
				"header %s: expected %q, got %q",
				header.Key,
				value,
				string(header.Value),
			)
		}

		delete(expected, header.Key)
	}

	if len(expected) != 0 {
		t.Fatalf("missing headers: %v", expected)
	}
}

func TestBuildRecordInvalidEvent(t *testing.T) {
	event := newTestEvent(t)
	event.JobID = uuid.Nil

	record, err := buildRecord(
		"file-processing.sandbox",
		event,
	)

	if !errors.Is(err, events.ErrInvalidEvent) {
		t.Fatalf(
			"expected ErrInvalidEvent, got %v",
			err,
		)
	}

	if record != nil {
		t.Fatal("expected nil record")
	}
}

func TestBuildRecordNilEvent(t *testing.T) {
	record, err := buildRecord(
		"file-processing.sandbox",
		nil,
	)

	if !errors.Is(err, events.ErrInvalidEvent) {
		t.Fatalf(
			"expected ErrInvalidEvent, got %v",
			err,
		)
	}

	if record != nil {
		t.Fatal("expected nil record")
	}
}

func TestBuildRecordPreservesEventIdentity(t *testing.T) {
	event := newTestEvent(t)

	first, err := buildRecord(
		"file-processing.sandbox",
		event,
	)

	if err != nil {
		t.Fatal(err)
	}

	second, err := buildRecord(
		"file-processing.sandbox",
		event,
	)

	if err != nil {
		t.Fatal(err)
	}

	if string(first.Key) != string(second.Key) {
		t.Fatal("expected identical record keys")
	}

	if string(first.Value) != string(second.Value) {
		t.Fatal("expected identical event payloads")
	}
}

func TestNewProducerInvalidConfig(t *testing.T) {
	cfg := config.KafkaConfig{
		Brokers:         nil,
		JobsTopic:       "file-processing.jobs",
		ClientID:        "test-producer",
		ProducerTimeout: time.Second,
	}

	producer, err := NewProducer(
		context.Background(),
		cfg,
	)

	if !errors.Is(err, config.ErrInvalidKafkaConfig) {
		t.Fatalf(
			"expected ErrInvalidKafkaConfig, got %v",
			err,
		)
	}

	if producer != nil {
		t.Fatal("expected nil producer")
	}
}

func TestPublishUnavailableProducer(t *testing.T) {
	tests := []struct {
		name     string
		producer *Producer
	}{
		{
			name:     "nil producer",
			producer: nil,
		},
		{
			name:     "uninitialized producer",
			producer: &Producer{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := tt.producer.Publish(
				context.Background(),
				newTestEvent(t),
			)

			if !errors.Is(err, ErrProducerUnavailable) {
				t.Fatalf(
					"expected ErrProducerUnavailable, got %v",
					err,
				)
			}

			if result != nil {
				t.Fatal("expected nil publish result")
			}
		})
	}
}

func TestPingUnavailableProducer(t *testing.T) {
	var producer *Producer

	err := producer.Ping(context.Background())

	if !errors.Is(err, ErrProducerUnavailable) {
		t.Fatalf(
			"expected ErrProducerUnavailable, got %v",
			err,
		)
	}
}

func TestCloseUnavailableProducer(t *testing.T) {
	var producer *Producer

	if err := producer.Close(
		context.Background(),
	); err != nil {
		t.Fatalf("unexpected close error: %v", err)
	}
}
