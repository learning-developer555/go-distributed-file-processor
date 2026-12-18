package kafka

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
)

func newDecoderTestRecord(t *testing.T) *kgo.Record {
	t.Helper()

	event := newTestEvent(t)

	record, err := buildRecord(
		"file-processing.integration-test",
		event,
	)

	if err != nil {
		t.Fatalf("build test record: %v", err)
	}

	return record
}

func TestDecodeJobEvent(t *testing.T) {
	event := newTestEvent(t)

	record, err := buildRecord(
		"file-processing.integration-test",
		event,
	)
	if err != nil {
		t.Fatal(err)
	}

	decoded, err := DecodeJobEvent(record)
	if err != nil {
		t.Fatalf("decode event: %v", err)
	}

	if decoded.EventID != event.EventID ||
		decoded.JobID != event.JobID ||
		decoded.EventType != event.EventType ||
		decoded.EventVersion != event.EventVersion ||
		decoded.StoragePath != event.StoragePath ||
		decoded.FileSize != event.FileSize ||
		!decoded.CreatedAt.Equal(event.CreatedAt) {

		t.Fatal("decoded event does not match original")
	}
}

func TestDecodeJobEventInvalidRecords(t *testing.T) {
	tests := []struct {
		name   string
		modify func(*kgo.Record) *kgo.Record
	}{
		{
			name: "nil record",
			modify: func(r *kgo.Record) *kgo.Record {
				return nil
			},
		},
		{
			name: "empty payload",
			modify: func(r *kgo.Record) *kgo.Record {
				r.Value = nil
				return r
			},
		},
		{
			name: "oversized payload",
			modify: func(r *kgo.Record) *kgo.Record {
				r.Value = make(
					[]byte,
					MaxEventPayloadSize+1,
				)
				return r
			},
		},
		{
			name: "malformed JSON",
			modify: func(r *kgo.Record) *kgo.Record {
				r.Value = []byte(`{"event_id":`)
				return r
			},
		},
		{
			name: "null JSON",
			modify: func(r *kgo.Record) *kgo.Record {
				r.Value = []byte("null")
				return r
			},
		},
		{
			name: "missing required event fields",
			modify: func(r *kgo.Record) *kgo.Record {
				r.Value = []byte(`{}`)
				return r
			},
		},
		{
			name: "missing record key",
			modify: func(r *kgo.Record) *kgo.Record {
				r.Key = nil
				return r
			},
		},
		{
			name: "incorrect record key",
			modify: func(r *kgo.Record) *kgo.Record {
				r.Key = []byte(uuid.NewString())
				return r
			},
		},
		{
			name: "missing headers",
			modify: func(r *kgo.Record) *kgo.Record {
				r.Headers = nil
				return r
			},
		},
		{
			name: "incorrect event ID header",
			modify: func(r *kgo.Record) *kgo.Record {
				for i := range r.Headers {
					if r.Headers[i].Key == "event_id" {
						r.Headers[i].Value = []byte(
							uuid.NewString(),
						)
					}
				}
				return r
			},
		},
		{
			name: "duplicate required header",
			modify: func(r *kgo.Record) *kgo.Record {
				r.Headers = append(
					r.Headers,
					r.Headers[0],
				)
				return r
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			record := newDecoderTestRecord(t)
			record = tt.modify(record)

			event, err := DecodeJobEvent(record)

			if !errors.Is(err, ErrInvalidKafkaRecord) {
				t.Fatalf(
					"expected invalid record error, got %v",
					err,
				)
			}

			if event != nil {
				t.Fatal("expected nil event")
			}
		})
	}
}

func TestDecodeJobEventUnsupportedVersion(t *testing.T) {
	record := newDecoderTestRecord(t)

	var event events.JobEvent

	if err := json.Unmarshal(
		record.Value,
		&event,
	); err != nil {
		t.Fatal(err)
	}

	event.EventVersion = 999

	payload, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}

	record.Value = payload

	decoded, err := DecodeJobEvent(record)

	if !errors.Is(err, ErrInvalidKafkaRecord) {
		t.Fatalf("expected invalid record error, got %v", err)
	}

	if !errors.Is(err, events.ErrInvalidEvent) {
		t.Fatalf("expected invalid event error, got %v", err)
	}

	if decoded != nil {
		t.Fatal("expected nil event")
	}
}

func TestDecodeJobEventAllowsAdditionalHeaders(t *testing.T) {
	record := newDecoderTestRecord(t)

	record.Headers = append(
		record.Headers,
		kgo.RecordHeader{
			Key:   "correlation_id",
			Value: []byte(uuid.NewString()),
		},
	)

	event, err := DecodeJobEvent(record)

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if event == nil {
		t.Fatal("expected decoded event")
	}
}
