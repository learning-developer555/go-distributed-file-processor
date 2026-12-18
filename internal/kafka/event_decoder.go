package kafka

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
)

var ErrInvalidKafkaRecord = errors.New(
	"invalid Kafka record",
)

const MaxEventPayloadSize = 64 * 1024

// DecodeJobEvent converts a Kafka record into a
// validated application-level job event.
func DecodeJobEvent(
	record *kgo.Record,
) (*events.JobEvent, error) {
	if record == nil {
		return nil, fmt.Errorf(
			"%w: record is nil",
			ErrInvalidKafkaRecord,
		)
	}

	if len(record.Value) == 0 {
		return nil, fmt.Errorf(
			"%w: empty event payload",
			ErrInvalidKafkaRecord,
		)
	}

	if len(record.Value) > MaxEventPayloadSize {
		return nil, fmt.Errorf(
			"%w: event payload exceeds maximum size",
			ErrInvalidKafkaRecord,
		)
	}

	var event events.JobEvent

	if err := json.Unmarshal(
		record.Value,
		&event,
	); err != nil {
		return nil, fmt.Errorf(
			"%w: decode event payload: %w",
			ErrInvalidKafkaRecord,
			err,
		)
	}

	if err := event.Validate(); err != nil {
		return nil, fmt.Errorf(
			"%w: event validation failed: %w",
			ErrInvalidKafkaRecord,
			err,
		)
	}

	if string(record.Key) != event.Key() {
		return nil, fmt.Errorf(
			"%w: record key does not match job ID",
			ErrInvalidKafkaRecord,
		)
	}

	expectedHeaders := map[string]string{
		"event_id":      event.EventID.String(),
		"event_type":    string(event.EventType),
		"event_version": fmt.Sprint(event.EventVersion),
		"content_type":  "application/json",
	}

	seen := make(map[string]bool)

	for _, header := range record.Headers {
		expected, required := expectedHeaders[header.Key]

		if !required {
			continue
		}

		if seen[header.Key] {
			return nil, fmt.Errorf(
				"%w: duplicate header %q",
				ErrInvalidKafkaRecord,
				header.Key,
			)
		}

		if string(header.Value) != expected {
			return nil, fmt.Errorf(
				"%w: header %q does not match event",
				ErrInvalidKafkaRecord,
				header.Key,
			)
		}

		seen[header.Key] = true
	}

	for key := range expectedHeaders {
		if !seen[key] {
			return nil, fmt.Errorf(
				"%w: missing required header %q",
				ErrInvalidKafkaRecord,
				key,
			)
		}
	}

	return &event, nil
}
