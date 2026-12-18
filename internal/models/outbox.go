package models

import (
	"encoding/json"
	"fmt"

	"github.com/google/uuid"

	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
)

// OutboxEvent is a claimed immutable message and its publication lease.
type OutboxEvent struct {
	EventID      uuid.UUID
	JobID        uuid.UUID
	EventType    string
	EventVersion int
	Topic        string
	PartitionKey string
	Payload      []byte
	AttemptCount int
	LeaseToken   uuid.UUID
}

// Decode checks that the persisted payload matches its routing metadata.
func (o OutboxEvent) Decode() (*events.JobEvent, error) {
	var event events.JobEvent
	if err := json.Unmarshal(o.Payload, &event); err != nil {
		return nil, fmt.Errorf("decode outbox payload: %w", err)
	}
	if err := event.Validate(); err != nil {
		return nil, err
	}
	if event.EventID != o.EventID || event.JobID != o.JobID ||
		string(event.EventType) != o.EventType ||
		event.EventVersion != o.EventVersion || event.Key() != o.PartitionKey {
		return nil, fmt.Errorf("outbox payload does not match envelope: %s", o.EventID)
	}
	return &event, nil
}
