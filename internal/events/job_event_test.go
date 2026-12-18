package events

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestNewFileUploadedEvent(t *testing.T) {
	jobID := uuid.New()
	storagePath := "uploads/" + jobID.String() + ".zip"
	fileSize := int64(1024)

	before := time.Now().UTC()

	event, err := NewFileUploadedEvent(
		jobID,
		storagePath,
		fileSize,
	)

	after := time.Now().UTC()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if event.EventID == uuid.Nil {
		t.Fatal("expected non-empty event ID")
	}

	if event.JobID != jobID {
		t.Fatalf("unexpected job ID: %v", event.JobID)
	}

	if event.EventType != EventFileUploaded {
		t.Fatalf("unexpected event type: %v", event.EventType)
	}

	if event.EventVersion != JobEventVersion {
		t.Fatalf("unexpected event version: %d", event.EventVersion)
	}

	if event.StoragePath != storagePath {
		t.Fatalf("unexpected storage path: %s", event.StoragePath)
	}

	if event.FileSize != fileSize {
		t.Fatalf("unexpected file size: %d", event.FileSize)
	}

	if event.CreatedAt.Before(before) ||
		event.CreatedAt.After(after) {
		t.Fatal("unexpected creation timestamp")
	}

	if event.CreatedAt.Location() != time.UTC {
		t.Fatal("expected UTC timestamp")
	}

	if event.Key() != jobID.String() {
		t.Fatalf("unexpected Kafka key: %s", event.Key())
	}
}

func TestJobEventValidate(t *testing.T) {
	tests := []struct {
		name   string
		modify func(*JobEvent)
	}{
		{
			name: "missing event ID",
			modify: func(e *JobEvent) {
				e.EventID = uuid.Nil
			},
		},
		{
			name: "unsupported event type",
			modify: func(e *JobEvent) {
				e.EventType = "unknown.event"
			},
		},
		{
			name: "unsupported event version",
			modify: func(e *JobEvent) {
				e.EventVersion = 99
			},
		},
		{
			name: "missing job ID",
			modify: func(e *JobEvent) {
				e.JobID = uuid.Nil
			},
		},
		{
			name: "empty storage path",
			modify: func(e *JobEvent) {
				e.StoragePath = ""
			},
		},
		{
			name: "whitespace storage path",
			modify: func(e *JobEvent) {
				e.StoragePath = "   "
			},
		},
		{
			name: "null character in storage path",
			modify: func(e *JobEvent) {
				e.StoragePath = "uploads/\x00file.zip"
			},
		},
		{
			name: "zero file size",
			modify: func(e *JobEvent) {
				e.FileSize = 0
			},
		},
		{
			name: "negative file size",
			modify: func(e *JobEvent) {
				e.FileSize = -100
			},
		},
		{
			name: "missing timestamp",
			modify: func(e *JobEvent) {
				e.CreatedAt = time.Time{}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event, err := NewFileUploadedEvent(
				uuid.New(),
				"uploads/test.zip",
				1024,
			)

			if err != nil {
				t.Fatalf("failed to create event: %v", err)
			}

			tt.modify(event)

			err = event.Validate()

			if !errors.Is(err, ErrInvalidEvent) {
				t.Fatalf(
					"expected ErrInvalidEvent, got %v",
					err,
				)
			}
		})
	}
}

func TestNilJobEvent(t *testing.T) {
	var event *JobEvent

	err := event.Validate()

	if !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("expected ErrInvalidEvent, got %v", err)
	}
}

func TestNewFileUploadedEventInvalidInput(t *testing.T) {
	event, err := NewFileUploadedEvent(
		uuid.Nil,
		"uploads/test.zip",
		1024,
	)

	if !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("expected ErrInvalidEvent, got %v", err)
	}

	if event != nil {
		t.Fatal("expected nil event")
	}
}

func TestJobEventJSONRoundTrip(t *testing.T) {
	original, err := NewFileUploadedEvent(
		uuid.New(),
		"uploads/test.zip",
		4096,
	)

	if err != nil {
		t.Fatalf("failed to create event: %v", err)
	}

	data, err := json.Marshal(original)

	if err != nil {
		t.Fatalf("failed to marshal event: %v", err)
	}

	var decoded JobEvent

	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("failed to unmarshal event: %v", err)
	}

	if err := decoded.Validate(); err != nil {
		t.Fatalf("decoded event is invalid: %v", err)
	}

	if decoded.EventID != original.EventID ||
		decoded.EventType != original.EventType ||
		decoded.EventVersion != original.EventVersion ||
		decoded.JobID != original.JobID ||
		decoded.StoragePath != original.StoragePath ||
		decoded.FileSize != original.FileSize ||
		!decoded.CreatedAt.Equal(original.CreatedAt) {
		t.Fatal("decoded event does not match original")
	}
}

func TestJobEventIdentity(t *testing.T) {
	jobID := uuid.New()

	first, err := NewFileUploadedEvent(
		jobID,
		"uploads/test.zip",
		1024,
	)

	if err != nil {
		t.Fatal(err)
	}

	second, err := NewFileUploadedEvent(
		jobID,
		"uploads/test.zip",
		1024,
	)

	if err != nil {
		t.Fatal(err)
	}

	if first.EventID == second.EventID {
		t.Fatal("expected distinct event IDs")
	}

	if first.Key() != second.Key() {
		t.Fatal("expected identical Kafka keys")
	}
}
