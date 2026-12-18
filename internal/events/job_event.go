package events

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

type EventType string

const (
	EventFileUploaded EventType = "file.uploaded"

	JobEventVersion = 1
)

var ErrInvalidEvent = errors.New("invalid job event")

// JobEvent represents an immutable event associated
// with a file-processing job.
type JobEvent struct {
	EventID      uuid.UUID `json:"event_id"`
	EventType    EventType `json:"event_type"`
	EventVersion int       `json:"event_version"`
	JobID        uuid.UUID `json:"job_id"`
	StoragePath  string    `json:"storage_path"`
	FileSize     int64     `json:"file_size"`
	CreatedAt    time.Time `json:"created_at"`
}

// NewFileUploadedEvent creates a versioned event
// representing a successfully uploaded file.
func NewFileUploadedEvent(
	jobID uuid.UUID,
	storagePath string,
	fileSize int64,
) (*JobEvent, error) {

	event := &JobEvent{
		EventID:      uuid.New(),
		EventType:    EventFileUploaded,
		EventVersion: JobEventVersion,
		JobID:        jobID,
		StoragePath:  storagePath,
		FileSize:     fileSize,
		CreatedAt:    time.Now().UTC(),
	}

	if err := event.Validate(); err != nil {
		return nil, err
	}

	return event, nil
}

// Validate ensures that the event satisfies
// the supported event contract.
func (e *JobEvent) Validate() error {
	if e == nil {
		return fmt.Errorf(
			"%w: event is nil",
			ErrInvalidEvent,
		)
	}

	if e.EventID == uuid.Nil {
		return fmt.Errorf(
			"%w: event ID is required",
			ErrInvalidEvent,
		)
	}

	if e.EventType != EventFileUploaded {
		return fmt.Errorf(
			"%w: unsupported event type %q",
			ErrInvalidEvent,
			e.EventType,
		)
	}

	if e.EventVersion != JobEventVersion {
		return fmt.Errorf(
			"%w: unsupported event version %d",
			ErrInvalidEvent,
			e.EventVersion,
		)
	}

	if e.JobID == uuid.Nil {
		return fmt.Errorf(
			"%w: job ID is required",
			ErrInvalidEvent,
		)
	}

	if strings.TrimSpace(e.StoragePath) == "" {
		return fmt.Errorf(
			"%w: storage path is required",
			ErrInvalidEvent,
		)
	}

	if strings.ContainsRune(e.StoragePath, '\x00') {
		return fmt.Errorf(
			"%w: storage path contains a null character",
			ErrInvalidEvent,
		)
	}

	if e.FileSize <= 0 {
		return fmt.Errorf(
			"%w: file size must be greater than zero",
			ErrInvalidEvent,
		)
	}

	if e.CreatedAt.IsZero() {
		return fmt.Errorf(
			"%w: creation timestamp is required",
			ErrInvalidEvent,
		)
	}

	return nil
}

// Key returns the Kafka partitioning key.
func (e *JobEvent) Key() string {
	return e.JobID.String()
}
