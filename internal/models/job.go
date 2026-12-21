package models

import (
	"time"

	"github.com/google/uuid"
)

type JobStatus string

const (
	JobPending    JobStatus = "PENDING"
	JobProcessing JobStatus = "PROCESSING"
	JobCompleted  JobStatus = "COMPLETED"
	JobFailed     JobStatus = "FAILED"
)

type Job struct {
	ID               uuid.UUID  `json:"id"`
	Filename         string     `json:"filename"`
	StoragePath      string     `json:"storage_path"`
	FileSize         int64      `json:"file_size"`
	Status           JobStatus  `json:"status"`
	TotalRecords     int64      `json:"total_records"`
	ProcessedRecords int64      `json:"processed_records"`
	FailedRecords    int64      `json:"failed_records"`
	ErrorMessage     *string    `json:"error_message,omitempty"`
	CreatedAt        time.Time  `json:"created_at"`
	UpdatedAt        time.Time  `json:"updated_at"`
	StartedAt        *time.Time `json:"started_at,omitempty"`
	CompletedAt      *time.Time `json:"completed_at,omitempty"`

	WorkerID              *string    `json:"worker_id,omitempty"`
	LeaseToken            *uuid.UUID `json:"-"`
	LeaseExpiresAt        *time.Time `json:"lease_expires_at,omitempty"`
	HeartbeatAt           *time.Time `json:"heartbeat_at,omitempty"`
	AttemptCount          int        `json:"attempt_count"`
	MaxAttempts           int        `json:"max_attempts"`
	NextRetryAt           time.Time  `json:"next_retry_at"`
	RequiresKafkaDispatch bool       `json:"-"`
}
