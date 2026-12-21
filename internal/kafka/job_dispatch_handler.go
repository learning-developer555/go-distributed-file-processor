package kafka

import (
	"context"

	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
)

// JobDispatchRecorder records a job dispatch and returns only after it is durable.
type JobDispatchRecorder interface {
	RecordJobDispatch(context.Context, *events.JobEvent) error
}

// NewJobDispatchHandler adapts a dispatch recorder for Consumer.Run or
// Consumer.ProcessNext. Recording errors prevent the Kafka offset from being committed.
func NewJobDispatchHandler(recorder JobDispatchRecorder) (EventHandler, error) {
	if recorder == nil {
		return nil, ErrInvalidEventHandler
	}
	return recorder.RecordJobDispatch, nil
}
