package kafka

import (
	"context"
	"errors"
	"testing"

	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
)

type dispatchRecorderFunc func(context.Context, *events.JobEvent) error

func (record dispatchRecorderFunc) RecordJobDispatch(ctx context.Context, event *events.JobEvent) error {
	return record(ctx, event)
}

func TestJobDispatchHandler(t *testing.T) {
	if handler, err := NewJobDispatchHandler(nil); handler != nil || !errors.Is(err, ErrInvalidEventHandler) {
		t.Fatalf("nil recorder: expected invalid handler error, got %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	event := &events.JobEvent{}
	dispatchErr := errors.New("dispatch write failed")
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "success"},
		{name: "failure", err: dispatchErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			handler, err := NewJobDispatchHandler(dispatchRecorderFunc(func(gotCtx context.Context, gotEvent *events.JobEvent) error {
				calls++
				if gotCtx != ctx || gotEvent != event {
					t.Fatal("handler changed the event or context")
				}
				return tc.err
			}))
			if err != nil {
				t.Fatal(err)
			}
			if err := handler(ctx, event); err != tc.err {
				t.Fatalf("handler returned %v, want %v", err, tc.err)
			}
			if calls != 1 {
				t.Fatalf("recorder called %d times, want 1", calls)
			}
		})
	}
}
