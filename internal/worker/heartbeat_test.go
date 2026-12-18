package worker

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

type mockLeaseRepository struct {
	calls atomic.Int32
	err   error
}

func (m *mockLeaseRepository) RenewLease(
	ctx context.Context,
	jobID uuid.UUID,
	leaseToken uuid.UUID,
	leaseDuration time.Duration,
) error {

	m.calls.Add(1)

	return m.err
}

func TestHeartbeatRenewsLease(t *testing.T) {

	repo := &mockLeaseRepository{}

	service, err := NewHeartbeatService(
		repo,
		10*time.Millisecond,
		time.Second,
	)

	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancelCause(
		context.Background(),
	)

	defer cancel(nil)

	done := make(chan error, 1)

	go func() {
		done <- service.Run(
			ctx,
			uuid.New(),
			uuid.New(),
			cancel,
		)
	}()

	timeout := time.NewTimer(3 * time.Second)
	defer timeout.Stop()

	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()

	for repo.calls.Load() < 3 {
		select {

		case <-timeout.C:
			t.Fatal("heartbeat renewal timed out")

		case <-ticker.C:
		}
	}

	cancel(nil)

	select {

	case err := <-done:

		if err != nil {
			t.Fatal(err)
		}

	case <-time.After(3 * time.Second):
		t.Fatal("heartbeat did not stop")
	}

	t.Logf(
		"Successful heartbeat renewals: %d",
		repo.calls.Load(),
	)
}

func TestHeartbeatCancelsProcessingOnFailure(
	t *testing.T,
) {

	expectedErr := errors.New("lease ownership lost")

	repo := &mockLeaseRepository{
		err: expectedErr,
	}

	service, err := NewHeartbeatService(
		repo,
		10*time.Millisecond,
		time.Second,
	)

	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancelCause(
		context.Background(),
	)

	defer cancel(nil)

	done := make(chan error, 1)

	go func() {
		done <- service.Run(
			ctx,
			uuid.New(),
			uuid.New(),
			cancel,
		)
	}()

	select {

	case <-ctx.Done():

		if !errors.Is(
			context.Cause(ctx),
			expectedErr,
		) {

			t.Fatalf(
				"unexpected cancellation cause: %v",
				context.Cause(ctx),
			)
		}

	case <-time.After(3 * time.Second):
		t.Fatal("processing context was not cancelled")
	}

	select {

	case err := <-done:

		if !errors.Is(err, expectedErr) {
			t.Fatalf("unexpected error: %v", err)
		}

	case <-time.After(3 * time.Second):
		t.Fatal("heartbeat did not stop")
	}

	t.Log("Processing cancelled after heartbeat failure")
}

func TestHeartbeatInvalidConfiguration(t *testing.T) {

	repo := &mockLeaseRepository{}

	_, err := NewHeartbeatService(
		repo,
		20*time.Second,
		30*time.Second,
	)

	if err == nil {
		t.Fatal("expected configuration error")
	}
}
