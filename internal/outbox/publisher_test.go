package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
	"github.com/learning-developer555/go-distributed-file-processor/internal/kafka"
	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
	"github.com/learning-developer555/go-distributed-file-processor/internal/retry"
)

type testStore struct {
	record      *models.OutboxEvent
	claimErr    error
	markErr     error
	retryErr    error
	marks       int
	retries     int
	delay       time.Duration
	markedID    uuid.UUID
	markedToken uuid.UUID
	partition   int32
	offset      int64
}

func (s *testStore) Claim(context.Context, string, time.Duration) (*models.OutboxEvent, error) {
	return s.record, s.claimErr
}

func (s *testStore) MarkPublished(ctx context.Context, id, token uuid.UUID, partition int32, offset int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.marks++
	s.markedID, s.markedToken = id, token
	s.partition, s.offset = partition, offset
	return s.markErr
}

func (s *testStore) ScheduleRetry(ctx context.Context, id, token uuid.UUID, reason string, delay time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.retries++
	s.markedID, s.markedToken = id, token
	s.delay = delay
	return s.retryErr
}

type producerFunc func(context.Context, string, *events.JobEvent) (*kafka.PublishResult, error)

func (f producerFunc) PublishToTopic(ctx context.Context, topic string, event *events.JobEvent) (*kafka.PublishResult, error) {
	return f(ctx, topic, event)
}

func testRecord(t *testing.T) *models.OutboxEvent {
	t.Helper()
	event, err := events.NewFileUploadedEvent(uuid.New(), "uploads/fixture.zip", 100)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	return &models.OutboxEvent{
		EventID:      event.EventID,
		JobID:        event.JobID,
		EventType:    string(event.EventType),
		EventVersion: event.EventVersion,
		Topic:        "persisted-topic",
		PartitionKey: event.Key(),
		Payload:      payload,
		AttemptCount: 2,
		LeaseToken:   uuid.New(),
	}
}

func TestPublisherRunOnce(t *testing.T) {
	brokerErr := errors.New("broker unavailable")
	dbErr := errors.New("database unavailable")
	for _, tc := range []struct {
		name       string
		publishErr error
		markErr    error
		retryErr   error
		invalid    bool
		badAck     bool
		empty      bool
		claimErr   error
		wantCalls  int
		wantMarks  int
		wantRetry  int
		wantErr    bool
	}{
		{name: "acknowledged", wantCalls: 1, wantMarks: 1},
		{name: "broker outage", publishErr: brokerErr, wantCalls: 1, wantRetry: 1, wantErr: true},
		{name: "malformed payload", invalid: true, wantRetry: 1, wantErr: true},
		{name: "inconsistent acknowledgement", badAck: true, wantCalls: 1, wantRetry: 1, wantErr: true},
		{name: "acknowledged but DB fails", markErr: dbErr, wantCalls: 1, wantMarks: 1, wantErr: true},
		{name: "retry DB fails", publishErr: brokerErr, retryErr: dbErr, wantCalls: 1, wantRetry: 1, wantErr: true},
		{name: "no pending event", empty: true},
		{name: "claim fails", claimErr: dbErr, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			record := testRecord(t)
			if tc.invalid {
				record.PartitionKey = "wrong-job"
			}
			store := &testStore{record: record, claimErr: tc.claimErr, markErr: tc.markErr, retryErr: tc.retryErr}
			if tc.empty {
				store.record = nil
			}
			calls := 0
			producer := producerFunc(func(ctx context.Context, topic string, event *events.JobEvent) (*kafka.PublishResult, error) {
				calls++
				if topic != record.Topic || event.EventID != record.EventID || event.JobID != record.JobID {
					t.Fatal("publisher changed persisted routing or identity")
				}
				if _, ok := ctx.Deadline(); !ok {
					t.Fatal("publication must have a deadline")
				}
				if tc.publishErr != nil {
					return nil, tc.publishErr
				}
				ack := &kafka.PublishResult{EventID: event.EventID, Topic: topic, Partition: 2, Offset: 42}
				if tc.badAck {
					ack.Topic = "wrong-topic"
				}
				return ack, nil
			})
			p, err := NewPublisher(store, producer, "test", time.Second, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			claimed, err := p.RunOnce(context.Background())
			if claimed != (!tc.empty && tc.claimErr == nil) || (err != nil) != tc.wantErr {
				t.Fatalf("claimed=%v error=%v", claimed, err)
			}
			if calls != tc.wantCalls || store.marks != tc.wantMarks || store.retries != tc.wantRetry {
				t.Fatalf("calls=%d marks=%d retries=%d", calls, store.marks, store.retries)
			}
			if store.marks+store.retries > 0 && (store.markedID != record.EventID || store.markedToken != record.LeaseToken) {
				t.Fatal("finalization used the wrong lease")
			}
			if store.retries > 0 && store.delay != retry.CalculateDelay(record.AttemptCount) {
				t.Fatal("incorrect retry delay")
			}
			if store.marks > 0 && (store.partition != 2 || store.offset != 42) {
				t.Fatal("incorrect acknowledgement metadata")
			}
		})
	}
}

func TestPublisherShutdownFinalizesAck(t *testing.T) {
	record := testRecord(t)
	store := &testStore{record: record}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	producer := producerFunc(func(_ context.Context, topic string, event *events.JobEvent) (*kafka.PublishResult, error) {
		cancel()
		return &kafka.PublishResult{EventID: event.EventID, Topic: topic, Partition: 0, Offset: 0}, nil
	})
	p, err := NewPublisher(store, producer, "test", time.Second, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if claimed, err := p.RunOnce(ctx); err != nil || !claimed || store.marks != 1 {
		t.Fatalf("ack lost on shutdown: %v", err)
	}
	if claimed, err := p.RunOnce(ctx); claimed || !errors.Is(err, context.Canceled) {
		t.Fatalf("shutdown allowed new claim: %v", err)
	}
}
