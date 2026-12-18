package outbox

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"

	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
	"github.com/learning-developer555/go-distributed-file-processor/internal/kafka"
	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
	"github.com/learning-developer555/go-distributed-file-processor/internal/retry"
)

type Store interface {
	Claim(context.Context, string, time.Duration) (*models.OutboxEvent, error)
	MarkPublished(context.Context, uuid.UUID, uuid.UUID, int32, int64) error
	ScheduleRetry(context.Context, uuid.UUID, uuid.UUID, string, time.Duration) error
}

type Producer interface {
	PublishToTopic(context.Context, string, *events.JobEvent) (*kafka.PublishResult, error)
}

type Publisher struct {
	store          Store
	producer       Producer
	id             string
	poll           time.Duration
	publishTimeout time.Duration
	lease          time.Duration
}

func NewPublisher(store Store, producer Producer, id string, poll, publishTimeout time.Duration) (*Publisher, error) {
	if store == nil || producer == nil || id == "" ||
		poll < 100*time.Millisecond || publishTimeout < time.Second ||
		publishTimeout > 2*time.Minute {
		return nil, fmt.Errorf("invalid outbox publisher configuration")
	}
	return &Publisher{
		store:          store,
		producer:       producer,
		id:             id,
		poll:           poll,
		publishTimeout: publishTimeout,
		// One in-flight event per publisher. Leave ample time for the
		// bounded broker operation and the database finalization.
		lease: 3*publishTimeout + 15*time.Second,
	}, nil
}

// Run drains available events and waits only when idle or after an error.
func (p *Publisher) Run(ctx context.Context) error {
	log.Printf("Outbox publisher started: id=%s poll=%s lease=%s", p.id, p.poll, p.lease)
	for ctx.Err() == nil {
		claimed, err := p.RunOnce(ctx)
		if err != nil && ctx.Err() == nil {
			log.Printf("Outbox publisher: %v", err)
		}
		if claimed && err == nil {
			continue
		}

		timer := time.NewTimer(p.poll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return ctx.Err()
}

// RunOnce publishes one event. Broker I/O never runs inside a DB transaction.
// Failed/uncertain deliveries are retried with the original event identity.
func (p *Publisher) RunOnce(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	claimCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	record, err := p.store.Claim(claimCtx, p.id, p.lease)
	cancel()
	if err != nil || record == nil {
		return false, err
	}

	log.Printf("Outbox claimed: event=%s attempt=%d", record.EventID, record.AttemptCount)
	event, publishErr := record.Decode()
	var ack *kafka.PublishResult
	if publishErr == nil {
		publishCtx, cancel := context.WithTimeout(ctx, p.publishTimeout)
		ack, publishErr = p.producer.PublishToTopic(publishCtx, record.Topic, event)
		cancel()
		if publishErr == nil && (ack == nil || ack.EventID != record.EventID ||
			ack.Topic != record.Topic || ack.Partition < 0 || ack.Offset < 0) {
			publishErr = errors.New("missing or inconsistent Kafka acknowledgement")
		}
	}

	// Even on graceful shutdown, attempt to persist a confirmed ack or retry.
	// If finalization fails, lease expiry enables another process to recover it.
	finalCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if publishErr != nil {
		delay := retry.CalculateDelay(record.AttemptCount)
		if err := p.store.ScheduleRetry(finalCtx, record.EventID, record.LeaseToken, publishErr.Error(), delay); err != nil {
			return true, fmt.Errorf("event %s retry not recorded: %w", record.EventID, errors.Join(publishErr, err))
		}
		return true, fmt.Errorf("event %s not confirmed; retry in %s: %w", record.EventID, delay, publishErr)
	}

	if err := p.store.MarkPublished(finalCtx, record.EventID, record.LeaseToken, ack.Partition, ack.Offset); err != nil {
		// Kafka may already contain this event. Never fabricate a new ID.
		return true, fmt.Errorf("event %s acknowledged but finalization failed: %w", record.EventID, err)
	}
	log.Printf("Outbox published: event=%s topic=%s partition=%d offset=%d", record.EventID, ack.Topic, ack.Partition, ack.Offset)
	return true, nil
}
