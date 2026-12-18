package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
)

var ErrOutboxLeaseLost = errors.New("outbox publication lease lost")

// CreateWithOutbox commits the job and its upload event in the same transaction.
// Create remains available for existing repository tests and internal fixtures.
func (r *JobRepository) CreateWithOutbox(ctx context.Context, job *models.Job, topic string) error {
	if job == nil || job.Status != models.JobPending {
		return fmt.Errorf("outbox creation requires a pending job")
	}
	event, err := events.NewFileUploadedEvent(job.ID, job.StoragePath, job.FileSize)
	if err != nil {
		return err
	}

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin job and outbox transaction: %w", err)
	}
	defer rollbackLifecycleTransaction(tx)

	if err := createJob(ctx, tx, job); err != nil {
		return err
	}
	event.CreatedAt = job.CreatedAt.UTC()
	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("marshal outbox event: %w", err)
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO outbox_events (
			event_id, job_id, event_type, event_version, topic, partition_key, payload
		) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb)
	`, event.EventID, event.JobID, string(event.EventType), event.EventVersion,
		topic, event.Key(), string(payload))
	if err != nil {
		return fmt.Errorf("create outbox event: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit job and outbox event: %w", err)
	}
	return nil
}

type OutboxRepository struct {
	db *pgxpool.Pool
}

func NewOutboxRepository(db *pgxpool.Pool) *OutboxRepository {
	return &OutboxRepository{db: db}
}

// Claim atomically claims one ready event or an expired publication lease.
// No database transaction stays open during a Kafka network call.
func (r *OutboxRepository) Claim(ctx context.Context, publisherID string, lease time.Duration) (*models.OutboxEvent, error) {
	if strings.TrimSpace(publisherID) == "" || lease < time.Second {
		return nil, fmt.Errorf("invalid outbox lease configuration")
	}
	var event models.OutboxEvent
	err := r.db.QueryRow(ctx, `
		WITH candidate AS (
			SELECT event_id
			FROM outbox_events
			WHERE (status = 'PENDING' AND next_retry_at <= clock_timestamp())
			   OR (status = 'PUBLISHING' AND lease_expires_at <= clock_timestamp())
			ORDER BY created_at, event_id
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE outbox_events AS o
		SET status = 'PUBLISHING',
		    publisher_id = $1,
		    lease_token = $2,
		    lease_expires_at = clock_timestamp() + ($3::bigint * INTERVAL '1 millisecond'),
		    attempt_count = o.attempt_count + 1,
		    updated_at = clock_timestamp()
		FROM candidate
		WHERE o.event_id = candidate.event_id
		RETURNING o.event_id, o.job_id, o.event_type, o.event_version,
		          o.topic, o.partition_key, o.payload, o.attempt_count, o.lease_token
	`, publisherID, uuid.New(), lease.Milliseconds()).Scan(
		&event.EventID, &event.JobID, &event.EventType, &event.EventVersion,
		&event.Topic, &event.PartitionKey, &event.Payload, &event.AttemptCount, &event.LeaseToken)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim outbox event: %w", err)
	}
	return &event, nil
}

// MarkPublished records an acknowledgement only while the caller owns the lease.
func (r *OutboxRepository) MarkPublished(ctx context.Context, eventID, token uuid.UUID, partition int32, offset int64) error {
	if partition < 0 || offset < 0 {
		return fmt.Errorf("invalid Kafka acknowledgement metadata")
	}
	result, err := r.db.Exec(ctx, `
		UPDATE outbox_events
		SET status = 'PUBLISHED', published_at = clock_timestamp(),
		    kafka_partition = $3, kafka_offset = $4, last_error = NULL,
		    publisher_id = NULL, lease_token = NULL, lease_expires_at = NULL,
		    updated_at = clock_timestamp()
		WHERE event_id = $1 AND lease_token = $2 AND status = 'PUBLISHING'
		  AND lease_expires_at > clock_timestamp()
	`, eventID, token, partition, offset)
	if err != nil {
		return fmt.Errorf("mark outbox published: %w", err)
	}
	if result.RowsAffected() != 1 {
		return ErrOutboxLeaseLost
	}
	return nil
}

// ScheduleRetry releases the lease and persists the next retry time.
func (r *OutboxRepository) ScheduleRetry(ctx context.Context, eventID, token uuid.UUID, reason string, delay time.Duration) error {
	if delay < time.Second || delay > time.Hour {
		return fmt.Errorf("invalid outbox retry delay")
	}
	// Bound diagnostics and strip NUL bytes (PostgreSQL text cannot store them).
	reason = strings.ReplaceAll(strings.ToValidUTF8(reason, "?"), "\x00", "")
	runes := []rune(reason)
	if len(runes) > 2000 {
		reason = string(runes[:2000])
	}
	result, err := r.db.Exec(ctx, `
		UPDATE outbox_events
		SET status = 'PENDING', last_error = $3,
		    next_retry_at = clock_timestamp() + ($4::bigint * INTERVAL '1 millisecond'),
		    publisher_id = NULL, lease_token = NULL, lease_expires_at = NULL,
		    updated_at = clock_timestamp()
		WHERE event_id = $1 AND lease_token = $2 AND status = 'PUBLISHING'
		  AND lease_expires_at > clock_timestamp()
	`, eventID, token, reason, delay.Milliseconds())
	if err != nil {
		return fmt.Errorf("schedule outbox retry: %w", err)
	}
	if result.RowsAffected() != 1 {
		return ErrOutboxLeaseLost
	}
	return nil
}
