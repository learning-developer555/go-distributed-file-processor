package repository

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
	"github.com/learning-developer555/go-distributed-file-processor/internal/kafka"
	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
	"github.com/learning-developer555/go-distributed-file-processor/internal/outbox"
)

const outboxTestTopic = "file-processing.integration-test"

func outboxTestDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is not configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	var count int
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM jobs").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("outbox integration test requires an empty test jobs table")
	}
	return db
}

func outboxFixture(t *testing.T, db *pgxpool.Pool) *models.Job {
	t.Helper()
	id := uuid.New()
	job := &models.Job{
		ID:          id,
		Filename:    "outbox-test.zip",
		StoragePath: "tests/" + id.String() + ".zip",
		FileSize:    100,
		Status:      models.JobPending,
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := db.Exec(ctx, "DELETE FROM outbox_events WHERE job_id = $1", id); err != nil {
			t.Errorf("cleanup outbox: %v", err)
		}
		if _, err := db.Exec(ctx, "DELETE FROM jobs WHERE id = $1", id); err != nil {
			t.Errorf("cleanup job: %v", err)
		}
	})
	return job
}

func TestTransactionalOutbox(t *testing.T) {
	db := outboxTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	jobs := NewJobRepository(db)
	relay := NewOutboxRepository(db)

	bad := outboxFixture(t, db)
	// Invalid topic causes a SQL failure AFTER the job insert.
	if err := jobs.CreateWithOutbox(ctx, bad, strings.Repeat("x", 250)); err == nil {
		t.Fatal("expected outbox insert failure")
	}
	if _, err := jobs.GetByID(ctx, bad.ID); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("job survived rollback or lookup failed: %v", err)
	}
	var count int
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM outbox_events WHERE job_id = $1", bad.ID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("outbox survived rollback: count=%d err=%v", count, err)
	}
	t.Log("Job insertion rolled back when outbox insertion failed")

	job := outboxFixture(t, db)
	if err := jobs.CreateWithOutbox(ctx, job, outboxTestTopic); err != nil {
		t.Fatal(err)
	}
	if _, err := jobs.GetByID(ctx, job.ID); err != nil {
		t.Fatal(err)
	}
	if err := jobs.CreateWithOutbox(ctx, job, outboxTestTopic); err == nil {
		t.Fatal("duplicate job should fail")
	}
	if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM outbox_events WHERE job_id = $1", job.ID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("expected one outbox event: count=%d err=%v", count, err)
	}
	t.Log("Job and exactly one upload event committed atomically")

	type claimResult struct {
		event *models.OutboxEvent
		err   error
	}
	results := make(chan claimResult, 2)
	start := make(chan struct{})
	for _, id := range []string{"publisher-A", "publisher-B"} {
		go func(id string) {
			<-start
			event, err := relay.Claim(ctx, id, 30*time.Second)
			results <- claimResult{event, err}
		}(id)
	}
	close(start)
	var first *models.OutboxEvent
	for i := 0; i < 2; i++ {
		result := <-results
		if result.err != nil {
			t.Error(result.err)
			continue
		}
		if result.event != nil {
			if first != nil {
				t.Error("two publishers claimed the same event")
			}
			first = result.event
		}
	}
	if first == nil || first.JobID != job.ID || first.AttemptCount != 1 {
		t.Fatal("unexpected first claim")
	}
	event, err := first.Decode()
	if err != nil || event.JobID != job.ID || event.StoragePath != job.StoragePath || event.FileSize != job.FileSize || !event.CreatedAt.Equal(job.CreatedAt) {
		t.Fatalf("invalid persisted event: %v", err)
	}
	t.Log("One concurrent publisher claimed the event and decoded the persisted payload")

	if err := relay.MarkPublished(ctx, first.EventID, uuid.New(), 0, 1); !errors.Is(err, ErrOutboxLeaseLost) {
		t.Fatalf("invalid token accepted: %v", err)
	}
	if err := relay.ScheduleRetry(ctx, first.EventID, first.LeaseToken, "simulated broker outage", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if claimed, err := relay.Claim(ctx, "early", 30*time.Second); err != nil || claimed != nil {
		t.Fatalf("future retry was claimable: %v", err)
	}
	if _, err := db.Exec(ctx, "UPDATE outbox_events SET next_retry_at = clock_timestamp() - INTERVAL '1 second' WHERE event_id = $1", first.EventID); err != nil {
		t.Fatal(err)
	}
	second, err := relay.Claim(ctx, "publisher-B", 30*time.Second)
	if err != nil || second == nil || second.EventID != first.EventID || second.AttemptCount != 2 ||
		second.LeaseToken == first.LeaseToken || string(second.Payload) != string(first.Payload) {
		t.Fatalf("retry did not preserve identity or rotate lease: %v", err)
	}
	if err := relay.ScheduleRetry(ctx, first.EventID, first.LeaseToken, "stale", time.Second); !errors.Is(err, ErrOutboxLeaseLost) {
		t.Fatalf("stale owner updated retry: %v", err)
	}
	t.Log("Retry delay enforced; event identity preserved with a new lease")

	if _, err := db.Exec(ctx, "UPDATE outbox_events SET lease_expires_at = clock_timestamp() - INTERVAL '1 second' WHERE event_id = $1", first.EventID); err != nil {
		t.Fatal(err)
	}
	if err := relay.MarkPublished(ctx, second.EventID, second.LeaseToken, 0, 1); !errors.Is(err, ErrOutboxLeaseLost) {
		t.Fatalf("expired lease accepted: %v", err)
	}
	third, err := relay.Claim(ctx, "recovery", 30*time.Second)
	if err != nil || third == nil || third.EventID != first.EventID || third.AttemptCount != 3 || third.LeaseToken == second.LeaseToken {
		t.Fatalf("expired event was not recovered: %v", err)
	}
	if err := relay.MarkPublished(ctx, second.EventID, second.LeaseToken, 1, 10); !errors.Is(err, ErrOutboxLeaseLost) {
		t.Fatalf("recovered owner not fenced: %v", err)
	}
	if err := relay.MarkPublished(ctx, third.EventID, third.LeaseToken, 2, 42); err != nil {
		t.Fatal(err)
	}
	var status string
	var finalized bool
	if err := db.QueryRow(ctx, `
		SELECT status, published_at IS NOT NULL AND kafka_partition = 2 AND kafka_offset = 42
		       AND publisher_id IS NULL AND lease_token IS NULL AND lease_expires_at IS NULL
		       AND last_error IS NULL
		FROM outbox_events WHERE event_id = $1
	`, third.EventID).Scan(&status, &finalized); err != nil || status != "PUBLISHED" || !finalized {
		t.Fatalf("invalid final state: %s %v %v", status, finalized, err)
	}
	if claimed, err := relay.Claim(ctx, "late", 30*time.Second); err != nil || claimed != nil {
		t.Fatalf("published event was claimable: %v", err)
	}
	t.Log("Expired lease recovered; stale owners fenced; acknowledgement persisted")
}

func TestOutboxKafkaRoundTrip(t *testing.T) {
	raw := strings.TrimSpace(os.Getenv("TEST_KAFKA_BROKERS"))
	if raw == "" {
		t.Skip("TEST_KAFKA_BROKERS is not configured")
	}
	db := outboxTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cfg := config.KafkaConfig{
		Brokers:         strings.Split(raw, ","),
		JobsTopic:       "file-processing.jobs", // Persisted topic must win.
		ClientID:        "outbox-integration-test",
		ProducerTimeout: 10 * time.Second,
	}
	for i := range cfg.Brokers {
		cfg.Brokers[i] = strings.TrimSpace(cfg.Brokers[i])
	}
	producer, err := kafka.NewOfflineCapableProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := producer.Close(closeCtx); err != nil {
			t.Error(err)
		}
	}()

	job := outboxFixture(t, db)
	job.RequiresKafkaDispatch = true
	jobs := NewJobRepository(db)
	if err := jobs.CreateWithOutbox(ctx, job, outboxTestTopic); err != nil {
		t.Fatal(err)
	}
	if claimed, err := jobs.ClaimNextJobWithLease(ctx, "dispatch-test", time.Minute); err != nil || claimed != nil {
		t.Fatalf("job claim before Kafka dispatch: job=%v, err=%v", claimed, err)
	}
	p, err := outbox.NewPublisher(NewOutboxRepository(db), producer, "round-trip", time.Second, cfg.ProducerTimeout)
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := p.RunOnce(ctx)
	if err != nil || !claimed {
		t.Fatalf("relay failed: %v", err)
	}

	var eventID uuid.UUID
	var partition int32
	var offset int64
	if err := db.QueryRow(ctx, `
		SELECT event_id, kafka_partition, kafka_offset FROM outbox_events
		WHERE job_id = $1 AND status = 'PUBLISHED' AND attempt_count = 1
	`, job.ID).Scan(&eventID, &partition, &offset); err != nil {
		t.Fatal(err)
	}
	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			outboxTestTopic: {partition: kgo.NewOffset().At(offset)},
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	for ctx.Err() == nil {
		fetches := consumer.PollFetches(ctx)
		for _, fetchErr := range fetches.Errors() {
			t.Fatal(fetchErr.Err)
		}
		for _, record := range fetches.Records() {
			if record.Offset != offset || record.Partition != partition {
				continue
			}
			var event events.JobEvent
			if err := json.Unmarshal(record.Value, &event); err != nil {
				t.Fatal(err)
			}
			if event.EventID != eventID || event.JobID != job.ID || string(record.Key) != job.ID.String() || event.StoragePath != job.StoragePath ||
				event.FileSize != job.FileSize || record.Topic != outboxTestTopic {
				t.Fatal("Kafka record did not match the durable outbox event")
			}
			if err := event.Validate(); err != nil {
				t.Fatal(err)
			}
			t.Logf("Outbox round-trip verified: event=%s partition=%d offset=%d", eventID, partition, offset)
			return
		}
	}
	t.Fatal("Kafka record not received before deadline")
}

// Exercise the same consumer group twice to simulate interruption after the
// database commit and before the Kafka offset commit.
func verifyKafkaDispatch(t *testing.T, ctx context.Context, brokers []string, jobs *JobRepository, target *events.JobEvent) {
	t.Helper()
	cfg := config.KafkaConsumerConfig{
		Brokers: brokers, Topic: outboxTestTopic,
		GroupID: "dispatch-test-" + uuid.NewString(), ClientID: "dispatch-test-consumer",
		SessionTimeout:    config.DefaultKafkaConsumerSessionTimeout,
		HeartbeatInterval: config.DefaultKafkaConsumerHeartbeatInterval,
		RebalanceTimeout:  config.DefaultKafkaConsumerRebalanceTimeout,
	}
	handler, err := kafka.NewJobDispatchHandler(jobs)
	if err != nil {
		t.Fatal(err)
	}
	consumeTarget := func(onTarget kafka.EventHandler) error {
		consumer, err := kafka.NewConsumer(ctx, cfg)
		if err != nil {
			return err
		}
		defer consumer.Close()
		for ctx.Err() == nil {
			found := false
			committed, err := consumer.ProcessNext(ctx, func(ctx context.Context, event *events.JobEvent) error {
				if event.EventID != target.EventID {
					return nil
				}
				found = true
				return onTarget(ctx, event)
			})
			if err != nil {
				return err
			}
			if found && committed {
				return nil
			}
		}
		return ctx.Err()
	}
	interrupted := errors.New("simulated interruption before offset commit")
	if err := consumeTarget(func(ctx context.Context, event *events.JobEvent) error {
		if err := handler(ctx, event); err != nil {
			return err
		}
		return interrupted
	}); !errors.Is(err, interrupted) {
		t.Fatalf("expected interruption after durable dispatch, got %v", err)
	}
	claimed, err := jobs.ClaimNextJobWithLease(ctx, "dispatch-test", time.Minute)
	if err != nil || claimed == nil || claimed.ID != target.JobID || claimed.LeaseToken == nil {
		t.Fatalf("job claim after Kafka dispatch: job=%v, err=%v", claimed, err)
	}
	if err := consumeTarget(handler); err != nil {
		t.Fatalf("Kafka redelivery of dispatched job: %v", err)
	}
	job, err := jobs.GetByID(ctx, claimed.ID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != models.JobProcessing || job.AttemptCount != claimed.AttemptCount ||
		job.LeaseToken == nil || *job.LeaseToken != *claimed.LeaseToken {
		t.Fatalf("Kafka redelivery changed the worker lease: %+v", job)
	}
}
