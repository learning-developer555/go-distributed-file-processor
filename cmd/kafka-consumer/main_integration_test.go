package main

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
	"github.com/learning-developer555/go-distributed-file-processor/internal/kafka"
	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
	"github.com/learning-developer555/go-distributed-file-processor/internal/repository"
)

func TestDispatchConsumerQuarantinesAndResumes(t *testing.T) {
	dsn, broker := os.Getenv("TEST_DATABASE_URL"), os.Getenv("TEST_KAFKA_BROKERS")
	if dsn == "" || broker == "" {
		t.Skip("requires TEST_DATABASE_URL and TEST_KAFKA_BROKERS")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	id := uuid.NewString()
	brokers := strings.Split(broker, ",")
	topic := "dispatch-quarantine-test-" + id
	group := "dispatch-quarantine-test-" + id
	raw, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()

	create := kmsg.NewPtrCreateTopicsRequest()
	create.Topics = []kmsg.CreateTopicsRequestTopic{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}}
	response, err := create.RequestWith(ctx, raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Topics) != 1 {
		t.Fatalf("unexpected create-topic response: %v", response.Topics)
	}
	if err := kerr.ErrorForCode(response.Topics[0].ErrorCode); err != nil {
		t.Fatal(err)
	}

	jobs := repository.NewJobRepository(db)
	job := &models.Job{ID: uuid.New(), Filename: "test.zip", StoragePath: "test.zip",
		FileSize: 100, Status: models.JobPending, RequiresKafkaDispatch: true}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		deleteTopic := kmsg.NewPtrDeleteTopicsRequest()
		deleteTopic.TopicNames = []string{topic}
		deleteTopic.Topics = []kmsg.DeleteTopicsRequestTopic{{Topic: &topic}}
		result, err := deleteTopic.RequestWith(cleanup, raw)
		if err != nil {
			t.Errorf("delete test topic: %v", err)
		} else if len(result.Topics) != 1 || result.Topics[0].ErrorCode != 0 {
			t.Errorf("delete test topic: %v", result.Topics)
		}
		if _, err := db.Exec(cleanup, "DELETE FROM kafka_rejections WHERE consumer_group = $1", group); err != nil {
			t.Error(err)
		}
		if _, err := db.Exec(cleanup, "DELETE FROM jobs WHERE id = $1", job.ID); err != nil {
			t.Error(err)
		}
	}()
	if err := jobs.Create(ctx, job); err != nil {
		t.Fatal(err)
	}
	const malformed = "broken JSON"
	bad := &kgo.Record{Topic: topic, Value: []byte(malformed)}
	if err := raw.ProduceSync(ctx, bad).FirstErr(); err != nil {
		t.Fatal(err)
	}

	producer, err := kafka.NewProducer(ctx, config.KafkaConfig{
		Brokers: brokers, JobsTopic: topic, ClientID: "dispatch-quarantine-test", ProducerTimeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close(ctx)
	event, err := events.NewFileUploadedEvent(job.ID, job.StoragePath, job.FileSize)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := producer.Publish(ctx, event); err != nil {
		t.Fatal(err)
	}

	cfg := config.KafkaConsumerConfig{Brokers: brokers, Topic: topic, GroupID: group,
		ClientID: "dispatch-quarantine-test", SessionTimeout: config.DefaultKafkaConsumerSessionTimeout,
		HeartbeatInterval: config.DefaultKafkaConsumerHeartbeatInterval, RebalanceTimeout: config.DefaultKafkaConsumerRebalanceTimeout}
	rejections := repository.NewKafkaRejectionRepository(db)
	reject := quarantineRejection(rejections, group)
	quarantineUnavailable := errors.New("quarantine store unavailable")
	first, err := kafka.NewConsumerWithRejectionHandler(ctx, cfg,
		func(context.Context, *kgo.Record, error) error { return quarantineUnavailable })
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	if committed, err := first.ProcessNext(ctx, jobs.RecordJobDispatch); committed || !errors.Is(err, quarantineUnavailable) {
		t.Fatalf("quarantine write failure: committed=%t err=%v", committed, err)
	}

	second, err := kafka.NewConsumerWithRejectionHandler(ctx, cfg, reject)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if committed, err := second.ProcessNext(ctx, jobs.RecordJobDispatch); !committed || err != nil {
		t.Fatalf("quarantine redelivery: committed=%t err=%v", committed, err)
	}
	if err := reject(ctx, bad, kafka.ErrInvalidKafkaRecord); err != nil {
		t.Fatalf("repeat quarantine: %v", err)
	}
	var count int
	if err := db.QueryRow(ctx, `SELECT COUNT(*) FROM kafka_rejections
		WHERE consumer_group = $1 AND reason = 'invalid_record' AND payload = $2`, group, []byte(malformed)).Scan(&count); err != nil || count != 1 {
		t.Fatalf("quarantined records: count=%d err=%v", count, err)
	}

	transient := errors.New("temporary dispatch failure")
	if committed, err := second.ProcessNext(ctx, func(context.Context, *events.JobEvent) error { return transient }); committed || !errors.Is(err, transient) {
		t.Fatalf("temporary failure: committed=%t err=%v", committed, err)
	}
	restarted, err := kafka.NewConsumerWithRejectionHandler(ctx, cfg, reject)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	if committed, err := restarted.ProcessNext(ctx, jobs.RecordJobDispatch); !committed || err != nil {
		t.Fatalf("dispatch following quarantine: committed=%t err=%v", committed, err)
	}
	var recorded uuid.UUID
	if err := db.QueryRow(ctx, "SELECT dispatch_event_id FROM jobs WHERE id = $1", job.ID).Scan(&recorded); err != nil || recorded != event.EventID {
		t.Fatalf("expected durable dispatch: event=%s err=%v", recorded, err)
	}
}
