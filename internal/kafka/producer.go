package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
)

var (
	ErrProducerUnavailable = errors.New(
		"Kafka producer unavailable",
	)

	ErrPublishFailed = errors.New(
		"Kafka event publication failed",
	)
)

// PublishResult contains metadata returned after
// Kafka acknowledges a published record.
type PublishResult struct {
	EventID   uuid.UUID
	Topic     string
	Partition int32
	Offset    int64
	Timestamp time.Time
}

// Producer encapsulates the underlying Kafka client.
type Producer struct {
	client  *kgo.Client
	topic   string
	timeout time.Duration
}

// NewProducer initializes a Kafka client and verifies
// connectivity before returning it to the application.
func NewProducer(
	ctx context.Context,
	cfg config.KafkaConfig,
) (*Producer, error) {
	producer, err := NewOfflineCapableProducer(cfg)
	if err != nil {
		return nil, err
	}
	if err := producer.Ping(ctx); err != nil {
		producer.client.Close()
		return nil, err
	}
	return producer, nil
}

// NewOfflineCapableProducer constructs the client without requiring a broker
// at startup. Publication failures are handled by the durable outbox.
func NewOfflineCapableProducer(cfg config.KafkaConfig) (*Producer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf(
			"validate Kafka producer configuration: %w",
			err,
		)
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),

		kgo.ClientID(cfg.ClientID),

		kgo.RequiredAcks(kgo.AllISRAcks()),

		kgo.AllowIdempotentProduceCancellation(),

		kgo.RecordPartitioner(
			kgo.StickyKeyPartitioner(nil),
		),

		kgo.ProducerBatchCompression(
			kgo.SnappyCompression(),
		),

		kgo.ProducerLinger(
			5*time.Millisecond,
		),

		kgo.RecordDeliveryTimeout(
			cfg.ProducerTimeout,
		),

		kgo.MaxBufferedRecords(1000),
	)

	if err != nil {
		return nil, fmt.Errorf(
			"%w: initialize client: %w",
			ErrProducerUnavailable,
			err,
		)
	}

	return &Producer{
		client:  client,
		topic:   cfg.JobsTopic,
		timeout: cfg.ProducerTimeout,
	}, nil
}

// buildRecord converts a validated job event into
// a Kafka record.
func buildRecord(
	topic string,
	event *events.JobEvent,
) (*kgo.Record, error) {

	if err := event.Validate(); err != nil {
		return nil, fmt.Errorf(
			"validate event before publication: %w",
			err,
		)
	}

	payload, err := json.Marshal(event)

	if err != nil {
		return nil, fmt.Errorf(
			"serialize job event: %w",
			err,
		)
	}

	return &kgo.Record{
		Topic:     topic,
		Key:       []byte(event.Key()),
		Value:     payload,
		Timestamp: event.CreatedAt,

		Headers: []kgo.RecordHeader{
			{
				Key:   "event_id",
				Value: []byte(event.EventID.String()),
			},
			{
				Key:   "event_type",
				Value: []byte(event.EventType),
			},
			{
				Key: "event_version",
				Value: []byte(
					strconv.Itoa(event.EventVersion),
				),
			},
			{
				Key:   "content_type",
				Value: []byte("application/json"),
			},
		},
	}, nil
}

// Publish synchronously publishes a job event and
// returns Kafka delivery metadata.
func (p *Producer) Publish(
	ctx context.Context,
	event *events.JobEvent,
) (*PublishResult, error) {

	if p == nil || p.client == nil {
		return nil, ErrProducerUnavailable
	}

	return p.PublishToTopic(ctx, p.topic, event)
}

// PublishToTopic uses the persisted destination instead of the current
// default topic, so configuration changes do not silently reroute old events.
func (p *Producer) PublishToTopic(ctx context.Context, topic string, event *events.JobEvent) (*PublishResult, error) {
	if p == nil || p.client == nil {
		return nil, ErrProducerUnavailable
	}
	record, err := buildRecord(topic, event)

	if err != nil {
		return nil, err
	}

	publishCtx, cancel := context.WithTimeout(
		ctx,
		p.timeout,
	)
	defer cancel()

	result := p.client.ProduceSync(
		publishCtx,
		record,
	)

	if err := result.FirstErr(); err != nil {
		return nil, fmt.Errorf(
			"%w: event_id=%s job_id=%s: %w",
			ErrPublishFailed,
			event.EventID,
			event.JobID,
			err,
		)
	}

	return &PublishResult{
		EventID:   event.EventID,
		Topic:     record.Topic,
		Partition: record.Partition,
		Offset:    record.Offset,
		Timestamp: record.Timestamp,
	}, nil
}

// Ping verifies that the producer can communicate
// with a Kafka broker.
func (p *Producer) Ping(ctx context.Context) error {
	if p == nil || p.client == nil {
		return ErrProducerUnavailable
	}

	pingCtx, cancel := context.WithTimeout(
		ctx,
		p.timeout,
	)
	defer cancel()

	if err := p.client.Ping(pingCtx); err != nil {
		return fmt.Errorf(
			"%w: %w",
			ErrProducerUnavailable,
			err,
		)
	}

	return nil
}

// Close flushes buffered records and releases
// the underlying Kafka client resources.
//
// Call Close after stopping new Publish operations.
func (p *Producer) Close(ctx context.Context) error {
	if p == nil || p.client == nil {
		return nil
	}

	defer p.client.Close()

	if err := p.client.Flush(ctx); err != nil {
		return fmt.Errorf(
			"flush Kafka producer: %w",
			err,
		)
	}

	return nil
}
