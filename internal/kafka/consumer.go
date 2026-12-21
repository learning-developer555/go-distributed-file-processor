package kafka

import (
	"context"
	"errors"
	"fmt"
	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
	"github.com/twmb/franz-go/pkg/kgo"
	"sort"
	"sync"
)

var (
	ErrConsumerUnavailable = errors.New(
		"Kafka consumer is unavailable",
	)

	ErrConsumerPollFailed = errors.New(
		"Kafka consumer poll failed",
	)
)

// Consumer wraps a franz-go Kafka consumer.
type Consumer struct {
	client    *kgo.Client
	topic     string
	group     string
	closeOnce sync.Once
	reject    RejectionHandler

	assignmentMu sync.RWMutex
	assignments  map[string]map[int32]struct{}
}

// NewConsumer creates a Kafka consumer with
// manual offset management.
func NewConsumer(
	ctx context.Context,
	cfg config.KafkaConsumerConfig,
) (*Consumer, error) {
	return NewConsumerWithRejectionHandler(ctx, cfg, nil)
}

// NewConsumerWithRejectionHandler allows the consumer to commit records whose
// permanent failure has been durably recorded by the rejection handler.
func NewConsumerWithRejectionHandler(
	ctx context.Context,
	cfg config.KafkaConsumerConfig,
	reject RejectionHandler,
) (*Consumer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	consumer := &Consumer{
		topic:       cfg.Topic,
		group:       cfg.GroupID,
		reject:      reject,
		assignments: make(map[string]map[int32]struct{}),
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID),

		// Consumer group configuration.
		kgo.ConsumerGroup(cfg.GroupID),
		kgo.ConsumeTopics(cfg.Topic),

		// Disable automatic offset commits.
		kgo.DisableAutoCommit(),

		// Start from the earliest available offset
		// when no committed offset exists.
		kgo.ConsumeResetOffset(
			kgo.NewOffset().AtStart(),
		),

		// Prevent rebalancing during record handling.
		kgo.BlockRebalanceOnPoll(),

		// Consumer group timeout configuration.
		kgo.SessionTimeout(cfg.SessionTimeout),
		kgo.HeartbeatInterval(cfg.HeartbeatInterval),
		kgo.RebalanceTimeout(cfg.RebalanceTimeout),

		// Incremental partition reassignment.
		kgo.Balancers(
			kgo.CooperativeStickyBalancer(),
		),
		kgo.OnPartitionsAssigned(
			consumer.onPartitionsAssigned,
		),

		kgo.OnPartitionsRevoked(
			consumer.onPartitionsRevoked,
		),

		kgo.OnPartitionsLost(
			consumer.onPartitionsRevoked,
		),
	)

	if err != nil {
		return nil, fmt.Errorf(
			"create Kafka consumer: %w",
			err,
		)
	}

	if err := client.Ping(ctx); err != nil {
		client.Close()

		return nil, fmt.Errorf(
			"connect Kafka consumer: %w",
			err,
		)
	}

	consumer.client = client

	return consumer, nil
}

// Poll retrieves at most one Kafka record.
//
// After a successful poll, the caller must finish
// handling the record and release the rebalance block
// before polling again or closing the consumer.
func (c *Consumer) Poll(
	ctx context.Context,
) (*kgo.Record, error) {
	if c == nil || c.client == nil {
		return nil, ErrConsumerUnavailable
	}

	fetches := c.client.PollRecords(ctx, 1)
	if err := ctx.Err(); err != nil {
		c.Close()
		return nil, err
	}

	if fetches.IsClientClosed() {
		c.client.AllowRebalance()
		return nil, ErrConsumerUnavailable
	}

	if errs := fetches.Errors(); len(errs) > 0 {
		c.client.AllowRebalance()
		c.Close()
		return nil, fmt.Errorf(
			"%w: topic=%s partition=%d: %w",
			ErrConsumerPollFailed,
			errs[0].Topic,
			errs[0].Partition,
			errs[0].Err,
		)
	}

	iter := fetches.RecordIter()

	if iter.Done() {
		c.client.AllowRebalance()
		return nil, nil
	}

	return iter.Next(), nil
}

// AllowRebalance releases the rebalance block
// after the caller finishes handling a record.
func (c *Consumer) AllowRebalance() {
	if c == nil || c.client == nil {
		return
	}

	c.client.AllowRebalance()
}

// Ping verifies broker connectivity.
func (c *Consumer) Ping(
	ctx context.Context,
) error {
	if c == nil || c.client == nil {
		return ErrConsumerUnavailable
	}

	return c.client.Ping(ctx)
}

// Topic returns the configured Kafka topic.
func (c *Consumer) Topic() string {
	if c == nil {
		return ""
	}

	return c.topic
}

// Group returns the configured consumer group.
func (c *Consumer) Group() string {
	if c == nil {
		return ""
	}

	return c.group
}

// Close shuts down the consumer and leaves
// the consumer group.
func (c *Consumer) Close() {
	if c == nil || c.client == nil {
		return
	}

	c.closeOnce.Do(func() {
		c.client.CloseAllowingRebalance()
	})
}

func (c *Consumer) onPartitionsAssigned(
	ctx context.Context,
	client *kgo.Client,
	partitions map[string][]int32,
) {
	c.assignmentMu.Lock()
	defer c.assignmentMu.Unlock()

	for topic, assigned := range partitions {
		if c.assignments[topic] == nil {
			c.assignments[topic] = make(
				map[int32]struct{},
			)
		}

		for _, partition := range assigned {
			c.assignments[topic][partition] = struct{}{}
		}
	}
}

func (c *Consumer) onPartitionsRevoked(
	ctx context.Context,
	client *kgo.Client,
	partitions map[string][]int32,
) {
	c.assignmentMu.Lock()
	defer c.assignmentMu.Unlock()

	for topic, revoked := range partitions {
		for _, partition := range revoked {
			delete(
				c.assignments[topic],
				partition,
			)
		}

		if len(c.assignments[topic]) == 0 {
			delete(c.assignments, topic)
		}
	}
}

// AssignedPartitions returns a thread-safe snapshot
// of the currently assigned partitions.
func (c *Consumer) AssignedPartitions() []int32 {
	if c == nil {
		return nil
	}

	c.assignmentMu.RLock()
	defer c.assignmentMu.RUnlock()

	partitions := make(
		[]int32,
		0,
		len(c.assignments[c.topic]),
	)

	for partition := range c.assignments[c.topic] {
		partitions = append(partitions, partition)
	}

	sort.Slice(partitions, func(i, j int) bool {
		return partitions[i] < partitions[j]
	})

	return partitions
}
