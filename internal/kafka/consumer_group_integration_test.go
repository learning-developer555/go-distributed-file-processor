package kafka

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
)

const consumerGroupTestTopic = "file-processing.consumer-group-test"

type groupTestMember struct {
	consumer *Consumer
	cancel   context.CancelFunc
	done     chan struct{}
	err      error
}

type groupTestTracker struct {
	mu        sync.Mutex
	expected  map[uuid.UUID]struct{}
	received  map[uuid.UUID]int
	consumers map[int]int
}

func newGroupTestTracker() *groupTestTracker {
	return &groupTestTracker{
		expected:  make(map[uuid.UUID]struct{}),
		received:  make(map[uuid.UUID]int),
		consumers: make(map[int]int),
	}
}

func (tr *groupTestTracker) expect(id uuid.UUID) {
	tr.mu.Lock()
	defer tr.mu.Unlock()

	tr.expected[id] = struct{}{}
}

func (tr *groupTestTracker) record(
	id uuid.UUID,
	consumerID int,
) {
	tr.mu.Lock()
	defer tr.mu.Unlock()

	// Ignore historical records belonging to
	// previous integration test executions.
	if _, exists := tr.expected[id]; !exists {
		return
	}

	tr.received[id]++
	tr.consumers[consumerID]++
}

func (tr *groupTestTracker) snapshot() (
	int,
	int,
	map[int]int,
) {
	tr.mu.Lock()
	defer tr.mu.Unlock()

	duplicates := 0

	for _, count := range tr.received {
		if count > 1 {
			duplicates += count - 1
		}
	}

	distribution := make(map[int]int)

	for id, count := range tr.consumers {
		distribution[id] = count
	}

	return len(tr.received), duplicates, distribution
}

func startGroupTestMember(
	t *testing.T,
	ctx context.Context,
	cfg config.KafkaConsumerConfig,
	id int,
	tracker *groupTestTracker,
) *groupTestMember {
	t.Helper()

	cfg.ClientID = fmt.Sprintf(
		"group-test-consumer-%d",
		id,
	)

	consumer, err := NewConsumer(ctx, cfg)
	if err != nil {
		t.Fatalf("create consumer %d: %v", id, err)
	}

	memberCtx, cancel := context.WithCancel(ctx)

	member := &groupTestMember{
		consumer: consumer,
		cancel:   cancel,
		done:     make(chan struct{}),
	}

	go func() {
		defer close(member.done)
		defer consumer.Close()

		for memberCtx.Err() == nil {
			var handledID uuid.UUID

			processed, err := consumer.ProcessNext(
				memberCtx,
				func(
					ctx context.Context,
					event *events.JobEvent,
				) error {
					handledID = event.EventID
					return nil
				},
			)

			if err != nil {
				if memberCtx.Err() == nil {
					member.err = err
				}

				return
			}

			// Count only events whose offset
			// commitment succeeded.
			if processed {
				tracker.record(handledID, id)
			}
		}
	}()

	return member
}

func stopGroupTestMember(
	t *testing.T,
	member *groupTestMember,
) {
	t.Helper()

	member.cancel()

	select {
	case <-member.done:
		if member.err != nil {
			t.Errorf("consumer failed: %v", member.err)
		}

	case <-time.After(20 * time.Second):
		t.Error("consumer did not stop within timeout")
	}
}

func waitForGroupTestCondition(
	t *testing.T,
	ctx context.Context,
	description string,
	condition func() bool,
) {
	t.Helper()

	ticker := time.NewTicker(
		100 * time.Millisecond,
	)
	defer ticker.Stop()

	for {
		if condition() {
			return
		}

		select {
		case <-ctx.Done():
			t.Fatalf(
				"timeout waiting for %s: %v",
				description,
				ctx.Err(),
			)

		case <-ticker.C:
		}
	}
}

func groupTestAssignmentsReady(
	members []*groupTestMember,
) bool {
	assigned := make(map[int32]bool)

	for _, member := range members {
		select {
		case <-member.done:
			return false
		default:
		}

		partitions :=
			member.consumer.AssignedPartitions()

		if len(partitions) == 0 {
			return false
		}

		for _, partition := range partitions {
			if partition < 0 || partition > 2 {
				return false
			}

			if assigned[partition] {
				return false
			}

			assigned[partition] = true
		}
	}

	return len(assigned) == 3
}

// Publish exactly ten events to each partition.
//
// Manual partitioning is used only by this test
// to make partition distribution deterministic.
func publishGroupTestEvents(
	t *testing.T,
	ctx context.Context,
	producer *kgo.Client,
	tracker *groupTestTracker,
) {
	t.Helper()

	for partition := int32(0); partition < 3; partition++ {
		for i := 0; i < 10; i++ {
			event := newTestEvent(t)

			record, err := buildRecord(
				consumerGroupTestTopic,
				event,
			)
			if err != nil {
				t.Fatal(err)
			}

			record.Partition = partition

			tracker.expect(event.EventID)

			if err := producer.ProduceSync(
				ctx,
				record,
			).FirstErr(); err != nil {
				t.Fatalf(
					"publish to partition %d: %v",
					partition,
					err,
				)
			}
		}
	}
}

func TestConsumerGroupDistributionAndRebalance(
	t *testing.T,
) {
	producerCfg, consumerCfg :=
		consumerIntegrationConfigs(t)

	consumerCfg.Topic = consumerGroupTestTopic

	ctx, cancel := context.WithTimeout(
		context.Background(),
		3*time.Minute,
	)
	defer cancel()

	producer, err := kgo.NewClient(
		kgo.SeedBrokers(producerCfg.Brokers...),
		kgo.ClientID("group-test-producer"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(
			kgo.ManualPartitioner(),
		),
		kgo.RecordDeliveryTimeout(
			10*time.Second,
		),
		kgo.AllowIdempotentProduceCancellation(),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	if err := producer.Ping(ctx); err != nil {
		t.Fatal(err)
	}

	tracker := newGroupTestTracker()

	members := make([]*groupTestMember, 0, 3)

	defer func() {
		for _, member := range members {
			stopGroupTestMember(t, member)
		}
	}()

	for id := 1; id <= 3; id++ {
		member := startGroupTestMember(
			t,
			ctx,
			consumerCfg,
			id,
			tracker,
		)

		members = append(members, member)
	}

	// Stage 1: Wait for all three consumers
	// to own distinct partitions.
	waitForGroupTestCondition(
		t,
		ctx,
		"initial partition assignments",
		func() bool {
			return groupTestAssignmentsReady(members)
		},
	)

	for i, member := range members {
		t.Logf(
			"consumer %d initial partitions: %v",
			i+1,
			member.consumer.AssignedPartitions(),
		)
	}

	// Stage 2: Publish and consume 30 events.
	publishGroupTestEvents(
		t,
		ctx,
		producer,
		tracker,
	)

	waitForGroupTestCondition(
		t,
		ctx,
		"initial 30 committed events",
		func() bool {
			count, _, _ := tracker.snapshot()
			return count == 30
		},
	)

	count, duplicates, initial :=
		tracker.snapshot()

	if duplicates != 0 {
		t.Fatalf(
			"unexpected duplicate deliveries: %d",
			duplicates,
		)
	}

	for id := 1; id <= 3; id++ {
		if initial[id] != 10 {
			t.Fatalf(
				"consumer %d: expected 10 events, got %d",
				id,
				initial[id],
			)
		}
	}

	t.Logf(
		"initial distribution: total=%d consumers=%v",
		count,
		initial,
	)

	// Stage 3: Shut down consumer 3.
	stopGroupTestMember(t, members[2])

	t.Log("consumer 3 stopped")

	activeMembers := members[:2]

	waitForGroupTestCondition(
		t,
		ctx,
		"partition reassignment",
		func() bool {
			return groupTestAssignmentsReady(
				activeMembers,
			)
		},
	)

	for i, member := range activeMembers {
		t.Logf(
			"consumer %d reassigned partitions: %v",
			i+1,
			member.consumer.AssignedPartitions(),
		)
	}

	// Stage 4: Publish another 30 events.
	publishGroupTestEvents(
		t,
		ctx,
		producer,
		tracker,
	)

	waitForGroupTestCondition(
		t,
		ctx,
		"all 60 committed events",
		func() bool {
			count, _, _ := tracker.snapshot()
			return count == 60
		},
	)

	// Stop all remaining consumers before
	// inspecting the final counters.
	for _, member := range activeMembers {
		stopGroupTestMember(t, member)
	}

	count, duplicates, final :=
		tracker.snapshot()

	if count != 60 {
		t.Fatalf("expected 60 events, got %d", count)
	}

	if duplicates != 0 {
		t.Fatalf(
			"unexpected duplicate deliveries: %d",
			duplicates,
		)
	}

	if final[3] != initial[3] {
		t.Fatal("stopped consumer processed more events")
	}

	if final[1] <= initial[1] ||
		final[2] <= initial[2] {
		t.Fatal("both active consumers must process new events")
	}

	t.Logf(
		"final distribution: total=%d consumers=%v duplicates=%d",
		count,
		final,
		duplicates,
	)

	t.Log("consumer group rebalance verified successfully")
}
