package kafka

import (
	"context"
	"reflect"
	"testing"
)

func TestConsumerPartitionAssignments(t *testing.T) {
	ctx := context.Background()

	consumer := &Consumer{
		topic: "test-topic",
		assignments: make(
			map[string]map[int32]struct{},
		),
	}

	consumer.onPartitionsAssigned(
		ctx,
		nil,
		map[string][]int32{
			"test-topic": {2, 0},
		},
	)

	expected := []int32{0, 2}

	if !reflect.DeepEqual(
		consumer.AssignedPartitions(),
		expected,
	) {
		t.Fatal("unexpected initial assignments")
	}

	// Cooperative balancing adds new assignments
	// without removing retained partitions.
	consumer.onPartitionsAssigned(
		ctx,
		nil,
		map[string][]int32{
			"test-topic": {1},
		},
	)

	expected = []int32{0, 1, 2}

	if !reflect.DeepEqual(
		consumer.AssignedPartitions(),
		expected,
	) {
		t.Fatal("unexpected incremental assignments")
	}

	consumer.onPartitionsRevoked(
		ctx,
		nil,
		map[string][]int32{
			"test-topic": {1},
		},
	)

	expected = []int32{0, 2}

	if !reflect.DeepEqual(
		consumer.AssignedPartitions(),
		expected,
	) {
		t.Fatal("unexpected assignments after revocation")
	}

	consumer.onPartitionsRevoked(
		ctx,
		nil,
		map[string][]int32{
			"test-topic": {0, 2},
		},
	)

	if len(consumer.AssignedPartitions()) != 0 {
		t.Fatal("expected no assigned partitions")
	}
}

func TestConsumerAssignmentSnapshot(t *testing.T) {
	consumer := &Consumer{
		topic: "test-topic",
		assignments: map[string]map[int32]struct{}{
			"test-topic": {
				0: {},
				1: {},
			},
		},
	}

	snapshot := consumer.AssignedPartitions()
	snapshot[0] = 999

	expected := []int32{0, 1}

	if !reflect.DeepEqual(
		consumer.AssignedPartitions(),
		expected,
	) {
		t.Fatal("snapshot modified internal state")
	}
}

func TestNilConsumerAssignments(t *testing.T) {
	var consumer *Consumer

	if len(consumer.AssignedPartitions()) != 0 {
		t.Fatal("expected no assigned partitions")
	}
}
