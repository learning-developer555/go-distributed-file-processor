
# Kafka Consumer Architecture

## Overview

The Kafka consumer infrastructure provides reliable,
group-based consumption of file-processing events
using Go and franz-go.

## Features

- Configurable Kafka consumer groups
- Cooperative sticky partition balancing
- Manual synchronous offset commits
- JSON event deserialization
- Event schema and metadata validation
- Failed-event redelivery
- Context-based graceful shutdown
- Idempotent consumer shutdown
- Thread-safe partition assignment tracking
- Horizontal consumer scaling

## Event Processing Flow

1. Poll a Kafka record.
2. Deserialize the JSON payload.
3. Validate event fields and version.
4. Verify partition key and event headers.
5. Execute the application event handler.
6. Commit the offset after successful handling.
7. Release the rebalance block.
8. Continue consuming.

If validation, handling or offset commitment fails,
the consumer stops to prevent subsequent commits
from skipping an unsuccessful record.

## Delivery Semantics

The consumer is designed for at-least-once delivery.

A failure between successful application handling
and offset commitment can result in event redelivery.

Application-level idempotency is required.

Exactly-once processing is not guaranteed.

## Consumer Configuration

| Variable | Default |
|---|---|
| KAFKA_CONSUMER_GROUP | fileprocessor-workers |
| KAFKA_CONSUMER_CLIENT_ID | fileprocessor-consumer |
| KAFKA_CONSUMER_SESSION_TIMEOUT | 30s |
| KAFKA_CONSUMER_HEARTBEAT_INTERVAL | 3s |
| KAFKA_CONSUMER_REBALANCE_TIMEOUT | 60s |

The consumer also uses KAFKA_BROKERS and
KAFKA_JOBS_TOPIC.

Automatic offset commits are disabled.

## Integration Test Results

The consumer was tested against a local Kafka broker
running inside Docker.

Verified scenarios:

- Producer-to-consumer event delivery
- Successful offset commitment
- Consumer restart from committed offsets
- Failed-event redelivery
- Graceful shutdown
- Consumer group partition distribution
- Partition reassignment after consumer departure

### Consumer Group Test

- Kafka partitions: 3
- Initial consumers: 3
- Initial events: 30
- Events after consumer departure: 30
- Total unique committed events: 60
- Observed duplicate committed events: 0

| Consumer | Before Rebalance | After Rebalance | Total |
|---|---:|---:|---:|
| Consumer 1 | 10 | 20 | 30 |
| Consumer 2 | 10 | 10 | 20 |
| Consumer 3 | 10 | 0 | 10 |

Kafka package statement coverage: 87.0%.

These are local integration test results,
not production throughput benchmarks.

## Running Integration Tests

Create the dedicated test topics before running
the Kafka integration tests.

```bash
docker compose exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists \
  --topic file-processing.consumer-test \
  --partitions 1 --replication-factor 1 \
  --config retention.ms=86400000

docker compose exec -T kafka \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists \
  --topic file-processing.consumer-group-test \
  --partitions 3 --replication-factor 1 \
  --config retention.ms=86400000

export TEST_KAFKA_BROKERS=127.0.0.1:9092

go test -race -count=1 -timeout=5m ./internal/kafka
```

## Current Limitations

- The local Kafka deployment uses a single broker.
- Consumer handlers must respect context cancellation.
- Long-running file processing requires a durable
  handoff strategy.
- Application-level event deduplication is pending.
- Dead-letter queue handling is pending.
- Invalid events currently stop the consumer.
- The Kafka consumer is not yet connected to the
  production file-processing worker.
- Integration tests should not run concurrently
  against the same dedicated test topics.
