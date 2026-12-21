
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

## Run the dispatch consumer

Apply migrations 000006 and 000007 to the application database with the normal migration
runner before starting upgraded API and worker binaries. Apply it separately
to the dedicated test database before running PostgreSQL integration tests.

1. Upgrade all workers so every claim honors the dispatch requirement.
2. Run the outbox publisher and dispatch consumer in separate processes with the
   same jobs topic as the API. Use a stable consumer group dedicated to dispatch.

   ```bash
   go run ./cmd/outbox-publisher
   ```

   ```bash
   go run ./cmd/kafka-consumer
   ```

3. Set `REQUIRE_KAFKA_DISPATCH=true` in the API environment and restart the API.
   Existing jobs retain their original eligibility. New uploads wait for the
   consumer to record dispatch before any worker can claim them.

PostgreSQL commits the event ID and dispatch timestamp before Kafka commits its
offset. A restart between those commits can redeliver the event. Replaying the
same event leaves the dispatch timestamp, worker lease and attempts intact.
The dispatch authorization survives job retries and expired-lease recovery.

If Kafka is unavailable, gated jobs remain pending while the outbox retains their
events for publication. If the consumer exits on a transient failure, restart it
with the same group after connectivity recovers. The dispatch consumer saves
invalid records, events for missing jobs, and dispatch conflicts in
`kafka_rejections` before committing their offsets. If saving the rejection
fails, the offset stays uncommitted for redelivery. Kafka offsets are scoped
to the consumer group, topic, and partition. A new group reads from the
earliest retained offset.

### Inspect and recover rejected events

```sql
SELECT rejected_at, consumer_group, topic, partition_id, record_offset,
       reason, payload_bytes, encode(record_key, 'escape') AS record_key
FROM kafka_rejections
ORDER BY rejected_at DESC
LIMIT 25;
```

Use the record key to locate the job and its outbox entry in PostgreSQL.
Review the stored payload if needed. The table retains up to 64 KiB of the
payload and 1 KiB of the key. It stores the original payload size separately.

For a recoverable job, fix the underlying issue, then republish its
authoritative outbox event through the normal publisher with the original event
ID, job key, and event headers. This produces a new Kafka offset. Re-delivery
of a previously dispatched event is safe. A dispatch conflict requires
reconciling the job's recorded event ID with its PostgreSQL outbox entry before
republishing. Keep the rejection row for investigation. There is no automatic
replay or retention policy.


Disabling the API flag affects future uploads only. Keep the dispatch consumer
running until previously gated jobs have been handed off. Keep migrations 000006 and 000007
in place while running the upgraded binaries.

### Verify the handoff locally

With the integration test topic provisioned, the dedicated test database empty
and migrated, and `TEST_DATABASE_URL` and `TEST_KAFKA_BROKERS` set, run:

```bash
go test -v -count=1 ./internal/repository -run '^TestOutboxKafkaRoundTrip$'
```

This checks publication, claim eligibility before and after dispatch, and
Kafka redelivery after a simulated interruption between the two commits.
