# Transactional outbox

The upload API writes the ZIP to object storage and then atomically inserts the
job and immutable `file.uploaded` event into PostgreSQL. The API returns HTTP 202
after that transaction commits, without contacting Kafka.

```mermaid
flowchart LR
    C[Client] --> A[Upload API]
    A --> S[S3-compatible storage]
    A --> T[PostgreSQL transaction]
    T --> J[Jobs]
    T --> O[Outbox events]
    O --> R[Outbox publisher]
    R --> K[Kafka jobs topic]
    R --> O
    K --> D[Dispatch consumer]
    D --> J
    J --> W[Workers]
```

## Delivery semantics

- PostgreSQL holds job and dispatch state. When Kafka dispatch is enabled, new
  jobs become eligible for worker claims after the consumer records dispatch.
  See the [Kafka consumer guide](kafka-consumer.md) for rollout and recovery.
- Publishers claim one ready event with `FOR UPDATE SKIP LOCKED` and a unique
  lease token. Broker I/O takes place outside the database transaction.
- A confirmed acknowledgement stores its partition and offset. Finalization
  and retry operations reject stale or expired tokens.
- Unconfirmed publications are retried with bounded exponential delay
  (5, 10, 20, 40, 60 seconds, then 60 seconds). There is no fixed retry limit
  or silent discard. Malformed payloads also remain visible for remediation.
- After a publisher crashes, an expired lease can be reclaimed. The same
  event ID, payload, key, and destination are reused.
- Kafka delivery is **at least once**, not exactly once: a broker may acknowledge
  an event before the relay crashes or loses its database connection. Replaying
  that event can create another Kafka record. Consumers must deduplicate by event
  ID and enforce job ownership. Kafka producer idempotence alone does not close
  this cross-system gap.
- Object storage and PostgreSQL are not one transaction. An orphan object can
  remain if DB persistence cannot be confirmed; the existing reconciliation
  policy avoids removing a possibly committed upload.
- Old jobs are not backfilled by migration 5. Existing published event history
  is retained; deleting a job with an outbox row is restricted by the FK.
  Retention/archival and alerting on an aging outbox backlog are future work.
- This local Kafka deployment has one broker; it is not a highly available cluster.

## Local setup

From the repository root with the existing `.env`, Kafka topics, Docker Compose
services, and dedicated empty test database configured:

```bash
export PATH="$(go env GOPATH)/bin:$PATH"
docker compose up -d
export DATABASE_URL="postgres://processor:localpassword@127.0.0.1:5432/fileprocessor?sslmode=disable"
export TEST_DATABASE_URL="postgres://processor:localpassword@127.0.0.1:5432/fileprocessor_test?sslmode=disable"
export TEST_KAFKA_BROKERS=127.0.0.1:9092
migrate -path migrations -database "$DATABASE_URL" up
migrate -path migrations -database "$TEST_DATABASE_URL" up
go test -race -p 1 -count=1 ./...
go build ./...
go vet ./...
```

The example DSNs are local development values only; use your own configuration
if different. Never point integration tests at a non-test database. Migration
rollback drops the outbox table and its delivery history. Do not roll it back
while the new API or relay is in use.

Restart the API after applying the migration:

```bash
go run ./cmd/api
```

In a second terminal run the relay:

```bash
go run ./cmd/outbox-publisher
```

The existing worker is optional for the outbox test. Run it in a third terminal
to process jobs as before: `go run ./cmd/worker`.

## Broker outage smoke test

With the API and relay running, execute from another terminal:

```bash
bash scripts/test_outbox_outage.sh
```

This deliberately stops and restarts the **local** Kafka container. It verifies
an upload was accepted while Kafka was down, observes a durable scheduled
retry, waits for the event to reach PUBLISHED after Kafka recovers, and reads
the exact acknowledged Kafka record to compare event/job identity. The test
does not stop PostgreSQL, remove volumes, or delete the test job. If the script
is interrupted while Kafka is stopped it attempts to restore the broker.

Inspect the outbox without changing data:

```bash
docker compose exec -T postgres psql -U processor -d fileprocessor -P pager=off \
  -c "SELECT event_id, job_id, status, attempt_count, kafka_partition, kafka_offset, last_error FROM outbox_events ORDER BY created_at DESC LIMIT 10;"
```
