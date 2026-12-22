# Distributed File Processor

A Go backend that accepts ZIP files containing JSON Lines transaction records,
validates them in parallel, and stores the results in PostgreSQL. Large uploads
are processed asynchronously. The caller gets a job ID and can poll for status
and record counts while independent workers process jobs in the background.

The project demonstrates a reliable handoff from an HTTP request to a Kafka
consumer and a pool of workers. The main design challenge is keeping jobs
recoverable when the broker, a publisher, or a worker becomes unavailable.

## Architecture

```mermaid
flowchart LR
    Client -->|Upload ZIP| API[Go HTTP API]
    API -->|Store ZIP| Storage[S3-compatible storage]
    API -->|Write job and outbox together| DB[(PostgreSQL)]
    DB -->|Read pending events| Relay[Outbox publisher]
    Relay -->|Publish upload event| Kafka[Kafka]
    Kafka --> Consumer[Dispatch consumer]
    Consumer -->|Record dispatch or rejection| DB
    DB -->|Claim job with lease| Worker[Go workers]
    Storage -->|Stream ZIP| Worker
    Worker -->|Write results and job status| DB
    Client -->|Poll job status| API

    subgraph Monitoring
        Prometheus[Prometheus]
        Grafana[Grafana dashboard]
        Grafana -->|Query metrics| Prometheus
    end
    Prometheus -.->|Scrape metrics| API
```

The API exposes PostgreSQL-backed job and dispatch metrics on a separate
listener. Prometheus scrapes that endpoint and evaluates alert rules. Grafana
queries Prometheus to show job outcomes, processing time, and dispatch delays.

- **Transactional outbox.** The API writes the job and its upload event in one
  PostgreSQL transaction. The publisher retries delivery after a Kafka outage.
- **At-least-once delivery.** The consumer commits the Kafka offset after
  PostgreSQL records dispatch. Redelivery preserves the original dispatch and
  any active worker lease. Permanently rejected events are saved for review.
- **Recoverable workers.** Workers claim jobs with PostgreSQL row locks and
  leases, renew ownership with heartbeats, and retry failed attempts. Lease
  tokens prevent stale workers from writing after ownership changes.
- **Streaming validation.** Workers read ZIP entries incrementally, validate
  JSON Lines records concurrently, and persist results in batches.

**Stack:** Go, Gin, PostgreSQL, Kafka, S3-compatible storage, Redis, Docker Compose.
PostgreSQL holds jobs, leases, dispatch records, and processing results. Redis is
wired into the API health checks.

## Run the demo locally

You need Go 1.26.1 or newer, Docker with Compose, the `golang-migrate` CLI with
PostgreSQL support, and `curl`. Run the commands from the repository root. The
example credentials are for an isolated local demo.

For a fresh checkout, copy the example configuration. If you already have a
local `.env`, keep it and use its PostgreSQL credentials in the migration URL.

```sh
cp .env.example .env
docker compose up -d --wait

export PATH="$(go env GOPATH)/bin:$PATH"
export DATABASE_URL='postgres://processor:localpassword@127.0.0.1:5432/fileprocessor?sslmode=disable'
migrate -path migrations -database "$DATABASE_URL" up
```

Create the jobs topic. Kafka topic auto-creation is disabled in Compose.

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic file-processing.jobs --partitions 3 --replication-factor 1
```

Start each process in a separate terminal from the repo root.

| Process | Command |
| --- | --- |
| Worker | `go run ./cmd/worker` |
| Outbox publisher | `go run ./cmd/outbox-publisher` |
| Kafka dispatch consumer | `go run ./cmd/kafka-consumer` |
| HTTP API | `REQUIRE_KAFKA_DISPATCH=true go run ./cmd/api` |

The inline flag makes new demo jobs wait for durable Kafka dispatch. Once the
services are running, upload the bundled sample.

```sh
curl --fail-with-body -sS \
  -F 'file=@testdata/sample-transactions.zip' \
  http://localhost:8080/api/v1/files/upload
```

Copy the returned `job.id` and check its status.

```sh
JOB_ID='paste-job-id-here'
curl --fail-with-body -sS "http://localhost:8080/api/v1/jobs/$JOB_ID"
```

The upload returns HTTP `202 Accepted`. Once processing finishes, the sample
job shows `COMPLETED`, three processed records, and zero failures.

| Method | Route | Purpose |
| --- | --- | --- |
| `POST` | `/api/v1/files/upload` | Accept a ZIP in multipart field `file` and return a job ID |
| `GET` | `/api/v1/jobs/:id` | Return job status and record counts |
| `GET` | `/health`, `/health/db`, `/health/redis` | Check API and dependency health |

## Monitoring, benchmarks, and deployment

- [Deployment and operations guide](docs/deployment.md) walks through deploying
  all four binaries with Docker Compose and bringing up Prometheus and Grafana.
- [Performance guide](docs/performance.md) includes a repeatable 120,000-record
  workload. On one local baseline, moving from one to two worker processes
  raised throughput from 20,634 to 27,970 records per second.
- [GitHub Actions workflow](.github/workflows/ci.yml) runs Go checks and an
  end-to-end smoke test of the containerized app.

## Tests and design notes

```sh
go test ./...
go vet ./...
go build ./...
```

The default test run skips cases that need live services when their connection
settings are unset. For the full suite, create a **dedicated empty test
database** once, apply the migrations, and [create the consumer test
topics](docs/kafka-consumer.md#running-integration-tests).

```sh
docker compose exec -T postgres createdb -U processor fileprocessor_test
export TEST_DATABASE_URL='postgres://processor:localpassword@127.0.0.1:5432/fileprocessor_test?sslmode=disable'
migrate -path migrations -database "$TEST_DATABASE_URL" up

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic file-processing.integration-test --partitions 3 --replication-factor 1
export TEST_KAFKA_BROKERS=127.0.0.1:9092
go test -race -p 1 -count=1 -timeout=5m ./...
```

- [Transactional outbox and broker-outage test](docs/transactional-outbox.md)
- [Kafka consumer, worker dispatch, and rejection recovery](docs/kafka-consumer.md)

The live suite runs packages serially because integration fixtures share the
dedicated test database.

The Compose stack is a local development environment with a single Kafka broker.
Production deployment, alerting, and automatic replay of rejected events are
outside the demonstrated scope.
