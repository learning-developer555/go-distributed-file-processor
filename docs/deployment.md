# Deployment and operations

The Compose deployment starts an API, worker, outbox publisher, and Kafka
dispatch consumer from the same non-root application image. It shares the
dependency stack in `docker-compose.yml`. The base file keeps its existing
container names for DevOps Manager. The overlay enables Kafka dispatch on
the API and publishes only the API port to the host.

## Deploy locally

Run from the repository root with Go, Docker Compose, Python 3, and the
PostgreSQL-enabled migration CLI available. Copy `.env.example` to `.env` for a
fresh checkout. Keep an existing `.env` and use its database credentials.

```sh
export DATABASE_URL='postgres://processor:localpassword@127.0.0.1:5432/fileprocessor?sslmode=disable'
bash scripts/deploy-local.sh
```

The script waits for the dependencies, applies migrations, creates the Kafka
topic, builds the application image, and starts the four processes. Stop any
terminal-launched copy that binds the same API port or uses the same worker
database and consumer group before starting the containerized app. If
`migrate` is elsewhere, set `MIGRATE_BIN`. For an existing database, check
backups and review pending migrations before deploying.

Run a smoke test and check the dispatch columns in PostgreSQL.

```sh
python3 scripts/benchmark_uploads.py testdata/sample-transactions.zip --records 3 --jobs 1 --concurrency 1
docker compose exec -T postgres psql -U processor -d fileprocessor -c \
  'SELECT status, requires_kafka_dispatch, dispatch_event_id, dispatched_at FROM jobs ORDER BY created_at DESC LIMIT 1;'
```

## Monitor the stack

```sh
docker compose -f docker-compose.yml -f docker-compose.app.yml \
  --profile monitoring up -d --no-deps prometheus grafana
```

Open [Grafana](http://localhost:3000/d/fileprocessor) and sign in with
`admin` / `local-demo-admin` for the local demo. Set
`FILEPROCESSOR_GRAFANA_PASSWORD` before startup to choose a different password.
[Prometheus](http://localhost:9090/targets) should show the API metrics target
as up after its first scrape. [Alerts](http://localhost:9090/alerts) cover
scrape failure, delayed outbox publication, stalled Kafka dispatch, and
increases in retained Kafka rejections. Delivery to an external alert receiver is outside this setup.

The dashboard combines data across workers using a bounded-time PostgreSQL
query. Active jobs and the outbox backlog are current snapshots. Job
outcomes and retries cover jobs **created** in the past hour. Duration is the
mean final attempt time for successful jobs in that cohort, excluding time
spent in the queue and previous attempts. These snapshots are Prometheus
gauges. The rejection count reflects rows currently retained in PostgreSQL.

For a terminal-launched API, set `METRICS_ADDR=127.0.0.1:9091` to expose
`/metrics` separately from the public API listener. The Compose overlay exposes
this endpoint only on its internal network.

## Recover and stop

- **Kafka unavailable.** Check the publisher logs and the oldest outbox event
  gauge. Pending events stay in PostgreSQL. When Kafka returns, the publisher
  retries. The containerized consumer restarts if it exits on a transient
  failure. Keep the consumer group stable.
- **Rejected record.** Inspect the quarantine entry and reconcile it using
  the [consumer runbook](kafka-consumer.md#inspect-and-recover-rejected-events).
- **Worker exits mid-job.** Inspect the worker logs. Another worker can recover
  the job after its lease expires. Keep the PostgreSQL and object storage
  volumes available.
- **Application rollback.** Redeploy the previous compatible image. Verify
  worker and dispatch compatibility before rolling back across a schema
  change. Back up data before a destructive migration rollback.

Read logs or stop only the application and monitoring processes while
leaving the DevOps Manager dependency containers and their volumes intact.

```sh
docker compose -f docker-compose.yml -f docker-compose.app.yml logs --tail 100 api worker outbox-publisher kafka-consumer
docker compose -f docker-compose.yml -f docker-compose.app.yml --profile monitoring \
  stop api worker outbox-publisher kafka-consumer prometheus grafana
```

## Production boundary

This deployment is intended for local evaluation. An internet-facing deployment
would need authenticated access and TLS, managed secrets, and tested backup
and restore procedures. The single Kafka broker and local storage volumes do
not provide high availability. The workflow exercises deployment in CI
without deploying to a shared environment.
