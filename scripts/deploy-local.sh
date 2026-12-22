#!/usr/bin/env bash
# Run from the repository root with the local .env configured.
set -euo pipefail

: "${DATABASE_URL:?Set DATABASE_URL to the PostgreSQL application database URL}"
compose=(docker compose -f docker-compose.yml -f docker-compose.app.yml)
migrate_bin="${MIGRATE_BIN:-$(command -v migrate || printf '%s/bin/migrate' "$(go env GOPATH)")}"
topic=$("${compose[@]}" config --format json | python3 -c \
  'import json, sys; print(json.load(sys.stdin)["services"]["api"]["environment"]["KAFKA_JOBS_TOPIC"])')

"${compose[@]}" up -d --wait postgres redis minio kafka
"$migrate_bin" -path migrations -database "$DATABASE_URL" up
"${compose[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic "$topic" --partitions 3 --replication-factor 1
"${compose[@]}" build api
"${compose[@]}" up -d --no-deps --no-build --wait api worker outbox-publisher kafka-consumer
