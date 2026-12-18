#!/usr/bin/env bash
# Local development only. Requires the API and outbox publisher to be running.
set -euo pipefail

cd "$(dirname "$0")/.."
API_URL="${API_URL:-http://127.0.0.1:8080}"
DB_USER="${OUTBOX_TEST_DB_USER:-processor}"
DB_NAME="${OUTBOX_TEST_DB_NAME:-fileprocessor}"
ZIP="${1:-testdata/sample-transactions.zip}"
response="$(mktemp)"
record="$(mktemp)"
restore_kafka=0

cleanup() {
    if [ "$restore_kafka" -eq 1 ]; then
        echo "Restoring Kafka..."
        docker compose start kafka || echo "Please run docker compose start kafka manually."
    fi
    rm -f "$response" "$record"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

sql() {
    docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U "$DB_USER" -d "$DB_NAME" -tA -c "$1"
}

test -f "$ZIP"
curl --fail --silent --show-error --max-time 10 "$API_URL/health" >/dev/null
if ! docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --list >/dev/null; then
    echo "Kafka must be running before the test."
    exit 1
fi

echo "Stopping Kafka (local test broker)..."
restore_kafka=1
docker compose stop kafka

echo "Uploading while Kafka is stopped..."
curl --fail --silent --show-error --max-time 30 \
    -F "file=@$ZIP" "$API_URL/api/v1/files/upload" >"$response"
JOB_ID="$(python3 - "$response" <<'PY'
import json, sys, uuid
with open(sys.argv[1]) as f:
    print(uuid.UUID(json.load(f)["job"]["id"]))
PY
)"
echo "API accepted upload: job=$JOB_ID"

echo "Waiting for a persisted publication error..."
deadline=$((SECONDS + 150))
while [ "$SECONDS" -lt "$deadline" ]; do
    state="$(sql "SELECT status || '|' || attempt_count || '|' || (last_error IS NOT NULL)::text
        FROM outbox_events WHERE job_id = '$JOB_ID'")"
    echo "Outbox: ${state:-not found}"
    if [[ "$state" == PENDING\|*\|true ]]; then
        break
    fi
    if [[ "$state" == PUBLISHED\|* ]]; then
        echo "Unexpected publication while Kafka was stopped."
        exit 1
    fi
    sleep 1
done
if [[ "$state" != PENDING\|*\|true ]]; then
    echo "No persisted retry observed. Check outbox publisher logs."
    exit 1
fi

event_id="$(sql "SELECT event_id FROM outbox_events WHERE job_id = '$JOB_ID'")"
echo "Durable event survived broker outage: $event_id"
docker compose start kafka
restore_kafka=0

echo "Waiting for the same event to be published..."
deadline=$((SECONDS + 210))
state=""
while [ "$SECONDS" -lt "$deadline" ]; do
    state="$(sql "SELECT status || '|' || attempt_count FROM outbox_events WHERE event_id = '$event_id'")"
    echo "Outbox: ${state:-not found}"
    if [[ "$state" == PUBLISHED\|* ]]; then
        break
    fi
    sleep 2
done
if [[ "$state" != PUBLISHED\|* ]] || [ "${state#*|}" -lt 2 ]; then
    echo "Expected publication after a retry. Check publisher logs."
    exit 1
fi

metadata="$(sql "SELECT topic || '|' || kafka_partition || '|' || kafka_offset
    FROM outbox_events WHERE event_id = '$event_id' AND status = 'PUBLISHED'")"
IFS='|' read -r topic partition offset <<<"$metadata"
echo "Acknowledged: topic=$topic partition=$partition offset=$offset"

docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic "$topic" --partition "$partition" \
    --offset "$offset" --max-messages 1 --timeout-ms 15000 --property print.key=true >"$record"
python3 - "$record" "$event_id" "$JOB_ID" <<'PY'
import json, sys
with open(sys.argv[1]) as f:
    key, body = f.read().strip().split("\t", 1)
payload = json.loads(body)
assert key == sys.argv[3], "Kafka key mismatch"
assert payload["event_id"] == sys.argv[2], "Event ID changed"
assert payload["job_id"] == sys.argv[3], "Job ID mismatch"
assert payload["event_type"] == "file.uploaded"
assert payload["event_version"] == 1
print("PASS: the original durable event was delivered after Kafka recovered.")
PY

sql "SELECT event_id, status, attempt_count, kafka_partition, kafka_offset FROM outbox_events WHERE job_id = '$JOB_ID'"
echo "Job ID: $JOB_ID"
echo "Outbox event ID: $event_id"
echo "Outage test completed; Kafka is running. Test job retained for inspection."
