
#!/usr/bin/env bash

set -euo pipefail

WORKER_PID="${1:?Usage: $0 WORKER_PID}"

API_URL="http://localhost:8080"
ZIP_FILE="testdata/crash-recovery.zip"

CRASH_THRESHOLD=10000
EXPECTED_TOTAL=500000
MAX_CHECKS=120

RESPONSE_FILE=$(mktemp)
trap 'rm -f "$RESPONSE_FILE"' EXIT

query_db() {
    docker compose exec -T postgres psql \
        -U processor \
        -d fileprocessor \
        -v ON_ERROR_STOP=1 \
        -tA \
        -P pager=off \
        -c "$1"
}

# Verify that the supplied PID is numeric.
if [[ ! "$WORKER_PID" =~ ^[0-9]+$ ]]; then
    echo "Invalid worker PID"
    exit 1
fi

# Verify that the worker process exists.
if ! kill -0 "$WORKER_PID" 2>/dev/null; then
    echo "Worker process is not running"
    exit 1
fi

WORKER_COMMAND=$(ps -p "$WORKER_PID" -o command=)

if [[ "$WORKER_COMMAND" != "./bin/fileprocessor-worker" ]]; then
    echo "PID does not belong to the expected worker"
    echo "Actual command: $WORKER_COMMAND"
    exit 1
fi

WORKER_ID=$(query_db "
    SELECT worker_id
    FROM jobs
    WHERE status = 'PROCESSING'
      AND worker_id LIKE '%-${WORKER_PID}-%';
")

if [[ -n "$WORKER_ID" ]]; then
    echo "Worker is already processing another job"
    exit 1
fi

if [[ ! -f "$ZIP_FILE" ]]; then
    echo "Test ZIP file not found: $ZIP_FILE"
    exit 1
fi

echo "========================================"
echo "Automated Worker Crash Simulation"
echo "========================================"
echo "Worker PID: $WORKER_PID"
echo "Crash threshold: $CRASH_THRESHOLD records"
echo "Test file: $ZIP_FILE"
echo ""

echo "Uploading test ZIP..."

curl --fail --silent --show-error \
    -X POST \
    -F "file=@${ZIP_FILE}" \
    "${API_URL}/api/v1/files/upload" \
    > "$RESPONSE_FILE"

JOB_ID=$(python3 -c '
import json
import sys
import uuid

with open(sys.argv[1]) as f:
    print(uuid.UUID(json.load(f)["job"]["id"]))
' "$RESPONSE_FILE")

echo "Job ID: $JOB_ID"
echo "Monitoring job progress..."
echo ""

for ((i=1; i<=MAX_CHECKS; i++)); do

    RESULT=$(query_db "
        SELECT
            j.status,
            j.attempt_count,
            COALESCE(j.worker_id, ''),
            (SELECT COUNT(*)
             FROM transactions t
             WHERE t.job_id = j.id),
            (SELECT COUNT(*)
             FROM failed_records f
             WHERE f.job_id = j.id)
        FROM jobs j
        WHERE j.id = '$JOB_ID';
    ")

    IFS='|' read -r STATUS ATTEMPT OWNER VALID INVALID \
        <<< "$RESULT"

    TOTAL=$((VALID + INVALID))

    echo "Status=$STATUS Attempt=$ATTEMPT Valid=$VALID Invalid=$INVALID Total=$TOTAL"

    if [[ "$STATUS" == "COMPLETED" ]]; then
        echo "Job completed before crash trigger."
        echo "Crash test is inconclusive."
        exit 1
    fi

    if [[ "$STATUS" == "FAILED" ]]; then
        echo "Job failed before crash trigger."
        exit 1
    fi

    if [[ "$STATUS" == "PROCESSING" ]] &&
       [[ "$ATTEMPT" == "1" ]] &&
       [[ "$OWNER" == *"-${WORKER_PID}-"* ]] &&
       (( TOTAL >= CRASH_THRESHOLD )) &&
       (( TOTAL < EXPECTED_TOTAL )); then

        echo ""
        echo "Partial persistence detected."
        echo "Committed records: $TOTAL"
        echo "Current owner: $OWNER"

        # Recheck the process before termination.
        CURRENT_COMMAND=$(ps -p "$WORKER_PID" -o command=)

        if [[ "$CURRENT_COMMAND" != "./bin/fileprocessor-worker" ]]; then
            echo "Worker identity changed. Aborting."
            exit 1
        fi

        echo "Terminating Worker A..."

        kill -9 "$WORKER_PID"

        echo ""
        echo "SIGKILL sent successfully."
        echo "Job ID: $JOB_ID"
        echo "Observed valid records: $VALID"
        echo "Observed rejected records: $INVALID"
        echo "Observed total records: $TOTAL"

        echo "$JOB_ID" > /tmp/fileprocessor-crashed-job-id

        echo ""
        echo "Start Worker B to begin recovery."

        exit 0
    fi

    sleep 0.5

done

echo "Monitoring timeout reached."
echo "No worker was terminated."
exit 1
