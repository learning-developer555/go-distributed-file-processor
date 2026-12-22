#!/usr/bin/env python3
"""Measure completed jobs through the HTTP API using a repeatable ZIP workload."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import json
import math
from pathlib import Path
import statistics
import subprocess
import time
from urllib.request import urlopen


def run_job(base_url, archive, expected_records, expected_failed, timeout, poll_interval):
    started = time.monotonic()
    response = subprocess.run(
        [
            "curl", "--fail-with-body", "--silent", "--show-error",
            "--max-time", str(timeout), "--form", f"file=@{archive}",
            f"{base_url}/api/v1/files/upload",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    job_id = json.loads(response.stdout)["job"]["id"]
    while (remaining := timeout - (time.monotonic() - started)) > 0:
        with urlopen(f"{base_url}/api/v1/jobs/{job_id}", timeout=min(10, remaining)) as status:
            job = json.load(status)
        if job["status"] == "FAILED":
            raise RuntimeError(f"job {job_id} failed: {job.get('error_message')}")
        if job["status"] == "COMPLETED":
            actual = job["total_records"], job["processed_records"], job["failed_records"]
            expected = expected_records, expected_records - expected_failed, expected_failed
            if actual != expected or job["attempt_count"] != 1:
                raise RuntimeError(f"job {job_id}: counts={actual}, expected={expected}, attempts={job['attempt_count']}")
            worker_time = datetime.fromisoformat(job["completed_at"]) - datetime.fromisoformat(job["started_at"])
            return time.monotonic() - started, worker_time.total_seconds()
        time.sleep(min(poll_interval, remaining))
    raise TimeoutError(f"job {job_id} did not complete within {timeout} seconds")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("--url", default="http://127.0.0.1:8080")
    parser.add_argument("--records", type=int, required=True, help="expected record count per upload")
    parser.add_argument("--failed-records", type=int, default=0, help="expected invalid records per upload")
    parser.add_argument("--jobs", type=int, default=4)
    parser.add_argument("--concurrency", type=int, default=2)
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--poll-interval", type=float, default=0.15)
    args = parser.parse_args()
    if not args.archive.is_file():
        parser.error("archive must be an existing file")
    if args.records < 1 or not 0 <= args.failed_records <= args.records:
        parser.error("expected record and failure counts are inconsistent")
    if min(args.jobs, args.concurrency, args.timeout, args.poll_interval) <= 0:
        parser.error("jobs, concurrency, timeout and poll interval must be positive")

    def run_one(_):
        return run_job(args.url.rstrip("/"), args.archive.resolve(), args.records,
                       args.failed_records, args.timeout, args.poll_interval)

    started = time.monotonic()
    try:
        with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            results = list(pool.map(run_one, range(args.jobs)))
    except subprocess.CalledProcessError as err:
        parser.exit(1, f"upload failed: {err.stderr or err.stdout or err}\n")
    except (OSError, ValueError, KeyError, RuntimeError) as err:
        parser.exit(1, f"benchmark failed: {err}\n")

    wall_time = time.monotonic() - started
    latencies = sorted(result[0] for result in results)
    print(json.dumps({
        "jobs_completed": len(results),
        "records_checked": args.jobs * args.records,
        "records_rejected": args.jobs * args.failed_records,
        "concurrency": args.concurrency,
        "wall_seconds": round(wall_time, 3),
        "records_per_second": round(args.jobs * args.records / wall_time, 1),
        "job_latency_p50_seconds": round(statistics.median(latencies), 3),
        "job_latency_p95_seconds": round(latencies[math.ceil(0.95 * len(latencies)) - 1], 3),
        "worker_attempt_p50_seconds": round(statistics.median(result[1] for result in results), 3),
    }, indent=2))


if __name__ == "__main__":
    main()
