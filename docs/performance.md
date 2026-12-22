# Performance and scalability

The upload benchmark drives the HTTP API, Kafka dispatch, object storage,
ZIP extraction, validation and PostgreSQL writes. It fails if any job fails,
retries, or returns unexpected record counts. It reports total checked
records per second, median and p95 client-observed completion latency, and
median final attempt time. Client latency includes polling delay.

## Reproduce the workload

Use a disposable local deployment. Each upload persists a job and its records,
so do not run this against shared data. Start the app with the
[deployment guide](deployment.md) and keep the worker poll interval constant
between runs.

```sh
python3 scripts/generate_test_data.py --records 20000 --output /tmp/fileprocessor-benchmark.zip
python3 scripts/benchmark_uploads.py /tmp/fileprocessor-benchmark.zip \
  --records 20000 --failed-records 2000 --jobs 6 --concurrency 3
```

Compare one validator, four validators, and two worker processes with four
validators each. Finish each trial before reconfiguring the workers.

```sh
WORKER_COUNT=1 WORKER_POLL_INTERVAL=200ms docker compose -f docker-compose.yml -f docker-compose.app.yml \
  up -d --no-deps --no-build --scale worker=1 worker
# Run the benchmark.

WORKER_COUNT=4 WORKER_POLL_INTERVAL=200ms docker compose -f docker-compose.yml -f docker-compose.app.yml \
  up -d --no-deps --no-build --scale worker=1 worker
# Run the same benchmark.

WORKER_COUNT=4 WORKER_POLL_INTERVAL=200ms docker compose -f docker-compose.yml -f docker-compose.app.yml \
  up -d --no-deps --no-build --scale worker=2 worker
# Run the same benchmark again.
```

`WORKER_COUNT` controls validators inside each job. Adding worker processes
lets the system claim more jobs at once. These knobs stress different
components, and both share the same PostgreSQL writer capacity. Use
`docker stats` in another terminal during the run to watch container memory
and CPU. For a recreated Linux worker using cgroup v2, read
`/sys/fs/cgroup/memory.peak` inside the container for its lifetime peak.
Compare like-for-like runs and record hardware, worker counts, dataset size,
and acceptance criteria alongside any reported throughput.

## Measured local baseline

One trial per configuration on an Apple Silicon MacBook Air with 8 GiB RAM.
Docker Desktop reported 8 virtual CPUs and approximately 3.8 GiB of memory.
Each trial used six 20,000-record uploads, up to three simultaneous clients,
a 200 ms worker poll interval, and the same PostgreSQL and Kafka instances.
All 18 jobs completed on their first attempt with 18,000 valid records and
2,000 expected rejects per job.

| Worker processes | Validators per worker | Records/s | Client p50 | Client p95 | Worker attempt p50 | Peak memory per worker |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1 | 20,458 | 2.459 s | 3.205 s | 0.833 s | 16.6 MiB |
| 1 | 4 | 20,634 | 2.371 s | 3.458 s | 0.811 s | 23.1 MiB |
| 2 | 4 | 27,970 | 2.065 s | 2.212 s | 0.961 s | 17.6 / 13.7 MiB |

Adding a second worker raised throughput by about 36% compared with one
four-validator worker in this run. Increasing validators within a single
worker had little effect. This workload also includes Kafka relay polling,
object storage, and database writes, so it does not identify a single
bottleneck. The p95 is descriptive for this small sample. Repeat trials and
collect profiles before using these numbers for capacity planning.
