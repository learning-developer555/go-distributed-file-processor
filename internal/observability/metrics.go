package observability

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Handler exports durable job state so workers, the publisher and the consumer
// can restart independently without resetting the dashboard.
func Handler(db *pgxpool.Pool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		var pending, processing, completed, failed, retried, completedWithTiming, outbox, rejections int64
		var waitingDispatch int64
		var processingSeconds, outboxAge, dispatchAge float64
		err := db.QueryRow(ctx, `
			WITH recent_jobs AS (
				SELECT status, attempt_count, started_at, completed_at
				FROM jobs WHERE created_at >= NOW() - INTERVAL '1 hour'
			), dispatch_wait AS (
				SELECT COUNT(*) AS job_count,
					COALESCE(EXTRACT(EPOCH FROM NOW() - MIN(created_at)), 0) AS oldest_age
				FROM jobs
				WHERE status = 'PENDING' AND requires_kafka_dispatch AND dispatched_at IS NULL
			), backlog AS (
				SELECT COUNT(*) AS event_count,
					COALESCE(EXTRACT(EPOCH FROM NOW() - MIN(created_at)), 0) AS oldest_age
				FROM outbox_events WHERE status IN ('PENDING', 'PUBLISHING')
			)
			SELECT
				(SELECT COUNT(*) FROM jobs WHERE status = 'PENDING'),
				(SELECT COUNT(*) FROM jobs WHERE status = 'PROCESSING'),
				COUNT(*) FILTER (WHERE status = 'COMPLETED'),
				COUNT(*) FILTER (WHERE status = 'FAILED'),
				COUNT(*) FILTER (WHERE attempt_count > 1),
				COUNT(completed_at - started_at) FILTER (WHERE status = 'COMPLETED'),
				COALESCE(SUM(EXTRACT(EPOCH FROM completed_at - started_at))
					FILTER (WHERE status = 'COMPLETED'), 0),
				(SELECT event_count FROM backlog),
				(SELECT oldest_age FROM backlog),
				(SELECT job_count FROM dispatch_wait),
				(SELECT oldest_age FROM dispatch_wait),
				(SELECT COUNT(*) FROM kafka_rejections)
			FROM recent_jobs
		`).Scan(&pending, &processing, &completed, &failed, &retried, &completedWithTiming,
			&processingSeconds, &outbox, &outboxAge, &waitingDispatch, &dispatchAge, &rejections)
		if err != nil {
			if r.Context().Err() == nil {
				log.Printf("collect database metrics: %v", err)
			}
			http.Error(w, "metrics unavailable", http.StatusServiceUnavailable)
			return
		}

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		fmt.Fprintf(w, `# HELP fileprocessor_active_jobs Jobs currently pending or processing.
# TYPE fileprocessor_active_jobs gauge
fileprocessor_active_jobs{status="pending"} %d
fileprocessor_active_jobs{status="processing"} %d
# HELP fileprocessor_job_outcomes_last_hour Current outcomes for jobs created in the last hour.
# TYPE fileprocessor_job_outcomes_last_hour gauge
fileprocessor_job_outcomes_last_hour{status="completed"} %d
fileprocessor_job_outcomes_last_hour{status="failed"} %d
# HELP fileprocessor_retried_jobs_last_hour Jobs created in the last hour with more than one attempt started.
# TYPE fileprocessor_retried_jobs_last_hour gauge
fileprocessor_retried_jobs_last_hour %d
# HELP fileprocessor_timed_jobs_last_hour Completed jobs created in the last hour with start and completion times.
# TYPE fileprocessor_timed_jobs_last_hour gauge
fileprocessor_timed_jobs_last_hour %d
# HELP fileprocessor_processing_seconds_last_hour Sum of final attempt durations for completed jobs created in the last hour.
# TYPE fileprocessor_processing_seconds_last_hour gauge
fileprocessor_processing_seconds_last_hour %g
# HELP fileprocessor_outbox_backlog Unpublished outbox rows including in-flight publications.
# TYPE fileprocessor_outbox_backlog gauge
fileprocessor_outbox_backlog %d
# HELP fileprocessor_oldest_outbox_age_seconds Age of the oldest unpublished event, or zero when the backlog is empty.
# TYPE fileprocessor_oldest_outbox_age_seconds gauge
fileprocessor_oldest_outbox_age_seconds %g
# HELP fileprocessor_waiting_dispatch_jobs Pending jobs waiting for durable Kafka dispatch.
# TYPE fileprocessor_waiting_dispatch_jobs gauge
fileprocessor_waiting_dispatch_jobs %d
# HELP fileprocessor_oldest_dispatch_wait_seconds Age of the oldest job waiting for durable Kafka dispatch, or zero when none are waiting.
# TYPE fileprocessor_oldest_dispatch_wait_seconds gauge
fileprocessor_oldest_dispatch_wait_seconds %g
# HELP fileprocessor_kafka_rejections Rejected Kafka records currently retained in PostgreSQL.
# TYPE fileprocessor_kafka_rejections gauge
fileprocessor_kafka_rejections %d
`, pending, processing, completed, failed, retried, completedWithTiming,
			processingSeconds, outbox, outboxAge, waitingDispatch, dispatchAge, rejections)
	})
	return mux
}
