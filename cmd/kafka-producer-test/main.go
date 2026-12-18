package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
	"github.com/learning-developer555/go-distributed-file-processor/internal/kafka"
)

const sandboxTopic = "file-processing.sandbox"

func main() {
	if err := run(); err != nil {
		log.Printf("Kafka producer test failed: %v", err)
		os.Exit(1)
	}
}

func run() (runErr error) {
	count := flag.Int(
		"count",
		1,
		"Number of Kafka records to publish",
	)

	duplicate := flag.Bool(
		"duplicate",
		false,
		"Publish the same event multiple times",
	)

	flag.Parse()

	if *count < 1 || *count > 1000 {
		return fmt.Errorf(
			"count must be between 1 and 1000",
		)
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	cfg, err := config.Load()

	if err != nil {
		return fmt.Errorf(
			"load configuration: %w",
			err,
		)
	}

	// Copy Kafka configuration so that the test
	// application does not modify application settings.
	kafkaConfig := cfg.Kafka

	// Always publish synthetic events to the sandbox.
	kafkaConfig.JobsTopic = sandboxTopic
	kafkaConfig.ClientID = "fileprocessor-producer-test"

	log.Printf(
		"Starting Kafka producer test: brokers=%v topic=%s count=%d duplicate=%t",
		kafkaConfig.Brokers,
		kafkaConfig.JobsTopic,
		*count,
		*duplicate,
	)

	producer, err := kafka.NewProducer(
		ctx,
		kafkaConfig,
	)

	if err != nil {
		return fmt.Errorf(
			"initialize Kafka producer: %w",
			err,
		)
	}

	defer func() {
		shutdownCtx, cancel := context.WithTimeout(
			context.Background(),
			15*time.Second,
		)
		defer cancel()

		if err := producer.Close(shutdownCtx); err != nil {
			log.Printf(
				"Kafka producer shutdown failed: %v",
				err,
			)

			if runErr == nil {
				runErr = fmt.Errorf(
					"close producer: %w",
					err,
				)
			}

			return
		}

		log.Println("Kafka producer closed successfully")
	}()

	log.Println("Kafka broker connection established")

	var event *events.JobEvent

	startedAt := time.Now()

	for i := 0; i < *count; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		// In normal mode, create a new event each time.
		// In duplicate mode, reuse the original event.
		if event == nil || !*duplicate {
			event, err = createTestEvent()

			if err != nil {
				return fmt.Errorf(
					"create test event: %w",
					err,
				)
			}
		}

		log.Printf(
			"Publishing event %d/%d: event_id=%s job_id=%s",
			i+1,
			*count,
			event.EventID,
			event.JobID,
		)

		publishStartedAt := time.Now()

		result, err := producer.Publish(
			ctx,
			event,
		)

		if err != nil {
			return fmt.Errorf(
				"publish event %d: %w",
				i+1,
				err,
			)
		}

		log.Printf(
			"Event acknowledged: event_id=%s topic=%s partition=%d offset=%d timestamp=%s duration=%s",
			result.EventID,
			result.Topic,
			result.Partition,
			result.Offset,
			result.Timestamp.UTC().Format(time.RFC3339Nano),
			time.Since(publishStartedAt),
		)
	}

	log.Printf(
		"Publishing completed: records=%d duration=%s",
		*count,
		time.Since(startedAt),
	)

	return nil
}

// createTestEvent creates a synthetic event.
// It does not create a database job or upload an object.
func createTestEvent() (*events.JobEvent, error) {
	jobID := uuid.New()

	storagePath := fmt.Sprintf(
		"uploads/%s.zip",
		jobID.String(),
	)

	return events.NewFileUploadedEvent(
		jobID,
		storagePath,
		4096,
	)
}
