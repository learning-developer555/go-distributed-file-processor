package main

import (
	"context"
	"errors"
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

const (
	testTopic       = "file-processing.sandbox"
	publishInterval = 3 * time.Second
	producerTimeout = 5 * time.Second
)

type testStats struct {
	Attempts  int
	Succeeded int
	Failed    int
}

func main() {
	if err := run(); err != nil {
		log.Printf("Failure simulation error: %v", err)
		os.Exit(1)
	}
}

func run() (runErr error) {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	cfg, err := config.Load()

	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}

	kafkaConfig := cfg.Kafka
	kafkaConfig.JobsTopic = testTopic
	kafkaConfig.ClientID = "fileprocessor-failure-test"
	kafkaConfig.ProducerTimeout = producerTimeout

	log.Printf(
		"Starting failure simulation: brokers=%v topic=%s timeout=%s",
		kafkaConfig.Brokers,
		kafkaConfig.JobsTopic,
		kafkaConfig.ProducerTimeout,
	)

	producer, err := kafka.NewProducer(
		ctx,
		kafkaConfig,
	)

	if err != nil {
		return fmt.Errorf(
			"initialize producer: %w",
			err,
		)
	}

	var stats testStats

	defer func() {
		log.Printf(
			"Final statistics: attempts=%d succeeded=%d failed=%d",
			stats.Attempts,
			stats.Succeeded,
			stats.Failed,
		)

		shutdownCtx, cancel := context.WithTimeout(
			context.Background(),
			15*time.Second,
		)
		defer cancel()

		if err := producer.Close(shutdownCtx); err != nil {
			log.Printf("Producer shutdown failed: %v", err)

			if runErr == nil {
				runErr = err
			}

			return
		}

		log.Println("Producer closed successfully")
	}()

	log.Println("Kafka connection established")
	log.Println("The same producer will be reused throughout the test")
	log.Println("Press Ctrl+C to stop the simulation")

	for {
		if ctx.Err() != nil {
			return nil
		}

		stats.Attempts++

		if err := publishTestEvent(
			ctx,
			producer,
			stats.Attempts,
		); err != nil {
			stats.Failed++

			log.Printf(
				"PUBLICATION ERROR: attempt=%d error=%v",
				stats.Attempts,
				err,
			)

			if errors.Is(err, kafka.ErrPublishFailed) {
				log.Println(
					"Publication was not confirmed; delivery outcome may be uncertain",
				)
			}

			if ctx.Err() == nil {
				if err := producer.Ping(ctx); err != nil {
					log.Printf(
						"BROKER CONNECTIVITY ERROR: %v",
						err,
					)
				} else {
					log.Println(
						"Broker connectivity check succeeded",
					)
				}
			}
		} else {
			stats.Succeeded++
		}

		log.Printf(
			"Current statistics: attempts=%d succeeded=%d failed=%d",
			stats.Attempts,
			stats.Succeeded,
			stats.Failed,
		)

		timer := time.NewTimer(publishInterval)

		select {
		case <-ctx.Done():
			timer.Stop()
			return nil

		case <-timer.C:
		}
	}
}

func publishTestEvent(
	ctx context.Context,
	producer *kafka.Producer,
	attempt int,
) error {
	jobID := uuid.New()

	event, err := events.NewFileUploadedEvent(
		jobID,
		fmt.Sprintf("uploads/%s.zip", jobID),
		4096,
	)

	if err != nil {
		return fmt.Errorf("create event: %w", err)
	}

	log.Printf(
		"Publishing: attempt=%d event_id=%s job_id=%s",
		attempt,
		event.EventID,
		event.JobID,
	)

	startedAt := time.Now()

	result, err := producer.Publish(ctx, event)

	if err != nil {
		return err
	}

	log.Printf(
		"PUBLICATION SUCCESS: attempt=%d event_id=%s partition=%d offset=%d duration=%s",
		attempt,
		result.EventID,
		result.Partition,
		result.Offset,
		time.Since(startedAt),
	)

	return nil
}
