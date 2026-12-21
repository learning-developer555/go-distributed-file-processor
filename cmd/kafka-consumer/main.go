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

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
	"github.com/learning-developer555/go-distributed-file-processor/internal/database"
	"github.com/learning-developer555/go-distributed-file-processor/internal/events"
	"github.com/learning-developer555/go-distributed-file-processor/internal/kafka"
	"github.com/learning-developer555/go-distributed-file-processor/internal/repository"
)

func main() {
	if err := run(); err != nil {
		log.Printf("Kafka dispatch consumer failed: %v", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}
	consumerCfg, err := config.LoadKafkaConsumerConfig()
	if err != nil {
		return fmt.Errorf("load consumer configuration: %w", err)
	}
	db, err := database.NewPostgresPool(cfg)
	if err != nil {
		return fmt.Errorf("connect PostgreSQL: %w", err)
	}
	defer db.Close()

	handler, err := kafka.NewJobDispatchHandler(repository.NewJobRepository(db))
	if err != nil {
		return err
	}
	rejections := repository.NewKafkaRejectionRepository(db)
	consumer, err := kafka.NewConsumerWithRejectionHandler(ctx, consumerCfg, quarantineRejection(rejections, consumerCfg.GroupID))
	if err != nil {
		return fmt.Errorf("start Kafka consumer: %w", err)
	}
	log.Printf("Kafka dispatch consumer started for topic %s and group %s", consumer.Topic(), consumer.Group())

	return consumer.Run(ctx, func(ctx context.Context, event *events.JobEvent) error {
		dispatchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return handler(dispatchCtx, event)
	})
}

func quarantineRejection(rejections *repository.KafkaRejectionRepository, group string) kafka.RejectionHandler {
	return func(ctx context.Context, record *kgo.Record, cause error) error {
		reason := permanentRejectionReason(cause)
		if reason == "" {
			return cause
		}
		rejectionCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := rejections.Record(rejectionCtx, group, record.Topic,
			record.Partition, record.Offset, reason, record.Key, record.Value); err != nil {
			return errors.Join(cause, err)
		}
		log.Printf("Quarantined Kafka record %s/%d/%d: %s", record.Topic, record.Partition, record.Offset, reason)
		return nil
	}
}

func permanentRejectionReason(err error) string {
	switch {
	case errors.Is(err, kafka.ErrInvalidKafkaRecord):
		return "invalid_record"
	case errors.Is(err, repository.ErrJobNotFound):
		return "job_not_found"
	case errors.Is(err, repository.ErrJobDispatchConflict):
		return "dispatch_conflict"
	default:
		return ""
	}
}
