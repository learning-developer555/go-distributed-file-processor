package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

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
	consumer, err := kafka.NewConsumer(ctx, consumerCfg)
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
