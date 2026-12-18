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
	"github.com/learning-developer555/go-distributed-file-processor/internal/database"
	"github.com/learning-developer555/go-distributed-file-processor/internal/kafka"
	"github.com/learning-developer555/go-distributed-file-processor/internal/outbox"
	"github.com/learning-developer555/go-distributed-file-processor/internal/repository"
)

func main() {
	if err := run(); err != nil {
		log.Printf("Outbox publisher failed: %v", err)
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
	db, err := database.NewPostgresPool(cfg)
	if err != nil {
		return fmt.Errorf("connect PostgreSQL: %w", err)
	}
	defer db.Close()

	// The relay can start while Kafka is down and will retry durable events.
	producer, err := kafka.NewOfflineCapableProducer(cfg.Kafka)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := producer.Close(closeCtx); err != nil {
			log.Printf("Close Kafka producer: %v", err)
		}
	}()

	host, _ := os.Hostname()
	id := fmt.Sprintf("%s-%d-%s", host, os.Getpid(), uuid.New())
	publisher, err := outbox.NewPublisher(
		repository.NewOutboxRepository(db), producer, id,
		time.Second, cfg.Kafka.ProducerTimeout,
	)
	if err != nil {
		return err
	}

	if err := publisher.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	log.Println("Outbox publisher stopped gracefully")
	return nil
}
