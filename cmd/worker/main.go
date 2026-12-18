package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
	"github.com/learning-developer555/go-distributed-file-processor/internal/database"
	"github.com/learning-developer555/go-distributed-file-processor/internal/processor"
	"github.com/learning-developer555/go-distributed-file-processor/internal/repository"
	"github.com/learning-developer555/go-distributed-file-processor/internal/storage"
	"github.com/learning-developer555/go-distributed-file-processor/internal/validator"
	"github.com/learning-developer555/go-distributed-file-processor/internal/worker"
)

func main() {

	if err := run(); err != nil {
		log.Printf("Worker failed: %v", err)
		os.Exit(1)
	}
}

func run() error {

	log.Println("Starting distributed file processor worker")

	cfg, err := config.Load()

	if err != nil {
		return fmt.Errorf("load configuration: %w", err)
	}

	postgresPool, err :=
		database.NewPostgresPool(cfg)

	if err != nil {
		return fmt.Errorf("connect PostgreSQL: %w", err)
	}

	defer postgresPool.Close()

	log.Println("PostgreSQL connected successfully")

	objectStorage, err :=
		storage.NewMinioStorage(cfg)

	if err != nil {
		return fmt.Errorf("initialize object storage: %w", err)
	}

	log.Println("Object storage connected successfully")

	jobRepository :=
		repository.NewJobRepository(postgresPool)

	transactionRepository :=
		repository.NewTransactionRepository(postgresPool)

	transactionValidator, err :=
		validator.NewTransactionValidator(
			"schemas/transaction.schema.json",
		)

	if err != nil {
		return fmt.Errorf("initialize validator: %w", err)
	}

	zipProcessor := processor.NewZipProcessor(
		objectStorage,
		transactionValidator,
		transactionRepository,
		cfg.WorkerCount,
		cfg.WorkerChannelSize,
	)

	processingWorker, err := worker.NewWorker(
		jobRepository,
		zipProcessor,
		cfg.WorkerPollInterval,
		cfg.WorkerLeaseDuration,
		cfg.WorkerHeartbeatInterval,
	)

	if err != nil {
		return fmt.Errorf("initialize worker: %w", err)
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)

	defer stop()

	log.Printf(
		"Worker configuration: validators=%d channel_size=%d poll=%s lease=%s heartbeat=%s",
		cfg.WorkerCount,
		cfg.WorkerChannelSize,
		cfg.WorkerPollInterval,
		cfg.WorkerLeaseDuration,
		cfg.WorkerHeartbeatInterval,
	)

	err = processingWorker.Run(ctx)

	if errors.Is(err, context.Canceled) {
		log.Println("Worker stopped gracefully")
		return nil
	}

	return err
}
