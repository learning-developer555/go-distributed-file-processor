package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/learning-developer555/go-distributed-file-processor/internal/api"
	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
	"github.com/learning-developer555/go-distributed-file-processor/internal/database"
	"github.com/learning-developer555/go-distributed-file-processor/internal/repository"
	"github.com/learning-developer555/go-distributed-file-processor/internal/service"
	"github.com/learning-developer555/go-distributed-file-processor/internal/storage"
)

func main() {
	// Load application configuration.
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("load configuration: %v", err)
	}

	// Connect to PostgreSQL.
	postgresPool, err := database.NewPostgresPool(cfg)
	if err != nil {
		log.Fatalf("connect to PostgreSQL: %v", err)
	}
	defer postgresPool.Close()

	log.Println("Connected to PostgreSQL successfully")

	// Connect to Redis.
	redisClient, err := database.NewRedisClient(cfg)
	if err != nil {
		log.Fatalf("connect to Redis: %v", err)
	}
	defer redisClient.Close()

	log.Println("Connected to Redis successfully")

	// Initialize S3-compatible object storage.
	objectStorage, err := storage.NewMinioStorage(cfg)
	if err != nil {
		log.Fatalf("initialize object storage: %v", err)
	}

	log.Println("Connected to object storage successfully")

	// Initialize repository.
	jobRepository := repository.NewJobRepository(postgresPool)

	// Initialize business service.
	uploadService := service.NewUploadService(
		jobRepository,
		objectStorage,
		cfg.MaxUploadSize,
		cfg.Kafka.JobsTopic,
		cfg.RequireKafkaDispatch,
	)

	// Configure Gin.
	if cfg.AppEnv == "production" {
		gin.SetMode(gin.ReleaseMode)
	}

	router := gin.New()
	router.Use(gin.Logger(), gin.Recovery())

	// Register API routes.
	api.SetupRoutes(
		router,
		postgresPool,
		redisClient,
		uploadService,
		cfg.MaxUploadSize,
	)

	// Configure HTTP server.
	server := &http.Server{
		Addr:              ":" + cfg.AppPort,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
	}

	// Start the server without blocking shutdown handling.
	serverErrors := make(chan error, 1)

	go func() {
		log.Printf("API server listening on http://localhost:%s", cfg.AppPort)
		serverErrors <- server.ListenAndServe()
	}()

	// Wait for either a server error or an OS shutdown signal.
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	select {
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("HTTP server error: %v", err)
		}

	case <-ctx.Done():
		log.Println("Shutdown signal received")

		shutdownCtx, cancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer cancel()

		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("Graceful shutdown failed: %v", err)
			if closeErr := server.Close(); closeErr != nil {
				log.Printf("Force close failed: %v", closeErr)
			}
		}
	}

	log.Println("API server stopped")
}
