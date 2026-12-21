package config

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/joho/godotenv"
)

type Config struct {
	AppPort string
	AppEnv  string

	PostgresHost     string
	PostgresPort     string
	PostgresUser     string
	PostgresPassword string
	PostgresDB       string
	PostgresSSLMode  string

	RedisHost     string
	RedisPort     string
	RedisPassword string
	RedisDB       int

	MinioEndpoint  string
	MinioAccessKey string
	MinioSecretKey string
	MinioBucket    string
	MinioUseSSL    bool
	MaxUploadSize  int64

	WorkerPollInterval time.Duration
	WorkerCount        int
	WorkerChannelSize  int

	WorkerLeaseDuration     time.Duration
	WorkerHeartbeatInterval time.Duration

	Kafka                KafkaConfig
	RequireKafkaDispatch bool
}

func Load() (*Config, error) {
	// Load .env for local development.
	// If it doesn't exist, use the environment variables already provided.
	_ = godotenv.Load()

	redisDB, err := strconv.Atoi(getEnv("REDIS_DB", "0"))
	if err != nil {
		return nil, fmt.Errorf("invalid REDIS_DB: %w", err)
	}

	minioUseSSL, err := strconv.ParseBool(
		getEnv("MINIO_USE_SSL", "false"),
	)
	if err != nil {
		return nil, fmt.Errorf("invalid MINIO_USE_SSL: %w", err)
	}

	maxUploadSize, err := strconv.ParseInt(
		getEnv("MAX_UPLOAD_SIZE", "1073741824"),
		10,
		64,
	)
	if err != nil || maxUploadSize <= 0 || maxUploadSize > 1<<40 {
		return nil, fmt.Errorf("invalid MAX_UPLOAD_SIZE")
	}

	workerPollInterval, err := time.ParseDuration(
		getEnv("WORKER_POLL_INTERVAL", "2s"),
	)

	if err != nil || workerPollInterval < 100*time.Millisecond {
		return nil, fmt.Errorf("invalid WORKER_POLL_INTERVAL")
	}

	workerCount, err := strconv.Atoi(
		getEnv("WORKER_COUNT", "4"),
	)

	if err != nil || workerCount < 1 || workerCount > 64 {
		return nil, fmt.Errorf("invalid WORKER_COUNT")
	}

	workerChannelSize, err := strconv.Atoi(
		getEnv("WORKER_CHANNEL_SIZE", "100"),
	)

	if err != nil || workerChannelSize < 1 || workerChannelSize > 1000 {
		return nil, fmt.Errorf("invalid WORKER_CHANNEL_SIZE")
	}

	workerLeaseDuration, err := time.ParseDuration(
		getEnv("WORKER_LEASE_DURATION", "30s"),
	)

	if err != nil || workerLeaseDuration < 3*time.Second {
		return nil, fmt.Errorf(
			"invalid WORKER_LEASE_DURATION",
		)
	}

	workerHeartbeatInterval, err := time.ParseDuration(
		getEnv("WORKER_HEARTBEAT_INTERVAL", "10s"),
	)

	if err != nil ||
		workerHeartbeatInterval < time.Second ||
		workerHeartbeatInterval > workerLeaseDuration/3 {

		return nil, fmt.Errorf(
			"invalid WORKER_HEARTBEAT_INTERVAL",
		)
	}

	kafkaConfig, err := LoadKafkaConfig()

	if err != nil {
		return nil, fmt.Errorf(
			"load Kafka configuration: %w",
			err,
		)
	}

	requireKafkaDispatch, err := strconv.ParseBool(getEnv("REQUIRE_KAFKA_DISPATCH", "false"))
	if err != nil {
		return nil, fmt.Errorf("invalid REQUIRE_KAFKA_DISPATCH: %w", err)
	}

	cfg := &Config{
		RequireKafkaDispatch: requireKafkaDispatch,
		AppPort:              getEnv("APP_PORT", "8080"),
		AppEnv:               getEnv("APP_ENV", "development"),

		PostgresHost:     getEnv("POSTGRES_HOST", "localhost"),
		PostgresPort:     getEnv("POSTGRES_PORT", "5432"),
		PostgresUser:     getEnv("POSTGRES_USER", "processor"),
		PostgresPassword: getEnv("POSTGRES_PASSWORD", ""),
		PostgresDB:       getEnv("POSTGRES_DB", "fileprocessor"),
		PostgresSSLMode:  getEnv("POSTGRES_SSLMODE", "disable"),

		RedisHost:     getEnv("REDIS_HOST", "localhost"),
		RedisPort:     getEnv("REDIS_PORT", "6379"),
		RedisPassword: getEnv("REDIS_PASSWORD", ""),
		RedisDB:       redisDB,

		MinioEndpoint:  getEnv("MINIO_ENDPOINT", "127.0.0.1:9000"),
		MinioAccessKey: getEnv("MINIO_ACCESS_KEY", ""),
		MinioSecretKey: getEnv("MINIO_SECRET_KEY", ""),
		MinioBucket:    getEnv("MINIO_BUCKET", "incoming-files"),
		MinioUseSSL:    minioUseSSL,
		MaxUploadSize:  maxUploadSize,

		WorkerPollInterval: workerPollInterval,
		WorkerCount:        workerCount,
		WorkerChannelSize:  workerChannelSize,

		WorkerLeaseDuration:     workerLeaseDuration,
		WorkerHeartbeatInterval: workerHeartbeatInterval,

		Kafka: kafkaConfig,
	}

	return cfg, nil
}

func getEnv(key, fallback string) string {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	return value
}
