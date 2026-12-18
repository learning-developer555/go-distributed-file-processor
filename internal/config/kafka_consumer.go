package config

import (
	"fmt"
	"strings"
	"time"
)

const (
	DefaultKafkaConsumerGroup    = "fileprocessor-workers"
	DefaultKafkaConsumerClientID = "fileprocessor-consumer"

	DefaultKafkaConsumerSessionTimeout    = 30 * time.Second
	DefaultKafkaConsumerHeartbeatInterval = 3 * time.Second
	DefaultKafkaConsumerRebalanceTimeout  = 60 * time.Second
)

// KafkaConsumerConfig contains consumer-specific settings.
type KafkaConsumerConfig struct {
	Brokers           []string
	Topic             string
	GroupID           string
	ClientID          string
	SessionTimeout    time.Duration
	HeartbeatInterval time.Duration
	RebalanceTimeout  time.Duration
}

// LoadKafkaConsumerConfig loads consumer configuration.
func LoadKafkaConsumerConfig() (KafkaConsumerConfig, error) {
	brokers := strings.Split(
		getEnv("KAFKA_BROKERS", DefaultKafkaBrokers),
		",",
	)

	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}

	cfg := KafkaConsumerConfig{
		Brokers: brokers,
		Topic: strings.TrimSpace(
			getEnv("KAFKA_JOBS_TOPIC", DefaultKafkaJobsTopic),
		),
		GroupID: strings.TrimSpace(
			getEnv("KAFKA_CONSUMER_GROUP", DefaultKafkaConsumerGroup),
		),
		ClientID: strings.TrimSpace(
			getEnv("KAFKA_CONSUMER_CLIENT_ID", DefaultKafkaConsumerClientID),
		),
	}

	var err error

	cfg.SessionTimeout, err = loadConsumerDuration(
		"KAFKA_CONSUMER_SESSION_TIMEOUT",
		DefaultKafkaConsumerSessionTimeout,
	)
	if err != nil {
		return KafkaConsumerConfig{}, err
	}

	cfg.HeartbeatInterval, err = loadConsumerDuration(
		"KAFKA_CONSUMER_HEARTBEAT_INTERVAL",
		DefaultKafkaConsumerHeartbeatInterval,
	)
	if err != nil {
		return KafkaConsumerConfig{}, err
	}

	cfg.RebalanceTimeout, err = loadConsumerDuration(
		"KAFKA_CONSUMER_REBALANCE_TIMEOUT",
		DefaultKafkaConsumerRebalanceTimeout,
	)
	if err != nil {
		return KafkaConsumerConfig{}, err
	}

	if err := cfg.Validate(); err != nil {
		return KafkaConsumerConfig{}, err
	}

	return cfg, nil
}

func loadConsumerDuration(
	key string,
	defaultValue time.Duration,
) (time.Duration, error) {
	value := getEnv(key, defaultValue.String())

	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf(
			"%w: invalid duration for %s: %v",
			ErrInvalidKafkaConfig,
			key,
			err,
		)
	}

	return duration, nil
}

// Validate checks consumer configuration without
// connecting to a Kafka broker.
func (c KafkaConsumerConfig) Validate() error {
	// Reuse existing broker, topic and client ID validation.
	base := KafkaConfig{
		Brokers:         c.Brokers,
		JobsTopic:       c.Topic,
		ClientID:        c.ClientID,
		ProducerTimeout: DefaultKafkaProducerTimeout,
	}

	if err := base.Validate(); err != nil {
		return err
	}

	if strings.TrimSpace(c.GroupID) == "" ||
		strings.ContainsRune(c.GroupID, '\x00') {
		return fmt.Errorf(
			"%w: invalid consumer group ID",
			ErrInvalidKafkaConfig,
		)
	}

	if c.SessionTimeout < 6*time.Second ||
		c.SessionTimeout > 5*time.Minute {
		return fmt.Errorf(
			"%w: session timeout must be between 6s and 5m",
			ErrInvalidKafkaConfig,
		)
	}

	if c.HeartbeatInterval < time.Second ||
		c.HeartbeatInterval > c.SessionTimeout/3 {
		return fmt.Errorf(
			"%w: heartbeat interval must be at least 1s and no more than one-third of session timeout",
			ErrInvalidKafkaConfig,
		)
	}

	if c.RebalanceTimeout < c.SessionTimeout ||
		c.RebalanceTimeout > 10*time.Minute {
		return fmt.Errorf(
			"%w: rebalance timeout must be between session timeout and 10m",
			ErrInvalidKafkaConfig,
		)
	}

	return nil
}
