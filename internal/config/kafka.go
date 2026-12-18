package config

import (
	"errors"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultKafkaBrokers   = "127.0.0.1:9092"
	DefaultKafkaJobsTopic = "file-processing.jobs"
	DefaultKafkaClientID  = "fileprocessor"

	DefaultKafkaProducerTimeout = 10 * time.Second
	MinKafkaProducerTimeout     = time.Second
	MaxKafkaProducerTimeout     = 2 * time.Minute
)

var ErrInvalidKafkaConfig = errors.New(
	"invalid Kafka configuration",
)

var kafkaTopicPattern = regexp.MustCompile(
	`^[a-zA-Z0-9._-]+$`,
)

// KafkaConfig contains Kafka-specific application settings.
type KafkaConfig struct {
	Brokers         []string
	JobsTopic       string
	ClientID        string
	ProducerTimeout time.Duration
}

// LoadKafkaConfig reads Kafka configuration from
// environment variables and validates the result.
func LoadKafkaConfig() (KafkaConfig, error) {
	rawBrokers := getEnv(
		"KAFKA_BROKERS",
		DefaultKafkaBrokers,
	)

	rawTimeout := getEnv(
		"KAFKA_PRODUCER_TIMEOUT",
		DefaultKafkaProducerTimeout.String(),
	)

	timeout, err := time.ParseDuration(rawTimeout)

	if err != nil {
		return KafkaConfig{}, fmt.Errorf(
			"%w: invalid producer timeout: %v",
			ErrInvalidKafkaConfig,
			err,
		)
	}

	brokers := strings.Split(rawBrokers, ",")

	for i := range brokers {
		brokers[i] = strings.TrimSpace(brokers[i])
	}

	cfg := KafkaConfig{
		Brokers: brokers,
		JobsTopic: strings.TrimSpace(
			getEnv(
				"KAFKA_JOBS_TOPIC",
				DefaultKafkaJobsTopic,
			),
		),
		ClientID: strings.TrimSpace(
			getEnv(
				"KAFKA_CLIENT_ID",
				DefaultKafkaClientID,
			),
		),
		ProducerTimeout: timeout,
	}

	if err := cfg.Validate(); err != nil {
		return KafkaConfig{}, err
	}

	return cfg, nil
}

// Validate checks configuration values without
// attempting to connect to a Kafka broker.
func (c KafkaConfig) Validate() error {
	if len(c.Brokers) == 0 {
		return fmt.Errorf(
			"%w: at least one broker is required",
			ErrInvalidKafkaConfig,
		)
	}

	seen := make(map[string]struct{})

	for _, broker := range c.Brokers {
		host, port, err := net.SplitHostPort(broker)

		if err != nil ||
			strings.TrimSpace(host) == "" ||
			strings.ContainsAny(host, " \t\r\n") ||
			strings.ContainsAny(host, "/\\\x00") {

			return fmt.Errorf(
				"%w: invalid broker address %q",
				ErrInvalidKafkaConfig,
				broker,
			)
		}

		portNumber, err := strconv.Atoi(port)

		if err != nil ||
			portNumber < 1 ||
			portNumber > 65535 {

			return fmt.Errorf(
				"%w: invalid broker port in %q",
				ErrInvalidKafkaConfig,
				broker,
			)
		}

		if _, exists := seen[broker]; exists {
			return fmt.Errorf(
				"%w: duplicate broker %q",
				ErrInvalidKafkaConfig,
				broker,
			)
		}

		seen[broker] = struct{}{}
	}

	if c.JobsTopic == "" ||
		len(c.JobsTopic) > 249 ||
		c.JobsTopic == "." ||
		c.JobsTopic == ".." ||
		strings.HasPrefix(c.JobsTopic, "__") ||
		!kafkaTopicPattern.MatchString(c.JobsTopic) {

		return fmt.Errorf(
			"%w: invalid jobs topic %q",
			ErrInvalidKafkaConfig,
			c.JobsTopic,
		)
	}

	if strings.TrimSpace(c.ClientID) == "" ||
		strings.ContainsRune(c.ClientID, '\x00') {

		return fmt.Errorf(
			"%w: invalid client ID",
			ErrInvalidKafkaConfig,
		)
	}

	if c.ProducerTimeout < MinKafkaProducerTimeout ||
		c.ProducerTimeout > MaxKafkaProducerTimeout {

		return fmt.Errorf(
			"%w: producer timeout must be between %s and %s",
			ErrInvalidKafkaConfig,
			MinKafkaProducerTimeout,
			MaxKafkaProducerTimeout,
		)
	}

	return nil
}
