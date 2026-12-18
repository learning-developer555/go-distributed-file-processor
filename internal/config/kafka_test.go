package config

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
)

func setDefaultKafkaEnv(t *testing.T) {
	t.Helper()

	t.Setenv("KAFKA_BROKERS", "")
	t.Setenv("KAFKA_JOBS_TOPIC", "")
	t.Setenv("KAFKA_CLIENT_ID", "")
	t.Setenv("KAFKA_PRODUCER_TIMEOUT", "")
}

func validKafkaConfig() KafkaConfig {
	return KafkaConfig{
		Brokers: []string{
			"127.0.0.1:9092",
		},
		JobsTopic:       "file-processing.jobs",
		ClientID:        "fileprocessor",
		ProducerTimeout: 10 * time.Second,
	}
}

func TestLoadKafkaConfigDefaults(t *testing.T) {
	setDefaultKafkaEnv(t)

	cfg, err := LoadKafkaConfig()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := validKafkaConfig()

	if !reflect.DeepEqual(cfg, expected) {
		t.Fatalf(
			"expected %+v, got %+v",
			expected,
			cfg,
		)
	}
}

func TestLoadKafkaConfigCustomValues(t *testing.T) {
	setDefaultKafkaEnv(t)

	t.Setenv(
		"KAFKA_BROKERS",
		"kafka-1:9092, kafka-2:9092, kafka-3:9092",
	)

	t.Setenv(
		"KAFKA_JOBS_TOPIC",
		"file-processing.custom",
	)

	t.Setenv(
		"KAFKA_CLIENT_ID",
		"custom-publisher",
	)

	t.Setenv(
		"KAFKA_PRODUCER_TIMEOUT",
		"30s",
	)

	cfg, err := LoadKafkaConfig()

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := KafkaConfig{
		Brokers: []string{
			"kafka-1:9092",
			"kafka-2:9092",
			"kafka-3:9092",
		},
		JobsTopic:       "file-processing.custom",
		ClientID:        "custom-publisher",
		ProducerTimeout: 30 * time.Second,
	}

	if !reflect.DeepEqual(cfg, expected) {
		t.Fatalf(
			"expected %+v, got %+v",
			expected,
			cfg,
		)
	}
}

func TestLoadKafkaConfigInvalidTimeout(t *testing.T) {
	setDefaultKafkaEnv(t)

	t.Setenv(
		"KAFKA_PRODUCER_TIMEOUT",
		"invalid-duration",
	)

	_, err := LoadKafkaConfig()

	if !errors.Is(err, ErrInvalidKafkaConfig) {
		t.Fatalf(
			"expected ErrInvalidKafkaConfig, got %v",
			err,
		)
	}
}

func TestLoadKafkaConfigInvalidBroker(t *testing.T) {
	setDefaultKafkaEnv(t)

	t.Setenv(
		"KAFKA_BROKERS",
		"localhost:9092,",
	)

	_, err := LoadKafkaConfig()

	if !errors.Is(err, ErrInvalidKafkaConfig) {
		t.Fatalf(
			"expected ErrInvalidKafkaConfig, got %v",
			err,
		)
	}
}

func TestKafkaConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		modify  func(*KafkaConfig)
		wantErr bool
	}{
		{
			name:   "valid default configuration",
			modify: func(c *KafkaConfig) {},
		},
		{
			name: "valid multiple brokers",
			modify: func(c *KafkaConfig) {
				c.Brokers = []string{
					"kafka-1:9092",
					"kafka-2:9092",
				}
			},
		},
		{
			name: "valid IPv6 broker",
			modify: func(c *KafkaConfig) {
				c.Brokers = []string{
					"[::1]:9092",
				}
			},
		},
		{
			name: "missing brokers",
			modify: func(c *KafkaConfig) {
				c.Brokers = nil
			},
			wantErr: true,
		},
		{
			name: "empty broker address",
			modify: func(c *KafkaConfig) {
				c.Brokers = []string{""}
			},
			wantErr: true,
		},
		{
			name: "missing broker port",
			modify: func(c *KafkaConfig) {
				c.Brokers = []string{"localhost"}
			},
			wantErr: true,
		},
		{
			name: "missing broker host",
			modify: func(c *KafkaConfig) {
				c.Brokers = []string{":9092"}
			},
			wantErr: true,
		},
		{
			name: "invalid broker host",
			modify: func(c *KafkaConfig) {
				c.Brokers = []string{
					"invalid host:9092",
				}
			},
			wantErr: true,
		},
		{
			name: "broker host contains slash",
			modify: func(c *KafkaConfig) {
				c.Brokers = []string{
					"invalid/host:9092",
				}
			},
			wantErr: true,
		},
		{
			name: "nonnumeric broker port",
			modify: func(c *KafkaConfig) {
				c.Brokers = []string{
					"localhost:abc",
				}
			},
			wantErr: true,
		},
		{
			name: "zero broker port",
			modify: func(c *KafkaConfig) {
				c.Brokers = []string{
					"localhost:0",
				}
			},
			wantErr: true,
		},
		{
			name: "broker port out of range",
			modify: func(c *KafkaConfig) {
				c.Brokers = []string{
					"localhost:70000",
				}
			},
			wantErr: true,
		},
		{
			name: "duplicate brokers",
			modify: func(c *KafkaConfig) {
				c.Brokers = []string{
					"localhost:9092",
					"localhost:9092",
				}
			},
			wantErr: true,
		},
		{
			name: "empty topic",
			modify: func(c *KafkaConfig) {
				c.JobsTopic = ""
			},
			wantErr: true,
		},
		{
			name: "topic exceeds maximum length",
			modify: func(c *KafkaConfig) {
				c.JobsTopic = strings.Repeat("a", 250)
			},
			wantErr: true,
		},
		{
			name: "single dot topic",
			modify: func(c *KafkaConfig) {
				c.JobsTopic = "."
			},
			wantErr: true,
		},
		{
			name: "double dot topic",
			modify: func(c *KafkaConfig) {
				c.JobsTopic = ".."
			},
			wantErr: true,
		},
		{
			name: "internal Kafka topic",
			modify: func(c *KafkaConfig) {
				c.JobsTopic = "__consumer_offsets"
			},
			wantErr: true,
		},
		{
			name: "invalid topic characters",
			modify: func(c *KafkaConfig) {
				c.JobsTopic = "file processing jobs"
			},
			wantErr: true,
		},
		{
			name: "missing client ID",
			modify: func(c *KafkaConfig) {
				c.ClientID = " "
			},
			wantErr: true,
		},
		{
			name: "client ID contains null character",
			modify: func(c *KafkaConfig) {
				c.ClientID = "publisher\x00"
			},
			wantErr: true,
		},
		{
			name: "timeout below minimum",
			modify: func(c *KafkaConfig) {
				c.ProducerTimeout = time.Millisecond
			},
			wantErr: true,
		},
		{
			name: "timeout above maximum",
			modify: func(c *KafkaConfig) {
				c.ProducerTimeout = 3 * time.Minute
			},
			wantErr: true,
		},
		{
			name: "minimum allowed timeout",
			modify: func(c *KafkaConfig) {
				c.ProducerTimeout = time.Second
			},
		},
		{
			name: "maximum allowed timeout",
			modify: func(c *KafkaConfig) {
				c.ProducerTimeout = 2 * time.Minute
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validKafkaConfig()

			tt.modify(&cfg)

			err := cfg.Validate()

			if tt.wantErr {
				if !errors.Is(
					err,
					ErrInvalidKafkaConfig,
				) {
					t.Fatalf(
						"expected ErrInvalidKafkaConfig, got %v",
						err,
					)
				}

				return
			}

			if err != nil {
				t.Fatalf(
					"unexpected error: %v",
					err,
				)
			}
		})
	}
}
