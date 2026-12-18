package config

import (
	"errors"
	"reflect"
	"testing"
	"time"
)

func setDefaultConsumerEnv(t *testing.T) {
	t.Helper()

	t.Setenv("KAFKA_BROKERS", "")
	t.Setenv("KAFKA_JOBS_TOPIC", "")
	t.Setenv("KAFKA_CONSUMER_GROUP", "")
	t.Setenv("KAFKA_CONSUMER_CLIENT_ID", "")
	t.Setenv("KAFKA_CONSUMER_SESSION_TIMEOUT", "")
	t.Setenv("KAFKA_CONSUMER_HEARTBEAT_INTERVAL", "")
	t.Setenv("KAFKA_CONSUMER_REBALANCE_TIMEOUT", "")
}

func validConsumerConfig() KafkaConsumerConfig {
	return KafkaConsumerConfig{
		Brokers:           []string{"127.0.0.1:9092"},
		Topic:             "file-processing.jobs",
		GroupID:           "fileprocessor-workers",
		ClientID:          "fileprocessor-consumer",
		SessionTimeout:    30 * time.Second,
		HeartbeatInterval: 3 * time.Second,
		RebalanceTimeout:  60 * time.Second,
	}
}

func TestLoadKafkaConsumerConfigDefaults(t *testing.T) {
	setDefaultConsumerEnv(t)

	cfg, err := LoadKafkaConsumerConfig()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := validConsumerConfig()

	if !reflect.DeepEqual(cfg, expected) {
		t.Fatalf("expected %+v, got %+v", expected, cfg)
	}
}

func TestLoadKafkaConsumerConfigCustomValues(t *testing.T) {
	setDefaultConsumerEnv(t)

	t.Setenv("KAFKA_BROKERS", "kafka-1:9092, kafka-2:9092")
	t.Setenv("KAFKA_JOBS_TOPIC", "file-processing.integration-test")
	t.Setenv("KAFKA_CONSUMER_GROUP", "integration-workers")
	t.Setenv("KAFKA_CONSUMER_CLIENT_ID", "integration-consumer")
	t.Setenv("KAFKA_CONSUMER_SESSION_TIMEOUT", "45s")
	t.Setenv("KAFKA_CONSUMER_HEARTBEAT_INTERVAL", "5s")
	t.Setenv("KAFKA_CONSUMER_REBALANCE_TIMEOUT", "90s")

	cfg, err := LoadKafkaConsumerConfig()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := KafkaConsumerConfig{
		Brokers: []string{
			"kafka-1:9092",
			"kafka-2:9092",
		},
		Topic:             "file-processing.integration-test",
		GroupID:           "integration-workers",
		ClientID:          "integration-consumer",
		SessionTimeout:    45 * time.Second,
		HeartbeatInterval: 5 * time.Second,
		RebalanceTimeout:  90 * time.Second,
	}

	if !reflect.DeepEqual(cfg, expected) {
		t.Fatalf("expected %+v, got %+v", expected, cfg)
	}
}

func TestLoadKafkaConsumerConfigInvalidDuration(t *testing.T) {
	keys := []string{
		"KAFKA_CONSUMER_SESSION_TIMEOUT",
		"KAFKA_CONSUMER_HEARTBEAT_INTERVAL",
		"KAFKA_CONSUMER_REBALANCE_TIMEOUT",
	}

	for _, key := range keys {
		t.Run(key, func(t *testing.T) {
			setDefaultConsumerEnv(t)
			t.Setenv(key, "invalid-duration")

			_, err := LoadKafkaConsumerConfig()

			if !errors.Is(err, ErrInvalidKafkaConfig) {
				t.Fatalf("expected configuration error, got %v", err)
			}
		})
	}
}

func TestKafkaConsumerConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		modify  func(*KafkaConsumerConfig)
		wantErr bool
	}{
		{
			name:   "valid configuration",
			modify: func(c *KafkaConsumerConfig) {},
		},
		{
			name: "missing brokers",
			modify: func(c *KafkaConsumerConfig) {
				c.Brokers = nil
			},
			wantErr: true,
		},
		{
			name: "invalid topic",
			modify: func(c *KafkaConsumerConfig) {
				c.Topic = ""
			},
			wantErr: true,
		},
		{
			name: "missing group ID",
			modify: func(c *KafkaConsumerConfig) {
				c.GroupID = " "
			},
			wantErr: true,
		},
		{
			name: "invalid group ID",
			modify: func(c *KafkaConsumerConfig) {
				c.GroupID = "workers\x00"
			},
			wantErr: true,
		},
		{
			name: "missing client ID",
			modify: func(c *KafkaConsumerConfig) {
				c.ClientID = ""
			},
			wantErr: true,
		},
		{
			name: "session timeout too short",
			modify: func(c *KafkaConsumerConfig) {
				c.SessionTimeout = time.Second
			},
			wantErr: true,
		},
		{
			name: "session timeout too long",
			modify: func(c *KafkaConsumerConfig) {
				c.SessionTimeout = 6 * time.Minute
			},
			wantErr: true,
		},
		{
			name: "heartbeat too short",
			modify: func(c *KafkaConsumerConfig) {
				c.HeartbeatInterval = time.Millisecond
			},
			wantErr: true,
		},
		{
			name: "heartbeat too long",
			modify: func(c *KafkaConsumerConfig) {
				c.HeartbeatInterval = 15 * time.Second
			},
			wantErr: true,
		},
		{
			name: "rebalance timeout below session timeout",
			modify: func(c *KafkaConsumerConfig) {
				c.RebalanceTimeout = 10 * time.Second
			},
			wantErr: true,
		},
		{
			name: "rebalance timeout too long",
			modify: func(c *KafkaConsumerConfig) {
				c.RebalanceTimeout = 11 * time.Minute
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConsumerConfig()
			tt.modify(&cfg)

			err := cfg.Validate()

			if tt.wantErr {
				if !errors.Is(err, ErrInvalidKafkaConfig) {
					t.Fatalf("expected configuration error, got %v", err)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
