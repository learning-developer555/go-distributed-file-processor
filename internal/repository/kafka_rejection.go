package repository

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

type KafkaRejectionRepository struct {
	db *pgxpool.Pool
}

func NewKafkaRejectionRepository(db *pgxpool.Pool) *KafkaRejectionRepository {
	return &KafkaRejectionRepository{db: db}
}

// Record saves a rejection idempotently across a failed offset commit.
func (r *KafkaRejectionRepository) Record(
	ctx context.Context,
	group, topic string,
	partition int32,
	offset int64,
	reason string,
	key, payload []byte,
) error {
	const maxKeyBytes = 1024
	const maxPayloadBytes = 64 * 1024
	_, err := r.db.Exec(ctx, `
		INSERT INTO kafka_rejections (
			consumer_group, topic, partition_id, record_offset,
			reason, record_key, payload, payload_bytes
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (consumer_group, topic, partition_id, record_offset) DO NOTHING
	`, group, topic, partition, offset, reason, key[:min(len(key), maxKeyBytes)],
		payload[:min(len(payload), maxPayloadBytes)], len(payload))
	if err != nil {
		return fmt.Errorf("record Kafka rejection: %w", err)
	}
	return nil
}
