package models

import "time"

// RetryStrategy defines how failed deliveries are retried for a topic.
type RetryStrategy string

const (
	RetryExponential RetryStrategy = "exponential"
	RetryFixed       RetryStrategy = "fixed"
)

// KafkaTopicStatus tracks Kafka provisioning state for a topic config.
type KafkaTopicStatus string

const (
	KafkaStatusActive  KafkaTopicStatus = "active"
	KafkaStatusPending KafkaTopicStatus = "pending"
	KafkaStatusError   KafkaTopicStatus = "error"
)

// TopicConfig holds per-topic Kafka and retry configuration.
type TopicConfig struct {
	ID                   string           `json:"id" db:"id"`
	TopicName            string           `json:"topic_name" db:"topic_name"`
	PartitionCount       int              `json:"partition_count" db:"partition_count"`
	ReplicationFactor    int              `json:"replication_factor" db:"replication_factor"`
	KafkaStatus          KafkaTopicStatus `json:"kafka_status" db:"kafka_status"`
	MaxRetries           int              `json:"max_retries" db:"max_retries"`
	RetryStrategy        RetryStrategy    `json:"retry_strategy" db:"retry_strategy"`
	RetryIntervalSeconds int              `json:"retry_interval_seconds" db:"retry_interval_seconds"`
	CreatedAt            time.Time        `json:"created_at" db:"created_at"`
	UpdatedAt            time.Time        `json:"updated_at" db:"updated_at"`
}
