package topicregistry

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/kafkahook/engine/internal/kafkaadmin"
	"github.com/kafkahook/engine/internal/models"
	"github.com/kafkahook/engine/internal/store"
)

const (
	maxPartitionCount = 100
)

// SyncResult summarizes topic synchronization from Kafka.
type SyncResult struct {
	Imported int `json:"imported"`
	Updated  int `json:"updated"`
}

// ReloadNotifier is called when topic configuration changes require consumer/worker reload.
type ReloadNotifier interface {
	Reload(ctx context.Context, configs []models.TopicConfig) error
}

// Registry manages topic_configs synchronization with Kafka and notifies consumers on change.
type Registry struct {
	store      store.Store
	kafka      *kafkaadmin.Client
	autoImport bool
	notifier   ReloadNotifier
}

// NewRegistry creates a Registry backed by the store and Kafka admin client.
func NewRegistry(s store.Store, kafka *kafkaadmin.Client, autoImport bool, notifier ReloadNotifier) *Registry {
	return &Registry{
		store:      s,
		kafka:      kafka,
		autoImport: autoImport,
		notifier:   notifier,
	}
}

// Bootstrap loads topics from Postgres, optionally imports from Kafka, and starts consumers.
func (r *Registry) Bootstrap(ctx context.Context) ([]models.TopicConfig, error) {
	if r.autoImport {
		if _, err := r.SyncFromKafka(ctx); err != nil {
			return nil, fmt.Errorf("topicregistry.Bootstrap: %w", err)
		}
	}

	configs, err := r.store.ListTopicConfigs(ctx)
	if err != nil {
		return nil, fmt.Errorf("topicregistry.Bootstrap: %w", err)
	}

	if r.notifier != nil {
		if err := r.notifier.Reload(ctx, configs); err != nil {
			return nil, fmt.Errorf("topicregistry.Bootstrap: reload: %w", err)
		}
	}

	return configs, nil
}

// SyncFromKafka imports missing Kafka topics and refreshes partition metadata for existing rows.
func (r *Registry) SyncFromKafka(ctx context.Context) (SyncResult, error) {
	topics, err := r.kafka.ListTopics(ctx)
	if err != nil {
		return SyncResult{}, fmt.Errorf("topicregistry.SyncFromKafka: %w", err)
	}

	kafkaByName := make(map[string]kafkaadmin.TopicMetadata, len(topics))
	for _, meta := range topics {
		kafkaByName[meta.Name] = meta
	}

	existing, err := r.store.ListTopicConfigs(ctx)
	if err != nil {
		return SyncResult{}, fmt.Errorf("topicregistry.SyncFromKafka: %w", err)
	}

	known := make(map[string]models.TopicConfig, len(existing))
	for _, cfg := range existing {
		known[cfg.TopicName] = cfg
	}

	result := SyncResult{}
	now := time.Now().UTC()

	for _, meta := range topics {
		if cfg, ok := known[meta.Name]; ok {
			if cfg.PartitionCount == meta.PartitionCount && cfg.ReplicationFactor == meta.ReplicationFactor {
				continue
			}
			cfg.PartitionCount = meta.PartitionCount
			cfg.ReplicationFactor = meta.ReplicationFactor
			cfg.KafkaStatus = models.KafkaStatusActive
			cfg.UpdatedAt = now
			if err := r.store.UpdateTopicKafkaMetadata(ctx, &cfg); err != nil {
				return result, fmt.Errorf("topicregistry.SyncFromKafka: update %q: %w", meta.Name, err)
			}
			result.Updated++
			continue
		}

		cfg := defaultImportedConfig(meta, now)
		if err := r.store.InsertTopicConfig(ctx, cfg); err != nil {
			return result, fmt.Errorf("topicregistry.SyncFromKafka: insert %q: %w", meta.Name, err)
		}
		result.Imported++
	}

	if result.Imported > 0 || result.Updated > 0 {
		if err := r.reload(context.Background()); err != nil {
			return result, fmt.Errorf("topicregistry.SyncFromKafka: reload: %w", err)
		}
	}

	return result, nil
}

// CreateTopic provisions Kafka and persists topic configuration.
func (r *Registry) CreateTopic(ctx context.Context, cfg *models.TopicConfig) error {
	if err := validateTopicConfig(cfg); err != nil {
		return err
	}

	exists, err := r.kafka.TopicExists(ctx, cfg.TopicName)
	if err != nil {
		return fmt.Errorf("topicregistry.CreateTopic: check exists: %w", err)
	}
	if exists {
		return ErrTopicExists
	}

	brokerCount, err := r.kafka.BrokerCount(ctx)
	if err != nil {
		return fmt.Errorf("topicregistry.CreateTopic: broker count: %w", err)
	}
	if cfg.ReplicationFactor > brokerCount {
		return fmt.Errorf("topicregistry.CreateTopic: replication_factor %d exceeds broker count %d", cfg.ReplicationFactor, brokerCount)
	}

	if err := r.kafka.CreateTopic(ctx, cfg.TopicName, cfg.PartitionCount, cfg.ReplicationFactor); err != nil {
		cfg.KafkaStatus = models.KafkaStatusError
		return fmt.Errorf("topicregistry.CreateTopic: kafka create: %w", err)
	}

	cfg.KafkaStatus = models.KafkaStatusActive
	if err := r.store.InsertTopicConfig(ctx, cfg); err != nil {
		_ = r.kafka.DeleteTopic(ctx, cfg.TopicName)
		return fmt.Errorf("topicregistry.CreateTopic: insert: %w", err)
	}

	return r.reload(context.Background())
}

// UpdatePartitions increases the Kafka partition count and updates Postgres metadata.
func (r *Registry) UpdatePartitions(ctx context.Context, id string, partitionCount int) error {
	if partitionCount < 1 || partitionCount > maxPartitionCount {
		return fmt.Errorf("topicregistry.UpdatePartitions: partition_count must be between 1 and %d", maxPartitionCount)
	}

	cfg, err := r.store.GetTopicConfig(ctx, id)
	if err != nil {
		return fmt.Errorf("topicregistry.UpdatePartitions: get: %w", err)
	}
	if partitionCount <= cfg.PartitionCount {
		return fmt.Errorf("topicregistry.UpdatePartitions: new partition count must be greater than current %d", cfg.PartitionCount)
	}

	if err := r.kafka.IncreasePartitions(ctx, cfg.TopicName, partitionCount); err != nil {
		return fmt.Errorf("topicregistry.UpdatePartitions: kafka: %w", err)
	}

	cfg.PartitionCount = partitionCount
	cfg.UpdatedAt = time.Now().UTC()
	if err := r.store.UpdateTopicKafkaMetadata(ctx, cfg); err != nil {
		return fmt.Errorf("topicregistry.UpdatePartitions: postgres: %w", err)
	}

	return r.reload(context.Background())
}

// DeleteTopic stops consumption, deletes the Kafka topic, and removes Postgres config.
func (r *Registry) DeleteTopic(ctx context.Context, id string) error {
	cfg, err := r.store.GetTopicConfig(ctx, id)
	if err != nil {
		return fmt.Errorf("topicregistry.DeleteTopic: get: %w", err)
	}

	if err := r.kafka.DeleteTopic(ctx, cfg.TopicName); err != nil {
		return fmt.Errorf("topicregistry.DeleteTopic: kafka delete: %w", err)
	}

	if err := r.store.DeleteTopicConfig(ctx, id); err != nil {
		return fmt.Errorf("topicregistry.DeleteTopic: postgres delete: %w", err)
	}

	return r.reload(context.Background())
}

// NotifyReload reloads consumers from the current Postgres state.
func (r *Registry) NotifyReload(ctx context.Context) error {
	return r.reload(ctx)
}

func (r *Registry) reload(ctx context.Context) error {
	if r.notifier == nil {
		return nil
	}
	configs, err := r.store.ListTopicConfigs(ctx)
	if err != nil {
		return fmt.Errorf("topicregistry.reload: %w", err)
	}
	return r.notifier.Reload(ctx, configs)
}

func defaultImportedConfig(meta kafkaadmin.TopicMetadata, now time.Time) *models.TopicConfig {
	partitions := meta.PartitionCount
	if partitions < 1 {
		partitions = 1
	}
	rf := meta.ReplicationFactor
	if rf < 1 {
		rf = 1
	}
	return &models.TopicConfig{
		ID:                   uuid.NewString(),
		TopicName:            meta.Name,
		PartitionCount:       partitions,
		ReplicationFactor:    rf,
		KafkaStatus:          models.KafkaStatusActive,
		MaxRetries:           3,
		RetryStrategy:        models.RetryExponential,
		RetryIntervalSeconds: 60,
		CreatedAt:            now,
		UpdatedAt:            now,
	}
}

func validateTopicConfig(cfg *models.TopicConfig) error {
	if cfg.TopicName == "" {
		return fmt.Errorf("topicregistry.validateTopicConfig: topic_name is required")
	}
	if cfg.PartitionCount < 1 || cfg.PartitionCount > maxPartitionCount {
		return fmt.Errorf("topicregistry.validateTopicConfig: partition_count must be between 1 and %d", maxPartitionCount)
	}
	if cfg.ReplicationFactor < 1 {
		return fmt.Errorf("topicregistry.validateTopicConfig: replication_factor must be >= 1")
	}
	return nil
}

// TotalPartitions returns the sum of partition counts across configs.
func TotalPartitions(configs []models.TopicConfig) int {
	total := 0
	for _, cfg := range configs {
		total += cfg.PartitionCount
	}
	return total
}
