package store

import (
	"context"
	"time"

	"github.com/kafkahook/engine/internal/models"
)

// LogFilter defines query parameters for listing delivery logs.
type LogFilter struct {
	Status    *models.DeliveryStatus
	Topic     string
	Limit     int
	Offset    int
	Since     *time.Time
	Until     *time.Time
}

// Store defines persistence operations for delivery logs, topic configs, and stats.
type Store interface {
	// Logs
	InsertDeliveryLog(ctx context.Context, log *models.DeliveryLog) error
	GetDeliveryLog(ctx context.Context, id string) (*models.DeliveryLog, error)
	ListDeliveryLogs(ctx context.Context, filter LogFilter) ([]models.DeliveryLog, int, error)
	UpdateDeliveryLogStatus(ctx context.Context, id string, status models.DeliveryStatus) error

	// Topics
	InsertTopicConfig(ctx context.Context, t *models.TopicConfig) error
	GetTopicConfig(ctx context.Context, id string) (*models.TopicConfig, error)
	GetTopicConfigByName(ctx context.Context, name string) (*models.TopicConfig, error)
	ListTopicConfigs(ctx context.Context) ([]models.TopicConfig, error)
	UpdateTopicConfig(ctx context.Context, t *models.TopicConfig) error
	UpdateTopicKafkaMetadata(ctx context.Context, t *models.TopicConfig) error
	DeleteTopicConfig(ctx context.Context, id string) error

	// Stats
	GetStats(ctx context.Context) (*models.Stats, error)
}
