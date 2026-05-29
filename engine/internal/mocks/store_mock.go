package mocks

import (
	"context"

	"github.com/kafkahook/engine/internal/models"
	"github.com/kafkahook/engine/internal/store"
	"github.com/stretchr/testify/mock"
)

// MockStore is a testify mock implementation of store.Store.
type MockStore struct {
	mock.Mock
}

// InsertDeliveryLog mocks inserting a delivery log.
func (m *MockStore) InsertDeliveryLog(ctx context.Context, log *models.DeliveryLog) error {
	args := m.Called(ctx, log)
	return args.Error(0)
}

// GetDeliveryLog mocks retrieving a delivery log by ID.
func (m *MockStore) GetDeliveryLog(ctx context.Context, id string) (*models.DeliveryLog, error) {
	args := m.Called(ctx, id)
	log, _ := args.Get(0).(*models.DeliveryLog)
	return log, args.Error(1)
}

// ListDeliveryLogs mocks listing delivery logs.
func (m *MockStore) ListDeliveryLogs(ctx context.Context, filter store.LogFilter) ([]models.DeliveryLog, int, error) {
	args := m.Called(ctx, filter)
	logs, _ := args.Get(0).([]models.DeliveryLog)
	return logs, args.Int(1), args.Error(2)
}

// UpdateDeliveryLogStatus mocks updating a delivery log status.
func (m *MockStore) UpdateDeliveryLogStatus(ctx context.Context, id string, status models.DeliveryStatus) error {
	args := m.Called(ctx, id, status)
	return args.Error(0)
}

// InsertTopicConfig mocks inserting a topic config.
func (m *MockStore) InsertTopicConfig(ctx context.Context, t *models.TopicConfig) error {
	args := m.Called(ctx, t)
	return args.Error(0)
}

// GetTopicConfig mocks retrieving a topic config by ID.
func (m *MockStore) GetTopicConfig(ctx context.Context, id string) (*models.TopicConfig, error) {
	args := m.Called(ctx, id)
	cfg, _ := args.Get(0).(*models.TopicConfig)
	return cfg, args.Error(1)
}

// GetTopicConfigByName mocks retrieving a topic config by name.
func (m *MockStore) GetTopicConfigByName(ctx context.Context, name string) (*models.TopicConfig, error) {
	args := m.Called(ctx, name)
	cfg, _ := args.Get(0).(*models.TopicConfig)
	return cfg, args.Error(1)
}

// ListTopicConfigs mocks listing topic configs.
func (m *MockStore) ListTopicConfigs(ctx context.Context) ([]models.TopicConfig, error) {
	args := m.Called(ctx)
	cfgs, _ := args.Get(0).([]models.TopicConfig)
	return cfgs, args.Error(1)
}

// UpdateTopicConfig mocks updating a topic config.
func (m *MockStore) UpdateTopicConfig(ctx context.Context, t *models.TopicConfig) error {
	args := m.Called(ctx, t)
	return args.Error(0)
}

// UpdateTopicKafkaMetadata mocks updating Kafka metadata on a topic config.
func (m *MockStore) UpdateTopicKafkaMetadata(ctx context.Context, t *models.TopicConfig) error {
	args := m.Called(ctx, t)
	return args.Error(0)
}

// DeleteTopicConfig mocks deleting a topic config.
func (m *MockStore) DeleteTopicConfig(ctx context.Context, id string) error {
	args := m.Called(ctx, id)
	return args.Error(0)
}

// GetStats mocks retrieving delivery stats.
func (m *MockStore) GetStats(ctx context.Context) (*models.Stats, error) {
	args := m.Called(ctx)
	stats, _ := args.Get(0).(*models.Stats)
	return stats, args.Error(1)
}
