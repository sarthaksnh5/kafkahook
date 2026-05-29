package consumer

import (
	"context"
	"fmt"
	"sync"

	"github.com/kafkahook/engine/config"
	"github.com/kafkahook/engine/internal/models"
	"go.uber.org/zap"
)

// Manager starts and stops Kafka consumers for registered topics.
type Manager struct {
	brokers       []string
	groupIDPrefix string
	mode          config.ConsumerMode
	out           chan<- ConsumerMessage
	logger        *zap.Logger

	mu      sync.Mutex
	running map[string]context.CancelFunc
}

// NewManager creates a Manager for dynamic multi-topic consumption.
func NewManager(brokers []string, groupIDPrefix string, mode config.ConsumerMode, out chan<- ConsumerMessage, l *zap.Logger) *Manager {
	return &Manager{
		brokers:       brokers,
		groupIDPrefix: groupIDPrefix,
		mode:          mode,
		out:           out,
		logger:        l,
		running:       make(map[string]context.CancelFunc),
	}
}

// Reload reconciles running consumers with the provided topic configurations.
func (m *Manager) Reload(ctx context.Context, configs []models.TopicConfig) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	for topic, cancel := range m.running {
		cancel()
		delete(m.running, topic)
	}

	for _, cfg := range configs {
		topicCtx, cancel := context.WithCancel(ctx)
		m.running[cfg.TopicName] = cancel

		if err := m.startTopicConsumers(topicCtx, cfg); err != nil {
			cancel()
			return fmt.Errorf("consumer.Manager.Reload: topic %q: %w", cfg.TopicName, err)
		}
	}

	return nil
}

func (m *Manager) startTopicConsumers(ctx context.Context, cfg models.TopicConfig) error {
	if m.mode == config.ConsumerModeGroup {
		groupID := fmt.Sprintf("%s-%s", m.groupIDPrefix, cfg.TopicName)
		c := NewConsumer(ConsumerConfig{
			Brokers: m.brokers,
			Topic:   cfg.TopicName,
			GroupID: groupID,
		}, m.out, m.logger)
		go func() {
			if err := c.Run(ctx); err != nil && ctx.Err() == nil {
				m.logger.Error("consumer manager: group consumer stopped", zap.String("topic", cfg.TopicName), zap.Error(err))
			}
		}()
		return nil
	}

	for i := 0; i < cfg.PartitionCount; i++ {
		partition := i
		c := NewConsumer(ConsumerConfig{
			Brokers:   m.brokers,
			Topic:     cfg.TopicName,
			Partition: &partition,
		}, m.out, m.logger)
		go func(partitionID int) {
			if err := c.Run(ctx); err != nil && ctx.Err() == nil {
				m.logger.Error("consumer manager: partition consumer stopped",
					zap.String("topic", cfg.TopicName),
					zap.Int("partition", partitionID),
					zap.Error(err),
				)
			}
		}(partition)
	}
	return nil
}

// Stop shuts down all running consumers.
func (m *Manager) Stop() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for topic, cancel := range m.running {
		cancel()
		delete(m.running, topic)
	}
}
