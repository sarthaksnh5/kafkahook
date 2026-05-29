package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/kafkahook/engine/internal/models"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"
)

// ConsumerMessage is a validated Kafka message ready for the delivery pipeline.
type ConsumerMessage struct {
	Topic     string               `json:"topic"`
	MessageID string               `json:"message_id"`
	Message   models.WebhookMessage `json:"message"`
}

type messageReader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

// Consumer reads messages from Kafka and forwards them to the pipeline.
type Consumer struct {
	reader        messageReader
	out           chan<- ConsumerMessage
	logger        *zap.Logger
	commitEnabled bool
}

// NewConsumer creates a Consumer for the given Kafka configuration.
func NewConsumer(cfg ConsumerConfig, out chan<- ConsumerMessage, l *zap.Logger) *Consumer {
	readerCfg := kafka.ReaderConfig{
		Brokers:        cfg.Brokers,
		Topic:          cfg.Topic,
		GroupID:        cfg.GroupID,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: time.Second,
	}
	if cfg.Partition != nil {
		readerCfg.Partition = *cfg.Partition
	}

	reader := kafka.NewReader(readerCfg)
	return &Consumer{
		reader:        reader,
		out:           out,
		logger:        l,
		commitEnabled: cfg.GroupID != "",
	}
}

// NewConsumerFromParams creates a Consumer using broker list and topic parameters.
func NewConsumerFromParams(brokers []string, topic, groupID string, out chan<- ConsumerMessage, l *zap.Logger) *Consumer {
	return NewConsumer(ConsumerConfig{
		Brokers: brokers,
		Topic:   topic,
		GroupID: groupID,
	}, out, l)
}

// newConsumerWithReader creates a Consumer with a custom reader (for tests).
func newConsumerWithReader(reader messageReader, out chan<- ConsumerMessage, l *zap.Logger) *Consumer {
	return &Consumer{
		reader:        reader,
		out:           out,
		logger:        l,
		commitEnabled: true,
	}
}

// Run consumes messages from Kafka until the context is cancelled.
func (c *Consumer) Run(ctx context.Context) error {
	defer func() { _ = c.reader.Close() }()

	for {
		kafkaMsg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("consumer.Run: fetch message: %w", err)
		}

		var webhook models.WebhookMessage
		if err := json.Unmarshal(kafkaMsg.Value, &webhook); err != nil {
			c.logger.Error("consumer: invalid json, skipping",
				zap.Error(err),
				zap.String("topic", kafkaMsg.Topic),
			)
			if err := c.commitMessage(ctx, kafkaMsg); err != nil {
				return fmt.Errorf("consumer.Run: commit after bad json: %w", err)
			}
			continue
		}

		if webhook.URL == "" || webhook.Method == "" {
			c.logger.Error("consumer: missing url or method, skipping",
				zap.String("topic", kafkaMsg.Topic),
			)
			if err := c.commitMessage(ctx, kafkaMsg); err != nil {
				return fmt.Errorf("consumer.Run: commit after validation: %w", err)
			}
			continue
		}

		messageID := uuid.NewString()
		outMsg := ConsumerMessage{
			Topic:     kafkaMsg.Topic,
			MessageID: messageID,
			Message:   webhook,
		}

		select {
		case c.out <- outMsg:
		case <-ctx.Done():
			return ctx.Err()
		}

		c.logger.Info("consumer: message consumed",
			zap.String("topic", kafkaMsg.Topic),
			zap.String("message_id", messageID),
			zap.String("url", webhook.URL),
		)

		if err := c.commitMessage(ctx, kafkaMsg); err != nil {
			return fmt.Errorf("consumer.Run: commit: %w", err)
		}
	}
}

func (c *Consumer) commitMessage(ctx context.Context, msg kafka.Message) error {
	if !c.commitEnabled {
		return nil
	}
	return c.reader.CommitMessages(ctx, msg)
}

// Close closes the underlying Kafka reader.
func (c *Consumer) Close() error {
	return c.reader.Close()
}
