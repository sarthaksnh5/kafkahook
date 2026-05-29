package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/kafkahook/engine/internal/models"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type mockKafkaReader struct {
	messages []kafka.Message
	index    int
	closed   bool
}

func (m *mockKafkaReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	if ctx.Err() != nil {
		return kafka.Message{}, ctx.Err()
	}
	if m.index >= len(m.messages) {
		<-ctx.Done()
		return kafka.Message{}, ctx.Err()
	}
	msg := m.messages[m.index]
	m.index++
	return msg, nil
}

func (m *mockKafkaReader) CommitMessages(ctx context.Context, msgs ...kafka.Message) error {
	return nil
}

func (m *mockKafkaReader) Close() error {
	m.closed = true
	return nil
}

func TestConsumer_Run_UnmarshalsValidMessage(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "unmarshals valid message"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload, err := json.Marshal(models.WebhookMessage{
				URL:    "https://example.com",
				Method: "POST",
			})
			require.NoError(t, err)

			reader := &mockKafkaReader{
				messages: []kafka.Message{{Topic: "webhooks", Value: payload}},
			}
			out := make(chan ConsumerMessage, 1)
			c := newConsumerWithReader(reader, out, zap.NewNop())

			ctx, cancel := context.WithCancel(context.Background())
			go func() {
				time.Sleep(50 * time.Millisecond)
				cancel()
			}()

			_ = c.Run(ctx)

			msg := <-out
			assert.Equal(t, "webhooks", msg.Topic)
			assert.NotEmpty(t, msg.MessageID)
			assert.Equal(t, "https://example.com", msg.Message.URL)
		})
	}
}

func TestConsumer_Run_SkipsInvalidJSON(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "skips invalid json"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := &mockKafkaReader{
				messages: []kafka.Message{{Topic: "webhooks", Value: []byte("not-json")}},
			}
			out := make(chan ConsumerMessage, 1)
			c := newConsumerWithReader(reader, out, zap.NewNop())

			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()

			err := c.Run(ctx)
			assert.True(t, errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled))
			assert.Len(t, out, 0)
		})
	}
}

func TestConsumer_Run_SkipsMissingURL(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "skips missing url"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload, _ := json.Marshal(models.WebhookMessage{Method: "POST"})
			reader := &mockKafkaReader{
				messages: []kafka.Message{{Topic: "webhooks", Value: payload}},
			}
			out := make(chan ConsumerMessage, 1)
			c := newConsumerWithReader(reader, out, zap.NewNop())

			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()

			_ = c.Run(ctx)
			assert.Len(t, out, 0)
		})
	}
}

func TestConsumer_Run_SkipsMissingMethod(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "skips missing method"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload, _ := json.Marshal(models.WebhookMessage{URL: "https://example.com"})
			reader := &mockKafkaReader{
				messages: []kafka.Message{{Topic: "webhooks", Value: payload}},
			}
			out := make(chan ConsumerMessage, 1)
			c := newConsumerWithReader(reader, out, zap.NewNop())

			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()

			_ = c.Run(ctx)
			assert.Len(t, out, 0)
		})
	}
}

func TestConsumer_Run_StopsOnContextCancellation(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "stops on context cancellation"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reader := &mockKafkaReader{}
			out := make(chan ConsumerMessage, 1)
			c := newConsumerWithReader(reader, out, zap.NewNop())

			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			err := c.Run(ctx)
			assert.Error(t, err)
		})
	}
}
