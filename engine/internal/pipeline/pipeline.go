package pipeline

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/kafkahook/engine/internal/consumer"
	"github.com/kafkahook/engine/internal/delivery"
	"github.com/kafkahook/engine/internal/scheduler"
	"go.uber.org/zap"
)

// Run routes consumer messages to immediate delivery or the Redis scheduler.
func Run(
	ctx context.Context,
	in <-chan consumer.ConsumerMessage,
	deliveryCh chan<- delivery.DeliveryMessage,
	sched *scheduler.Scheduler,
	logger *zap.Logger,
) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-in:
			if !ok {
				return
			}
			routeMessage(ctx, msg, deliveryCh, sched, logger)
		}
	}
}

func routeMessage(
	ctx context.Context,
	msg consumer.ConsumerMessage,
	deliveryCh chan<- delivery.DeliveryMessage,
	sched *scheduler.Scheduler,
	logger *zap.Logger,
) {
	now := time.Now().UTC()
	scheduledAt := msg.Message.ScheduledAt

	if scheduledAt != nil && scheduledAt.After(now) {
		schedMsg := scheduler.ScheduledMessage{
			ID:            uuid.NewString(),
			MessageID:     msg.MessageID,
			Topic:         msg.Topic,
			Message:       msg.Message,
			ScheduledAt:   scheduledAt.UTC(),
			AttemptNumber: 1,
		}
		if err := sched.Schedule(ctx, schedMsg); err != nil {
			logger.Error("pipeline: schedule failed",
				zap.Error(err),
				zap.String("message_id", msg.MessageID),
			)
		}
		return
	}

	select {
	case deliveryCh <- delivery.DeliveryMessage{
		Topic:         msg.Topic,
		MessageID:     msg.MessageID,
		Message:       msg.Message,
		AttemptNumber: 1,
	}:
	case <-ctx.Done():
	}
}
