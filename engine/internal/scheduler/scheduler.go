package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/kafkahook/engine/internal/models"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

const scheduledKey = "kafkahook:scheduled"

// ScheduledMessage represents a webhook message waiting for future delivery.
type ScheduledMessage struct {
	ID            string                `json:"id"`
	MessageID     string                `json:"message_id"`
	Topic         string                `json:"topic"`
	Message       models.WebhookMessage `json:"message"`
	ScheduledAt   time.Time             `json:"scheduled_at"`
	AttemptNumber int                   `json:"attempt_number"`
}

// Scheduler stores future deliveries in a Redis sorted set and polls for due messages.
type Scheduler struct {
	redis  *redis.Client
	out    chan<- ScheduledMessage
	logger *zap.Logger
}

// New creates a Scheduler backed by the given Redis client and outbound channel.
func New(r *redis.Client, out chan<- ScheduledMessage, l *zap.Logger) *Scheduler {
	return &Scheduler{
		redis:  r,
		out:    out,
		logger: l,
	}
}

// Schedule adds a message to the Redis sorted set for future delivery.
func (s *Scheduler) Schedule(ctx context.Context, msg ScheduledMessage) error {
	if s.redis == nil {
		return fmt.Errorf("scheduler.Schedule: redis client is nil")
	}

	data, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("scheduler.Schedule: marshal: %w", err)
	}

	if err := s.redis.ZAdd(ctx, scheduledKey, redis.Z{
		Score:  float64(msg.ScheduledAt.Unix()),
		Member: string(data),
	}).Err(); err != nil {
		return fmt.Errorf("scheduler.Schedule: %w", err)
	}

	return nil
}

// Run polls Redis every second for due messages until the context is cancelled.
func (s *Scheduler) Run(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := s.pollDue(ctx); err != nil && ctx.Err() == nil {
				s.logger.Error("scheduler poll failed", zap.Error(err))
			}
		}
	}
}

func (s *Scheduler) pollDue(ctx context.Context) error {
	now := float64(time.Now().UTC().Unix())

	members, err := s.redis.ZRangeByScore(ctx, scheduledKey, &redis.ZRangeBy{
		Min: "0",
		Max: fmt.Sprintf("%f", now),
	}).Result()
	if err != nil {
		return fmt.Errorf("scheduler.pollDue: zrangebyscore: %w", err)
	}

	if len(members) == 0 {
		return nil
	}

	pipe := s.redis.Pipeline()
	for _, member := range members {
		pipe.ZRem(ctx, scheduledKey, member)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("scheduler.pollDue: zrem pipeline: %w", err)
	}

	for _, member := range members {
		var msg ScheduledMessage
		if err := json.Unmarshal([]byte(member), &msg); err != nil {
			s.logger.Error("scheduler.pollDue: unmarshal failed", zap.Error(err))
			continue
		}

		select {
		case s.out <- msg:
		default:
			s.logger.Warn("scheduler output channel full, re-adding message",
				zap.String("id", msg.ID),
			)
			if err := s.Schedule(ctx, msg); err != nil {
				s.logger.Error("scheduler.pollDue: re-schedule failed", zap.Error(err))
			}
		}
	}

	return nil
}

// Cancel removes a scheduled message by its ID.
func (s *Scheduler) Cancel(ctx context.Context, id string) error {
	var (
		cursor uint64
		found  bool
	)

	for {
		keys, nextCursor, err := s.redis.ZScan(ctx, scheduledKey, cursor, "*", 100).Result()
		if err != nil {
			return fmt.Errorf("scheduler.Cancel: zscan: %w", err)
		}

		for i := 0; i < len(keys); i += 2 {
			member := keys[i]
			var msg ScheduledMessage
			if err := json.Unmarshal([]byte(member), &msg); err != nil {
				continue
			}
			if msg.ID != id {
				continue
			}

			if err := s.redis.ZRem(ctx, scheduledKey, member).Err(); err != nil {
				return fmt.Errorf("scheduler.Cancel: zrem: %w", err)
			}
			found = true
			break
		}

		if found {
			return nil
		}

		cursor = nextCursor
		if cursor == 0 {
			break
		}
	}

	return fmt.Errorf("scheduler.Cancel: %w", ErrNotFound)
}

// List returns all scheduled messages sorted by scheduled_at ascending.
func (s *Scheduler) List(ctx context.Context) ([]ScheduledMessage, error) {
	members, err := s.redis.ZRangeByScore(ctx, scheduledKey, &redis.ZRangeBy{
		Min: "0",
		Max: "+inf",
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("scheduler.List: %w", err)
	}

	messages := make([]ScheduledMessage, 0, len(members))
	for _, member := range members {
		var msg ScheduledMessage
		if err := json.Unmarshal([]byte(member), &msg); err != nil {
			return nil, fmt.Errorf("scheduler.List: unmarshal: %w", err)
		}
		messages = append(messages, msg)
	}

	sort.Slice(messages, func(i, j int) bool {
		return messages[i].ScheduledAt.Before(messages[j].ScheduledAt)
	})

	if messages == nil {
		messages = []ScheduledMessage{}
	}

	return messages, nil
}

// ErrNotFound indicates a scheduled message was not found.
var ErrNotFound = errors.New("scheduled message not found")
