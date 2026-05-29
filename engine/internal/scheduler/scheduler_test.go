package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/joho/godotenv"
	"github.com/kafkahook/engine/internal/models"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestMain(m *testing.M) {
	_ = godotenv.Load("../../.env")
	os.Exit(m.Run())
}

func setupSchedulerTest(t *testing.T) (*Scheduler, *redis.Client, chan ScheduledMessage) {
	t.Helper()

	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("REDIS_ADDR not set")
	}

	client := redis.NewClient(&redis.Options{Addr: addr})
	ctx := context.Background()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Skipf("redis not available: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	require.NoError(t, client.Del(context.Background(), scheduledKey).Err())

	out := make(chan ScheduledMessage, 10)
	sched := New(client, out, zap.NewNop())
	return sched, client, out
}

func testScheduledMessage(id string, at time.Time) ScheduledMessage {
	return ScheduledMessage{
		ID:            id,
		MessageID:     "msg-" + id,
		Topic:         "webhooks",
		Message:       models.WebhookMessage{URL: "https://example.com", Method: "POST"},
		ScheduledAt:   at,
		AttemptNumber: 1,
	}
}

func marshalMember(t *testing.T, msg ScheduledMessage) string {
	t.Helper()
	data, err := json.Marshal(msg)
	require.NoError(t, err)
	return string(data)
}

func TestScheduler_Schedule_StoresMessageWithCorrectScore(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "stores message with correct score"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sched, client, _ := setupSchedulerTest(t)
			ctx := context.Background()
			at := time.Now().UTC().Add(time.Hour)

			msg := testScheduledMessage("sched-1", at)
			require.NoError(t, sched.Schedule(ctx, msg))

			score, err := client.ZScore(ctx, scheduledKey, marshalMember(t, msg)).Result()
			require.NoError(t, err)
			assert.Equal(t, float64(at.Unix()), score)
		})
	}
}

func TestScheduler_Schedule_ReturnsErrorOnRedisFailure(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "returns error when redis client is nil"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sched := New(nil, make(chan ScheduledMessage, 1), zap.NewNop())
			err := sched.Schedule(context.Background(), testScheduledMessage("x", time.Now()))
			require.Error(t, err)
		})
	}
}

func TestScheduler_PollDue_DeliversDueMessages(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "delivers due messages"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sched, _, out := setupSchedulerTest(t)
			ctx := context.Background()

			msg := testScheduledMessage("due-1", time.Now().UTC().Add(-time.Second))
			require.NoError(t, sched.Schedule(ctx, msg))
			require.NoError(t, sched.pollDue(ctx))

			select {
			case got := <-out:
				assert.Equal(t, msg.ID, got.ID)
			default:
				t.Fatal("expected message on output channel")
			}
		})
	}
}

func TestScheduler_PollDue_SkipsMessagesNotYetDue(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "skips messages not yet due"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sched, client, out := setupSchedulerTest(t)
			ctx := context.Background()

			msg := testScheduledMessage("future-1", time.Now().UTC().Add(time.Hour))
			require.NoError(t, sched.Schedule(ctx, msg))
			require.NoError(t, sched.pollDue(ctx))

			count, err := client.ZCard(ctx, scheduledKey).Result()
			require.NoError(t, err)
			assert.Equal(t, int64(1), count)

			select {
			case <-out:
				t.Fatal("did not expect message on output channel")
			default:
			}
		})
	}
}

func TestScheduler_Cancel_RemovesScheduledMessage(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "removes scheduled message"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sched, client, _ := setupSchedulerTest(t)
			ctx := context.Background()

			msg := testScheduledMessage("cancel-1", time.Now().UTC().Add(time.Hour))
			require.NoError(t, sched.Schedule(ctx, msg))
			require.NoError(t, sched.Cancel(ctx, msg.ID))

			count, err := client.ZCard(ctx, scheduledKey).Result()
			require.NoError(t, err)
			assert.Equal(t, int64(0), count)
		})
	}
}

func TestScheduler_Cancel_ReturnsErrorWhenNotFound(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "returns error when not found"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sched, _, _ := setupSchedulerTest(t)
			err := sched.Cancel(context.Background(), "missing-id")
			require.Error(t, err)
			assert.True(t, errors.Is(err, ErrNotFound))
		})
	}
}

func TestScheduler_List_ReturnsSortedByScheduledAt(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "returns sorted by scheduled_at"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sched, _, _ := setupSchedulerTest(t)
			ctx := context.Background()

			later := testScheduledMessage("list-2", time.Now().UTC().Add(2*time.Hour))
			sooner := testScheduledMessage("list-1", time.Now().UTC().Add(time.Hour))
			require.NoError(t, sched.Schedule(ctx, later))
			require.NoError(t, sched.Schedule(ctx, sooner))

			messages, err := sched.List(ctx)
			require.NoError(t, err)
			require.Len(t, messages, 2)
			assert.Equal(t, "list-1", messages[0].ID)
			assert.Equal(t, "list-2", messages[1].ID)
		})
	}
}

func TestScheduler_List_ReturnsEmptyWhenNone(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "returns empty when none"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sched, _, _ := setupSchedulerTest(t)
			messages, err := sched.List(context.Background())
			require.NoError(t, err)
			assert.NotNil(t, messages)
			assert.Len(t, messages, 0)
		})
	}
}

func TestScheduler_Run_StopsOnContextCancellation(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "returns error when context is cancelled"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sched, _, _ := setupSchedulerTest(t)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			err := sched.Run(ctx)
			assert.Error(t, err)
		})
	}
}
