package store

import (
	"context"
	"database/sql"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/jmoiron/sqlx"
	"github.com/joho/godotenv"
	"github.com/kafkahook/engine/internal/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	_ = godotenv.Load("../../.env")
	os.Exit(m.Run())
}

func setupTestStore(t *testing.T) (*PostgresStore, *sqlx.Tx) {
	t.Helper()

	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Skip("POSTGRES_DSN not set")
	}

	db, err := sqlx.Connect("pgx", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	tx, err := db.BeginTxx(context.Background(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	// Isolate each test from committed dev data; rollback restores rows after the test.
	_, err = tx.ExecContext(context.Background(), "TRUNCATE TABLE delivery_logs, topic_configs")
	require.NoError(t, err)

	return &PostgresStore{q: tx}, tx
}

func ptrStatus(status models.DeliveryStatus) *models.DeliveryStatus {
	return &status
}

func ptrTime(value time.Time) *time.Time {
	return &value
}

func testDeliveryLog(id string, topic string, status models.DeliveryStatus, createdAt time.Time) *models.DeliveryLog {
	responseCode := 200
	responseBody := "ok"
	durationMs := int64(42)

	return &models.DeliveryLog{
		ID:            id,
		Topic:         topic,
		MessageID:       "msg-" + id,
		URL:           "https://example.com/webhook",
		Method:        "POST",
		PayloadSent:   map[string]any{"event": "test"},
		HeadersSent:   map[string]string{"X-Test": "true"},
		ResponseCode:  &responseCode,
		ResponseBody:  &responseBody,
		DurationMs:    &durationMs,
		Status:        status,
		AttemptNumber: 1,
		AttemptedAt:   createdAt,
		CreatedAt:     createdAt,
	}
}

func testTopicConfig(id, name string) *models.TopicConfig {
	now := time.Now().UTC().Truncate(time.Microsecond)
	return &models.TopicConfig{
		ID:                   id,
		TopicName:            name,
		PartitionCount:       3,
		ReplicationFactor:    1,
		KafkaStatus:          models.KafkaStatusActive,
		MaxRetries:           3,
		RetryStrategy:        models.RetryExponential,
		RetryIntervalSeconds: 60,
		CreatedAt:            now,
		UpdatedAt:            now,
	}
}

func TestPostgresStore_InsertDeliveryLog_GetDeliveryLog(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(t *testing.T, s *PostgresStore)
		wantErr bool
	}{
		{
			name: "inserts and retrieves delivery log",
			setup: func(t *testing.T, s *PostgresStore) {
				log := testDeliveryLog(
					"11111111-1111-1111-1111-111111111111",
					"webhooks",
					models.StatusSuccess,
					time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC),
				)
				require.NoError(t, s.InsertDeliveryLog(context.Background(), log))

				got, err := s.GetDeliveryLog(context.Background(), log.ID)
				require.NoError(t, err)
				assert.Equal(t, log.ID, got.ID)
				assert.Equal(t, log.Topic, got.Topic)
				assert.Equal(t, log.Status, got.Status)
				assert.Equal(t, log.PayloadSent, got.PayloadSent)
				assert.Equal(t, log.HeadersSent, got.HeadersSent)
			},
		},
		{
			name: "returns error when delivery log not found",
			setup: func(t *testing.T, s *PostgresStore) {
				_, err := s.GetDeliveryLog(context.Background(), "99999999-9999-9999-9999-999999999999")
				require.Error(t, err)
				assert.ErrorIs(t, err, sql.ErrNoRows)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, _ := setupTestStore(t)
			tt.setup(t, s)
		})
	}
}

func TestPostgresStore_ListDeliveryLogs(t *testing.T) {
	baseTime := time.Date(2025, 6, 1, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name          string
		filter        LogFilter
		insertLogs    []*models.DeliveryLog
		wantCount     int
		wantTotal     int
		wantFirstID   string
	}{
		{
			name: "returns all logs without filters",
			insertLogs: []*models.DeliveryLog{
				testDeliveryLog("11111111-1111-1111-1111-111111111101", "alpha", models.StatusSuccess, baseTime),
				testDeliveryLog("11111111-1111-1111-1111-111111111102", "beta", models.StatusFailed, baseTime.Add(time.Hour)),
			},
			filter:      LogFilter{Limit: 10},
			wantCount:   2,
			wantTotal:   2,
			wantFirstID: "11111111-1111-1111-1111-111111111102",
		},
		{
			name: "filters by status",
			insertLogs: []*models.DeliveryLog{
				testDeliveryLog("11111111-1111-1111-1111-111111111201", "alpha", models.StatusSuccess, baseTime),
				testDeliveryLog("11111111-1111-1111-1111-111111111202", "alpha", models.StatusFailed, baseTime.Add(time.Minute)),
			},
			filter:      LogFilter{Status: ptrStatus(models.StatusFailed), Limit: 10},
			wantCount:   1,
			wantTotal:   1,
			wantFirstID: "11111111-1111-1111-1111-111111111202",
		},
		{
			name: "filters by topic",
			insertLogs: []*models.DeliveryLog{
				testDeliveryLog("11111111-1111-1111-1111-111111111301", "orders", models.StatusSuccess, baseTime),
				testDeliveryLog("11111111-1111-1111-1111-111111111302", "users", models.StatusSuccess, baseTime.Add(time.Minute)),
			},
			filter:      LogFilter{Topic: "orders", Limit: 10},
			wantCount:   1,
			wantTotal:   1,
			wantFirstID: "11111111-1111-1111-1111-111111111301",
		},
		{
			name: "filters by date range",
			insertLogs: []*models.DeliveryLog{
				testDeliveryLog("11111111-1111-1111-1111-111111111401", "alpha", models.StatusSuccess, baseTime),
				testDeliveryLog("11111111-1111-1111-1111-111111111402", "alpha", models.StatusSuccess, baseTime.Add(48*time.Hour)),
			},
			filter: LogFilter{
				Since: ptrTime(baseTime.Add(-time.Hour)),
				Until: ptrTime(baseTime.Add(2 * time.Hour)),
				Limit: 10,
			},
			wantCount:   1,
			wantTotal:   1,
			wantFirstID: "11111111-1111-1111-1111-111111111401",
		},
		{
			name: "applies pagination",
			insertLogs: []*models.DeliveryLog{
				testDeliveryLog("11111111-1111-1111-1111-111111111501", "alpha", models.StatusSuccess, baseTime),
				testDeliveryLog("11111111-1111-1111-1111-111111111502", "alpha", models.StatusSuccess, baseTime.Add(time.Minute)),
				testDeliveryLog("11111111-1111-1111-1111-111111111503", "alpha", models.StatusSuccess, baseTime.Add(2*time.Minute)),
			},
			filter:      LogFilter{Limit: 1, Offset: 1},
			wantCount:   1,
			wantTotal:   3,
			wantFirstID: "11111111-1111-1111-1111-111111111502",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, _ := setupTestStore(t)
			ctx := context.Background()

			for _, log := range tt.insertLogs {
				require.NoError(t, s.InsertDeliveryLog(ctx, log))
			}

			logs, total, err := s.ListDeliveryLogs(ctx, tt.filter)
			require.NoError(t, err)
			assert.Len(t, logs, tt.wantCount)
			assert.Equal(t, tt.wantTotal, total)
			if tt.wantCount > 0 {
				assert.Equal(t, tt.wantFirstID, logs[0].ID)
			}
		})
	}
}

func TestPostgresStore_UpdateDeliveryLogStatus(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(t *testing.T, s *PostgresStore)
		wantErr bool
	}{
		{
			name: "updates delivery log status",
			setup: func(t *testing.T, s *PostgresStore) {
				ctx := context.Background()
				log := testDeliveryLog(
					"22222222-2222-2222-2222-222222222201",
					"webhooks",
					models.StatusFailed,
					time.Now().UTC(),
				)
				require.NoError(t, s.InsertDeliveryLog(ctx, log))
				require.NoError(t, s.UpdateDeliveryLogStatus(ctx, log.ID, models.StatusRetrying))

				got, err := s.GetDeliveryLog(ctx, log.ID)
				require.NoError(t, err)
				assert.Equal(t, models.StatusRetrying, got.Status)
			},
		},
		{
			name: "returns error when delivery log not found",
			setup: func(t *testing.T, s *PostgresStore) {
				err := s.UpdateDeliveryLogStatus(
					context.Background(),
					"99999999-9999-9999-9999-999999999999",
					models.StatusDead,
				)
				require.Error(t, err)
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, _ := setupTestStore(t)
			tt.setup(t, s)
		})
	}
}

func TestPostgresStore_TopicConfig(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, s *PostgresStore)
	}{
		{
			name: "inserts and retrieves topic config by id and name",
			setup: func(t *testing.T, s *PostgresStore) {
				ctx := context.Background()
				cfg := testTopicConfig("33333333-3333-3333-3333-333333333301", "orders")
				require.NoError(t, s.InsertTopicConfig(ctx, cfg))

				byID, err := s.GetTopicConfig(ctx, cfg.ID)
				require.NoError(t, err)
				assert.Equal(t, cfg.TopicName, byID.TopicName)

				byName, err := s.GetTopicConfigByName(ctx, cfg.TopicName)
				require.NoError(t, err)
				assert.Equal(t, cfg.ID, byName.ID)
			},
		},
		{
			name: "returns error when topic config not found by id",
			setup: func(t *testing.T, s *PostgresStore) {
				_, err := s.GetTopicConfig(context.Background(), "99999999-9999-9999-9999-999999999999")
				require.Error(t, err)
				assert.ErrorIs(t, err, sql.ErrNoRows)
			},
		},
		{
			name: "returns error when topic config not found by name",
			setup: func(t *testing.T, s *PostgresStore) {
				_, err := s.GetTopicConfigByName(context.Background(), "missing-topic")
				require.Error(t, err)
				assert.ErrorIs(t, err, sql.ErrNoRows)
			},
		},
		{
			name: "lists topic configs",
			setup: func(t *testing.T, s *PostgresStore) {
				ctx := context.Background()
				cfgA := testTopicConfig("33333333-3333-3333-3333-333333333302", "alpha")
				cfgB := testTopicConfig("33333333-3333-3333-3333-333333333303", "beta")
				require.NoError(t, s.InsertTopicConfig(ctx, cfgA))
				require.NoError(t, s.InsertTopicConfig(ctx, cfgB))

				configs, err := s.ListTopicConfigs(ctx)
				require.NoError(t, err)
				require.Len(t, configs, 2)
				assert.Equal(t, "alpha", configs[0].TopicName)
				assert.Equal(t, "beta", configs[1].TopicName)
			},
		},
		{
			name: "updates topic config",
			setup: func(t *testing.T, s *PostgresStore) {
				ctx := context.Background()
				cfg := testTopicConfig("33333333-3333-3333-3333-333333333304", "updates")
				require.NoError(t, s.InsertTopicConfig(ctx, cfg))

				cfg.MaxRetries = 10
				cfg.RetryStrategy = models.RetryFixed
				cfg.RetryIntervalSeconds = 120
				cfg.UpdatedAt = time.Now().UTC().Truncate(time.Microsecond)
				require.NoError(t, s.UpdateTopicConfig(ctx, cfg))

				got, err := s.GetTopicConfig(ctx, cfg.ID)
				require.NoError(t, err)
				assert.Equal(t, 10, got.MaxRetries)
				assert.Equal(t, models.RetryFixed, got.RetryStrategy)
				assert.Equal(t, 120, got.RetryIntervalSeconds)
			},
		},
		{
			name: "returns error when updating missing topic config",
			setup: func(t *testing.T, s *PostgresStore) {
				cfg := testTopicConfig("99999999-9999-9999-9999-999999999999", "missing")
				err := s.UpdateTopicConfig(context.Background(), cfg)
				require.Error(t, err)
			},
		},
		{
			name: "updates topic kafka metadata",
			setup: func(t *testing.T, s *PostgresStore) {
				ctx := context.Background()
				cfg := testTopicConfig("33333333-3333-3333-3333-333333333306", "metadata")
				require.NoError(t, s.InsertTopicConfig(ctx, cfg))

				cfg.PartitionCount = 6
				cfg.ReplicationFactor = 2
				cfg.KafkaStatus = models.KafkaStatusActive
				cfg.UpdatedAt = time.Now().UTC().Truncate(time.Microsecond)
				require.NoError(t, s.UpdateTopicKafkaMetadata(ctx, cfg))

				got, err := s.GetTopicConfig(ctx, cfg.ID)
				require.NoError(t, err)
				assert.Equal(t, 6, got.PartitionCount)
				assert.Equal(t, 2, got.ReplicationFactor)
			},
		},
		{
			name: "deletes topic config",
			setup: func(t *testing.T, s *PostgresStore) {
				ctx := context.Background()
				cfg := testTopicConfig("33333333-3333-3333-3333-333333333305", "delete-me")
				require.NoError(t, s.InsertTopicConfig(ctx, cfg))
				require.NoError(t, s.DeleteTopicConfig(ctx, cfg.ID))

				_, err := s.GetTopicConfig(ctx, cfg.ID)
				require.Error(t, err)
				assert.ErrorIs(t, err, sql.ErrNoRows)
			},
		},
		{
			name: "returns error when deleting missing topic config",
			setup: func(t *testing.T, s *PostgresStore) {
				err := s.DeleteTopicConfig(context.Background(), "99999999-9999-9999-9999-999999999999")
				require.Error(t, err)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, _ := setupTestStore(t)
			tt.setup(t, s)
		})
	}
}

func TestPostgresStore_GetStats(t *testing.T) {
	tests := []struct {
		name       string
		insertLogs []*models.DeliveryLog
		want       models.Stats
	}{
		{
			name: "returns zero counts when no logs exist",
			want: models.Stats{},
		},
		{
			name: "returns counts grouped by status",
			insertLogs: []*models.DeliveryLog{
				testDeliveryLog("44444444-4444-4444-4444-444444444401", "alpha", models.StatusSuccess, time.Now().UTC()),
				testDeliveryLog("44444444-4444-4444-4444-444444444402", "alpha", models.StatusFailed, time.Now().UTC()),
				testDeliveryLog("44444444-4444-4444-4444-444444444403", "alpha", models.StatusScheduled, time.Now().UTC()),
				testDeliveryLog("44444444-4444-4444-4444-444444444404", "alpha", models.StatusRetrying, time.Now().UTC()),
				testDeliveryLog("44444444-4444-4444-4444-444444444405", "alpha", models.StatusDead, time.Now().UTC()),
			},
			want: models.Stats{
				TotalDeliveries: 5,
				SuccessCount:    1,
				FailedCount:     1,
				ScheduledCount:  1,
				DeadCount:       1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, _ := setupTestStore(t)
			ctx := context.Background()

			for _, log := range tt.insertLogs {
				require.NoError(t, s.InsertDeliveryLog(ctx, log))
			}

			stats, err := s.GetStats(ctx)
			require.NoError(t, err)
			assert.Equal(t, tt.want.TotalDeliveries, stats.TotalDeliveries)
			assert.Equal(t, tt.want.SuccessCount, stats.SuccessCount)
			assert.Equal(t, tt.want.FailedCount, stats.FailedCount)
			assert.Equal(t, tt.want.ScheduledCount, stats.ScheduledCount)
			assert.Equal(t, tt.want.DeadCount, stats.DeadCount)
		})
	}
}