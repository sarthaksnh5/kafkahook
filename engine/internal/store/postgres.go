package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/kafkahook/engine/internal/models"
	"github.com/kafkahook/engine/internal/store/queries"
)

type querier interface {
	NamedExecContext(ctx context.Context, query string, arg interface{}) (sql.Result, error)
	GetContext(ctx context.Context, dest interface{}, query string, args ...interface{}) error
	SelectContext(ctx context.Context, dest interface{}, query string, args ...interface{}) error
	ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error)
}

// PostgresStore implements Store using PostgreSQL via sqlx.
type PostgresStore struct {
	q querier
}

// NewPostgresStore creates a PostgresStore backed by the given database connection.
func NewPostgresStore(db *sqlx.DB) *PostgresStore {
	return &PostgresStore{q: db}
}

type deliveryLogRow struct {
	ID            string     `db:"id"`
	Topic         string     `db:"topic"`
	MessageID     string     `db:"message_id"`
	URL           string     `db:"url"`
	Method        string     `db:"method"`
	PayloadSent   []byte     `db:"payload_sent"`
	HeadersSent   []byte     `db:"headers_sent"`
	ResponseCode  *int       `db:"response_code"`
	ResponseBody  *string    `db:"response_body"`
	DurationMs    *int64     `db:"duration_ms"`
	Status        string     `db:"status"`
	AttemptNumber int        `db:"attempt_number"`
	AttemptedAt   sql.NullTime `db:"attempted_at"`
	CreatedAt     sql.NullTime `db:"created_at"`
	TotalCount    int        `db:"total_count"`
}

type insertDeliveryLogParams struct {
	ID            string `db:"id"`
	Topic         string `db:"topic"`
	MessageID     string `db:"message_id"`
	URL           string `db:"url"`
	Method        string `db:"method"`
	PayloadSent   []byte `db:"payload_sent"`
	HeadersSent   []byte `db:"headers_sent"`
	ResponseCode  *int   `db:"response_code"`
	ResponseBody  *string `db:"response_body"`
	DurationMs    *int64 `db:"duration_ms"`
	Status        string `db:"status"`
	AttemptNumber int    `db:"attempt_number"`
	AttemptedAt   sql.NullTime `db:"attempted_at"`
	CreatedAt     sql.NullTime `db:"created_at"`
}

type statsRow struct {
	TotalDeliveries int64 `db:"total_deliveries"`
	SuccessCount    int64 `db:"success_count"`
	FailedCount     int64 `db:"failed_count"`
	ScheduledCount  int64 `db:"scheduled_count"`
	RetryingCount   int64 `db:"retrying_count"`
	DeadCount       int64 `db:"dead_count"`
}

// InsertDeliveryLog persists a new delivery log record.
func (s *PostgresStore) InsertDeliveryLog(ctx context.Context, log *models.DeliveryLog) error {
	payloadSent, err := marshalJSONMap(log.PayloadSent)
	if err != nil {
		return fmt.Errorf("store.InsertDeliveryLog: marshal payload_sent: %w", err)
	}

	headersSent, err := marshalJSONStringMap(log.HeadersSent)
	if err != nil {
		return fmt.Errorf("store.InsertDeliveryLog: marshal headers_sent: %w", err)
	}

	params := insertDeliveryLogParams{
		ID:            log.ID,
		Topic:         log.Topic,
		MessageID:     log.MessageID,
		URL:           log.URL,
		Method:        log.Method,
		PayloadSent:   payloadSent,
		HeadersSent:   headersSent,
		ResponseCode:  log.ResponseCode,
		ResponseBody:  log.ResponseBody,
		DurationMs:    log.DurationMs,
		Status:        string(log.Status),
		AttemptNumber: log.AttemptNumber,
		AttemptedAt:   sql.NullTime{Time: log.AttemptedAt, Valid: !log.AttemptedAt.IsZero()},
		CreatedAt:     sql.NullTime{Time: log.CreatedAt, Valid: !log.CreatedAt.IsZero()},
	}

	if _, err := s.q.NamedExecContext(ctx, queries.InsertDeliveryLogSQL, params); err != nil {
		return fmt.Errorf("store.InsertDeliveryLog: %w", err)
	}

	return nil
}

// GetDeliveryLog retrieves a delivery log by ID.
func (s *PostgresStore) GetDeliveryLog(ctx context.Context, id string) (*models.DeliveryLog, error) {
	var row deliveryLogRow
	if err := s.q.GetContext(ctx, &row, queries.GetDeliveryLogSQL, id); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("store.GetDeliveryLog: %w", err)
		}
		return nil, fmt.Errorf("store.GetDeliveryLog: %w", err)
	}

	log, err := row.toModel()
	if err != nil {
		return nil, fmt.Errorf("store.GetDeliveryLog: %w", err)
	}

	return &log, nil
}

// ListDeliveryLogs returns delivery logs matching the filter and total count.
func (s *PostgresStore) ListDeliveryLogs(ctx context.Context, filter LogFilter) ([]models.DeliveryLog, int, error) {
	var status any
	if filter.Status != nil {
		status = string(*filter.Status)
	}

	var topic any
	if filter.Topic != "" {
		topic = filter.Topic
	}

	var since any
	if filter.Since != nil {
		since = filter.Since.UTC().Format(time.RFC3339Nano)
	}

	var until any
	if filter.Until != nil {
		until = filter.Until.UTC().Format(time.RFC3339Nano)
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}

	offset := filter.Offset
	if offset < 0 {
		offset = 0
	}

	var rows []deliveryLogRow
	if err := s.q.SelectContext(
		ctx,
		&rows,
		queries.ListDeliveryLogsSQL,
		status,
		topic,
		since,
		until,
		limit,
		offset,
	); err != nil {
		return nil, 0, fmt.Errorf("store.ListDeliveryLogs: %w", err)
	}

	logs := make([]models.DeliveryLog, 0, len(rows))
	total := 0
	for _, row := range rows {
		if total == 0 {
			total = row.TotalCount
		}
		log, err := row.toModel()
		if err != nil {
			return nil, 0, fmt.Errorf("store.ListDeliveryLogs: %w", err)
		}
		logs = append(logs, log)
	}

	return logs, total, nil
}

// UpdateDeliveryLogStatus updates the status of a delivery log.
func (s *PostgresStore) UpdateDeliveryLogStatus(ctx context.Context, id string, status models.DeliveryStatus) error {
	result, err := s.q.ExecContext(ctx, queries.UpdateDeliveryLogStatusSQL, string(status), id)
	if err != nil {
		return fmt.Errorf("store.UpdateDeliveryLogStatus: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("store.UpdateDeliveryLogStatus: %w", err)
	}
	if rowsAffected == 0 {
		return fmt.Errorf("store.UpdateDeliveryLogStatus: delivery log not found")
	}

	return nil
}

// InsertTopicConfig persists a new topic configuration.
func (s *PostgresStore) InsertTopicConfig(ctx context.Context, t *models.TopicConfig) error {
	if _, err := s.q.NamedExecContext(ctx, queries.InsertTopicConfigSQL, t); err != nil {
		return fmt.Errorf("store.InsertTopicConfig: %w", err)
	}
	return nil
}

// GetTopicConfig retrieves a topic configuration by ID.
func (s *PostgresStore) GetTopicConfig(ctx context.Context, id string) (*models.TopicConfig, error) {
	var cfg models.TopicConfig
	if err := s.q.GetContext(ctx, &cfg, queries.GetTopicConfigSQL, id); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("store.GetTopicConfig: %w", err)
		}
		return nil, fmt.Errorf("store.GetTopicConfig: %w", err)
	}
	return &cfg, nil
}

// GetTopicConfigByName retrieves a topic configuration by topic name.
func (s *PostgresStore) GetTopicConfigByName(ctx context.Context, name string) (*models.TopicConfig, error) {
	var cfg models.TopicConfig
	if err := s.q.GetContext(ctx, &cfg, queries.GetTopicConfigByNameSQL, name); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("store.GetTopicConfigByName: %w", err)
		}
		return nil, fmt.Errorf("store.GetTopicConfigByName: %w", err)
	}
	return &cfg, nil
}

// ListTopicConfigs returns all topic configurations.
func (s *PostgresStore) ListTopicConfigs(ctx context.Context) ([]models.TopicConfig, error) {
	var configs []models.TopicConfig
	if err := s.q.SelectContext(ctx, &configs, queries.ListTopicConfigsSQL); err != nil {
		return nil, fmt.Errorf("store.ListTopicConfigs: %w", err)
	}
	if configs == nil {
		configs = []models.TopicConfig{}
	}
	return configs, nil
}

// UpdateTopicConfig updates an existing topic configuration.
func (s *PostgresStore) UpdateTopicConfig(ctx context.Context, t *models.TopicConfig) error {
	result, err := s.q.NamedExecContext(ctx, queries.UpdateTopicConfigSQL, t)
	if err != nil {
		return fmt.Errorf("store.UpdateTopicConfig: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("store.UpdateTopicConfig: %w", err)
	}
	if rowsAffected == 0 {
		return fmt.Errorf("store.UpdateTopicConfig: topic config not found")
	}

	return nil
}

// UpdateTopicKafkaMetadata updates Kafka-derived fields on a topic configuration.
func (s *PostgresStore) UpdateTopicKafkaMetadata(ctx context.Context, t *models.TopicConfig) error {
	result, err := s.q.NamedExecContext(ctx, queries.UpdateTopicKafkaMetadataSQL, t)
	if err != nil {
		return fmt.Errorf("store.UpdateTopicKafkaMetadata: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("store.UpdateTopicKafkaMetadata: %w", err)
	}
	if rowsAffected == 0 {
		return fmt.Errorf("store.UpdateTopicKafkaMetadata: topic config not found")
	}

	return nil
}

// DeleteTopicConfig removes a topic configuration by ID.
func (s *PostgresStore) DeleteTopicConfig(ctx context.Context, id string) error {
	result, err := s.q.ExecContext(ctx, queries.DeleteTopicConfigSQL, id)
	if err != nil {
		return fmt.Errorf("store.DeleteTopicConfig: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("store.DeleteTopicConfig: %w", err)
	}
	if rowsAffected == 0 {
		return fmt.Errorf("store.DeleteTopicConfig: topic config not found")
	}

	return nil
}

// GetStats returns aggregated delivery statistics.
func (s *PostgresStore) GetStats(ctx context.Context) (*models.Stats, error) {
	var row statsRow
	if err := s.q.GetContext(ctx, &row, queries.GetStatsSQL); err != nil {
		return nil, fmt.Errorf("store.GetStats: %w", err)
	}

	return &models.Stats{
		TotalDeliveries: row.TotalDeliveries,
		SuccessCount:    row.SuccessCount,
		FailedCount:     row.FailedCount,
		ScheduledCount:  row.ScheduledCount,
		RetryingCount:   row.RetryingCount,
		DeadCount:       row.DeadCount,
	}, nil
}

func (r deliveryLogRow) toModel() (models.DeliveryLog, error) {
	log := models.DeliveryLog{
		ID:            r.ID,
		Topic:         r.Topic,
		MessageID:     r.MessageID,
		URL:           r.URL,
		Method:        r.Method,
		ResponseCode:  r.ResponseCode,
		ResponseBody:  r.ResponseBody,
		DurationMs:    r.DurationMs,
		Status:        models.DeliveryStatus(r.Status),
		AttemptNumber: r.AttemptNumber,
	}

	if r.AttemptedAt.Valid {
		log.AttemptedAt = r.AttemptedAt.Time
	}
	if r.CreatedAt.Valid {
		log.CreatedAt = r.CreatedAt.Time
	}

	payloadSent, err := unmarshalJSONMap(r.PayloadSent)
	if err != nil {
		return log, fmt.Errorf("unmarshal payload_sent: %w", err)
	}
	log.PayloadSent = payloadSent

	headersSent, err := unmarshalJSONStringMap(r.HeadersSent)
	if err != nil {
		return log, fmt.Errorf("unmarshal headers_sent: %w", err)
	}
	log.HeadersSent = headersSent

	return log, nil
}

func marshalJSONMap(value map[string]any) ([]byte, error) {
	if value == nil {
		return []byte("{}"), nil
	}
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func marshalJSONStringMap(value map[string]string) ([]byte, error) {
	if value == nil {
		return []byte("{}"), nil
	}
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return data, nil
}

func unmarshalJSONMap(data []byte) (map[string]any, error) {
	if len(data) == 0 {
		return map[string]any{}, nil
	}
	var value map[string]any
	if err := json.Unmarshal(data, &value); err != nil {
		return nil, err
	}
	if value == nil {
		return map[string]any{}, nil
	}
	return value, nil
}

func unmarshalJSONStringMap(data []byte) (map[string]string, error) {
	if len(data) == 0 {
		return map[string]string{}, nil
	}
	var value map[string]string
	if err := json.Unmarshal(data, &value); err != nil {
		return nil, err
	}
	if value == nil {
		return map[string]string{}, nil
	}
	return value, nil
}
