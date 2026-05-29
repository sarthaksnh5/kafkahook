package delivery

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/kafkahook/engine/internal/models"
	"github.com/kafkahook/engine/internal/scheduler"
	"github.com/kafkahook/engine/internal/store"
	"go.uber.org/zap"
)

const defaultHTTPTimeout = 30 * time.Second

// DeliveryMessage is a webhook delivery job for the worker pool.
type DeliveryMessage struct {
	Topic         string                `json:"topic"`
	MessageID     string                `json:"message_id"`
	Message       models.WebhookMessage `json:"message"`
	AttemptNumber int                   `json:"attempt_number"`
}

// Worker receives delivery jobs, fires HTTP requests, logs results, and schedules retries.
type Worker struct {
	store     store.Store
	scheduler RetryScheduler
	client    *http.Client
	logger    *zap.Logger
}

// NewWorker creates a delivery worker for the given store and retry scheduler.
func NewWorker(s store.Store, sched RetryScheduler, l *zap.Logger) *Worker {
	return &Worker{
		store:     s,
		scheduler: sched,
		client: &http.Client{
			Timeout: defaultHTTPTimeout,
		},
		logger: l,
	}
}

// Deliver fires a single HTTP webhook attempt and logs the result.
func (w *Worker) Deliver(ctx context.Context, topic, messageID string, msg models.WebhookMessage, attemptNumber int) (*models.DeliveryLog, error) {
	filtered := filterPayload(msg.Payload, msg.Fields)

	var bodyReader io.Reader
	if len(filtered) > 0 || msg.Payload != nil {
		payload, err := jsonMarshal(filtered)
		if err != nil {
			return nil, fmt.Errorf("delivery.Deliver: marshal payload: %w", err)
		}
		bodyReader = bytes.NewReader(payload)
	}

	req, err := http.NewRequestWithContext(ctx, msg.Method, msg.URL, bodyReader)
	if err != nil {
		return nil, fmt.Errorf("delivery.Deliver: new request: %w", err)
	}

	headers := make(map[string]string)
	for k, v := range msg.Headers {
		headers[k] = v
		req.Header.Set(k, v)
	}
	if !hasContentType(headers) {
		req.Header.Set("Content-Type", "application/json")
		headers["Content-Type"] = "application/json"
	}

	start := time.Now()
	resp, err := w.client.Do(req)
	durationMs := time.Since(start).Milliseconds()

	log := &models.DeliveryLog{
		ID:            uuid.NewString(),
		Topic:         topic,
		MessageID:     messageID,
		URL:           msg.URL,
		Method:        msg.Method,
		PayloadSent:   filtered,
		HeadersSent:   headers,
		DurationMs:    &durationMs,
		AttemptNumber: attemptNumber,
		AttemptedAt:   start.UTC(),
		CreatedAt:     time.Now().UTC(),
	}

	if err != nil {
		errStr := err.Error()
		log.ResponseBody = &errStr
		log.Status = models.StatusFailed
		if insertErr := w.store.InsertDeliveryLog(ctx, log); insertErr != nil {
			return log, fmt.Errorf("delivery.Deliver: insert log: %w", insertErr)
		}
		return log, fmt.Errorf("delivery.Deliver: http request: %w", err)
	}
	defer resp.Body.Close()

	bodyBytes, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		errStr := readErr.Error()
		log.ResponseBody = &errStr
	}

	code := resp.StatusCode
	log.ResponseCode = &code
	if readErr == nil {
		bodyStr := string(bodyBytes)
		log.ResponseBody = &bodyStr
	}

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		log.Status = models.StatusSuccess
	} else {
		log.Status = models.StatusFailed
	}

	if err := w.store.InsertDeliveryLog(ctx, log); err != nil {
		return log, fmt.Errorf("delivery.Deliver: insert log: %w", err)
	}

	if log.Status == models.StatusFailed {
		return log, fmt.Errorf("delivery.Deliver: non-success status %d", resp.StatusCode)
	}

	return log, nil
}

// Run processes delivery messages from the inbound channel until the context is cancelled.
func (w *Worker) Run(ctx context.Context, in <-chan DeliveryMessage) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-in:
			if !ok {
				return nil
			}
			w.processMessage(ctx, msg)
		}
	}
}

func (w *Worker) processMessage(ctx context.Context, msg DeliveryMessage) {
	attempt := msg.AttemptNumber
	if attempt < 1 {
		attempt = 1
	}

	maxRetries, strategy, interval := w.resolveRetryPolicy(ctx, msg.Topic)

	log, err := w.Deliver(ctx, msg.Topic, msg.MessageID, msg.Message, attempt)
	if err == nil {
		return
	}

	if attempt >= maxRetries+1 {
		if log != nil {
			_ = w.markDead(ctx, log.ID)
		}
		return
	}

	if log != nil {
		_ = w.store.UpdateDeliveryLogStatus(ctx, log.ID, models.StatusRetrying)
	}

	backoff := computeBackoff(strategy, interval, attempt)
	retryAt := time.Now().UTC().Add(backoff)

	schedMsg := scheduler.ScheduledMessage{
		ID:            uuid.NewString(),
		MessageID:     msg.MessageID,
		Topic:         msg.Topic,
		Message:       msg.Message,
		ScheduledAt:   retryAt,
		AttemptNumber: attempt + 1,
	}
	if schedErr := w.scheduler.Schedule(ctx, schedMsg); schedErr != nil {
		w.logger.Error("delivery: schedule retry failed", zap.Error(schedErr))
		if log != nil {
			_ = w.markDead(ctx, log.ID)
		}
	}
}

func (w *Worker) resolveRetryPolicy(ctx context.Context, topicName string) (maxRetries int, strategy models.RetryStrategy, interval int) {
	cfg, err := w.store.GetTopicConfigByName(ctx, topicName)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, models.RetryExponential, 60
		}
		w.logger.Error("delivery: get topic config failed", zap.Error(err))
		return 0, models.RetryExponential, 60
	}
	return cfg.MaxRetries, cfg.RetryStrategy, cfg.RetryIntervalSeconds
}

func (w *Worker) markDead(ctx context.Context, logID string) error {
	return w.store.UpdateDeliveryLogStatus(ctx, logID, models.StatusDead)
}

func computeBackoff(strategy models.RetryStrategy, intervalSeconds, attempt int) time.Duration {
	if strategy == models.RetryFixed {
		return time.Duration(intervalSeconds) * time.Second
	}
	multiplier := 1 << (attempt - 1)
	return time.Duration(intervalSeconds*multiplier) * time.Second
}

// filterPayload returns payload filtered to only the specified top-level keys.
func filterPayload(payload map[string]any, fields []string) map[string]any {
	if len(fields) == 0 {
		if payload == nil {
			return map[string]any{}
		}
		return payload
	}

	result := make(map[string]any, len(fields))
	for _, key := range fields {
		if val, ok := payload[key]; ok {
			result[key] = val
		}
	}
	return result
}

func hasContentType(headers map[string]string) bool {
	for k := range headers {
		if strings.EqualFold(k, "Content-Type") {
			return true
		}
	}
	return false
}

func jsonMarshal(v map[string]any) ([]byte, error) {
	if v == nil {
		return []byte("{}"), nil
	}
	return json.Marshal(v)
}
