package models

import "time"

// DeliveryStatus represents the outcome state of a webhook delivery attempt.
type DeliveryStatus string

const (
	StatusSuccess   DeliveryStatus = "success"
	StatusFailed    DeliveryStatus = "failed"
	StatusScheduled DeliveryStatus = "scheduled"
	StatusRetrying  DeliveryStatus = "retrying"
	StatusDead      DeliveryStatus = "dead"
)

// DeliveryLog records a single webhook delivery attempt and its result.
type DeliveryLog struct {
	ID            string            `json:"id" db:"id"`
	Topic         string            `json:"topic" db:"topic"`
	MessageID     string            `json:"message_id" db:"message_id"`
	URL           string            `json:"url" db:"url"`
	Method        string            `json:"method" db:"method"`
	PayloadSent   map[string]any    `json:"payload_sent" db:"payload_sent"`
	HeadersSent   map[string]string `json:"headers_sent" db:"headers_sent"`
	ResponseCode  *int              `json:"response_code" db:"response_code"`
	ResponseBody  *string           `json:"response_body" db:"response_body"`
	DurationMs    *int64            `json:"duration_ms" db:"duration_ms"`
	Status        DeliveryStatus    `json:"status" db:"status"`
	AttemptNumber int               `json:"attempt_number" db:"attempt_number"`
	AttemptedAt   time.Time         `json:"attempted_at" db:"attempted_at"`
	CreatedAt     time.Time         `json:"created_at" db:"created_at"`
}
