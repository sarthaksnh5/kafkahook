package models

import "time"

// WebhookMessage is the exact schema of every Kafka message body.
type WebhookMessage struct {
	URL         string            `json:"url"`
	Method      string            `json:"method"`
	Headers     map[string]string `json:"headers,omitempty"`
	Payload     map[string]any    `json:"payload"`
	Fields      []string          `json:"fields,omitempty"`
	ScheduledAt *time.Time        `json:"scheduled_at,omitempty"`
}
