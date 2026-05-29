package queries

// Delivery log SQL query constants.
// Queries are defined here for reuse; execution lives in store/postgres.go.

const (
	InsertDeliveryLogSQL = `
		INSERT INTO delivery_logs (
			id, topic, message_id, url, method,
			payload_sent, headers_sent, response_code, response_body,
			duration_ms, status, attempt_number, attempted_at, created_at
		) VALUES (
			:id, :topic, :message_id, :url, :method,
			:payload_sent, :headers_sent, :response_code, :response_body,
			:duration_ms, :status, :attempt_number, :attempted_at, :created_at
		)`

	GetDeliveryLogSQL = `
		SELECT
			id, topic, message_id, url, method,
			payload_sent, headers_sent, response_code, response_body,
			duration_ms, status, attempt_number, attempted_at, created_at
		FROM delivery_logs
		WHERE id = $1`

	ListDeliveryLogsSQL = `
		SELECT
			id, topic, message_id, url, method,
			payload_sent, headers_sent, response_code, response_body,
			duration_ms, status, attempt_number, attempted_at, created_at,
			COUNT(*) OVER() AS total_count
		FROM delivery_logs
		WHERE ($1::text IS NULL OR status = $1::delivery_status)
			AND ($2::text IS NULL OR topic = $2::text)
			AND ($3::text IS NULL OR created_at >= $3::timestamptz)
			AND ($4::text IS NULL OR created_at <= $4::timestamptz)
		ORDER BY created_at DESC
		LIMIT $5 OFFSET $6`

	UpdateDeliveryLogStatusSQL = `
		UPDATE delivery_logs
		SET status = $1
		WHERE id = $2`
)
