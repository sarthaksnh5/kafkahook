package models

// Stats holds aggregated delivery counts across all statuses.
type Stats struct {
	TotalDeliveries int64 `json:"total_deliveries"`
	SuccessCount    int64 `json:"success_count"`
	FailedCount     int64 `json:"failed_count"`
	ScheduledCount  int64 `json:"scheduled_count"`
	RetryingCount   int64 `json:"retrying_count"`
	DeadCount       int64 `json:"dead_count"`
}
