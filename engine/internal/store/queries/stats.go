package queries

// Stats SQL query constants.

const (
	GetStatsSQL = `
		SELECT
			COUNT(*) AS total_deliveries,
			COUNT(*) FILTER (WHERE status = 'success')   AS success_count,
			COUNT(*) FILTER (WHERE status = 'failed')    AS failed_count,
			COUNT(*) FILTER (WHERE status = 'scheduled') AS scheduled_count,
			COUNT(*) FILTER (WHERE status = 'retrying')  AS retrying_count,
			COUNT(*) FILTER (WHERE status = 'dead')      AS dead_count
		FROM delivery_logs`
)
