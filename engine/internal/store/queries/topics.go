package queries

// Topic config SQL query constants.
// Queries are defined here for reuse; execution lives in store/postgres.go.

const (
	InsertTopicConfigSQL = `
		INSERT INTO topic_configs (
			id, topic_name, partition_count, replication_factor, kafka_status,
			max_retries, retry_strategy, retry_interval_seconds, created_at, updated_at
		) VALUES (
			:id, :topic_name, :partition_count, :replication_factor, :kafka_status,
			:max_retries, :retry_strategy, :retry_interval_seconds, :created_at, :updated_at
		)`

	GetTopicConfigSQL = `
		SELECT
			id, topic_name, partition_count, replication_factor, kafka_status,
			max_retries, retry_strategy, retry_interval_seconds, created_at, updated_at
		FROM topic_configs
		WHERE id = $1`

	GetTopicConfigByNameSQL = `
		SELECT
			id, topic_name, partition_count, replication_factor, kafka_status,
			max_retries, retry_strategy, retry_interval_seconds, created_at, updated_at
		FROM topic_configs
		WHERE topic_name = $1`

	ListTopicConfigsSQL = `
		SELECT
			id, topic_name, partition_count, replication_factor, kafka_status,
			max_retries, retry_strategy, retry_interval_seconds, created_at, updated_at
		FROM topic_configs
		ORDER BY topic_name ASC`

	UpdateTopicConfigSQL = `
		UPDATE topic_configs
		SET
			max_retries = :max_retries,
			retry_strategy = :retry_strategy,
			retry_interval_seconds = :retry_interval_seconds,
			updated_at = :updated_at
		WHERE id = :id`

	UpdateTopicKafkaMetadataSQL = `
		UPDATE topic_configs
		SET
			partition_count = :partition_count,
			replication_factor = :replication_factor,
			kafka_status = :kafka_status,
			updated_at = :updated_at
		WHERE id = :id`

	DeleteTopicConfigSQL = `
		DELETE FROM topic_configs
		WHERE id = $1`
)
