ALTER TABLE topic_configs
    DROP COLUMN IF EXISTS kafka_status,
    DROP COLUMN IF EXISTS replication_factor,
    DROP COLUMN IF EXISTS partition_count;
