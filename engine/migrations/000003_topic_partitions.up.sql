ALTER TABLE topic_configs
    ADD COLUMN partition_count INTEGER NOT NULL DEFAULT 1,
    ADD COLUMN replication_factor INTEGER NOT NULL DEFAULT 1,
    ADD COLUMN kafka_status TEXT NOT NULL DEFAULT 'active';

UPDATE topic_configs SET partition_count = 1 WHERE partition_count IS NULL;
