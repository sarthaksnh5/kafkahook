import type { RetryStrategy } from '@/types/common'

export type KafkaTopicStatus = 'active' | 'pending' | 'error'

export interface TopicConfig {
  id: string
  topic_name: string
  partition_count: number
  replication_factor: number
  kafka_status: KafkaTopicStatus
  max_retries: number
  retry_strategy: RetryStrategy
  retry_interval_seconds: number
  created_at: string
  updated_at: string
}

export interface CreateTopicRequest {
  topic_name: string
  partition_count: number
  replication_factor: number
  max_retries: number
  retry_strategy: RetryStrategy
  retry_interval_seconds: number
}

export interface UpdateTopicRequest {
  partition_count?: number
  max_retries: number
  retry_strategy: RetryStrategy
  retry_interval_seconds: number
}

export interface SyncTopicsResponse {
  imported: number
  updated: number
}
