import axios from 'axios'
import type { DeliveryLog } from '@/features/logs/types'
import type { ScheduledListResponse } from '@/features/scheduled/types'
import type {
  TopicConfig,
  CreateTopicRequest,
  UpdateTopicRequest,
  SyncTopicsResponse,
} from '@/features/topics/types'
import type { StatsSummary } from '@/features/stats/types'
import type { PaginatedResponse } from '@/types/common'

const api = axios.create({
  baseURL: import.meta.env.VITE_API_BASE_URL,
  headers: {
    'Content-Type': 'application/json',
  },
})

export interface LogListParams {
  status?: string
  topic?: string
  from?: string
  to?: string
  limit?: number
  offset?: number
}

export async function getLogs(params?: LogListParams): Promise<PaginatedResponse<DeliveryLog>> {
  const { data } = await api.get<PaginatedResponse<DeliveryLog>>('/api/v1/logs', { params })
  return data
}

export async function getLog(id: string): Promise<DeliveryLog> {
  const { data } = await api.get<DeliveryLog>(`/api/v1/logs/${id}`)
  return data
}

export async function retryLog(id: string): Promise<void> {
  await api.post(`/api/v1/logs/${id}/retry`)
}

export async function getScheduledMessages(): Promise<ScheduledListResponse> {
  const { data } = await api.get<ScheduledListResponse>('/api/v1/scheduled')
  return data
}

export async function cancelScheduledMessage(id: string): Promise<void> {
  await api.delete(`/api/v1/scheduled/${id}`)
}

export async function getTopics(): Promise<TopicConfig[]> {
  const { data } = await api.get<TopicConfig[]>('/api/v1/topics')
  return data
}

export async function createTopic(payload: CreateTopicRequest): Promise<TopicConfig> {
  const { data } = await api.post<TopicConfig>('/api/v1/topics', payload)
  return data
}

export async function updateTopic(id: string, payload: UpdateTopicRequest): Promise<TopicConfig> {
  const { data } = await api.put<TopicConfig>(`/api/v1/topics/${id}`, payload)
  return data
}

export async function deleteTopic(id: string): Promise<void> {
  await api.delete(`/api/v1/topics/${id}`)
}

export async function syncTopicsFromKafka(): Promise<SyncTopicsResponse> {
  const { data } = await api.post<SyncTopicsResponse>('/api/v1/topics/sync')
  return data
}

export async function getStats(): Promise<StatsSummary> {
  const { data } = await api.get<StatsSummary>('/api/v1/stats')
  return data
}

export { api }
