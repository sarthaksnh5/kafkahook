export interface PaginatedResponse<T> {
  data: T[]
  total: number
  limit: number
  offset: number
}

export type DeliveryStatus = 'success' | 'failed' | 'scheduled' | 'retrying' | 'dead'

export type RetryStrategy = 'exponential' | 'fixed'

export interface WebhookMessage {
  url: string
  method: string
  headers?: Record<string, string>
  payload?: Record<string, unknown>
  fields?: string[]
  scheduled_at?: string
}
