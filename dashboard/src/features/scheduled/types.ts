import type { WebhookMessage } from '@/types/common'

export interface ScheduledMessage {
  id: string
  message_id: string
  topic: string
  message: WebhookMessage
  scheduled_at: string
  attempt_number: number
}

export interface ScheduledListResponse {
  data: ScheduledMessage[]
  total: number
}
