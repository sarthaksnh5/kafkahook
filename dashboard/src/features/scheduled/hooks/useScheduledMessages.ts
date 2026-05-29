import { useQuery } from '@tanstack/react-query'
import { getScheduledMessages } from '@/lib/api'
import { queryKeys } from '@/lib/queryKeys'

const POLL_INTERVAL_MS = 5_000

export function useScheduledMessages() {
  return useQuery({
    queryKey: queryKeys.scheduled.list(),
    queryFn: getScheduledMessages,
    refetchInterval: POLL_INTERVAL_MS,
  })
}
