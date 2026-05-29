import { useQuery } from '@tanstack/react-query'
import { getStats } from '@/lib/api'
import { queryKeys } from '@/lib/queryKeys'

const POLL_INTERVAL_MS = 30_000

export function useStats() {
  return useQuery({
    queryKey: queryKeys.stats.summary(),
    queryFn: getStats,
    refetchInterval: POLL_INTERVAL_MS,
  })
}
