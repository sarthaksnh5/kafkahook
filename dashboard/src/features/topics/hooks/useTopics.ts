import { useQuery } from '@tanstack/react-query'
import { getTopics } from '@/lib/api'
import { queryKeys } from '@/lib/queryKeys'

export function useTopics() {
  return useQuery({
    queryKey: queryKeys.topics.list(),
    queryFn: getTopics,
  })
}
