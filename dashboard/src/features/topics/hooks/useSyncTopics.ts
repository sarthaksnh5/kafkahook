import { useMutation, useQueryClient } from '@tanstack/react-query'
import { syncTopicsFromKafka } from '@/lib/api'
import { queryKeys } from '@/lib/queryKeys'

export function useSyncTopics() {
  const queryClient = useQueryClient()

  return useMutation({
    mutationFn: () => syncTopicsFromKafka(),
    onError: (error: Error) => {
      console.error('Failed to sync topics:', error.message)
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.topics.all })
    },
  })
}
