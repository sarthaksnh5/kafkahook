import { useMutation, useQueryClient } from '@tanstack/react-query'
import { createTopic } from '@/lib/api'
import { queryKeys } from '@/lib/queryKeys'
import type { CreateTopicRequest } from '../types'

export function useCreateTopic() {
  const queryClient = useQueryClient()

  return useMutation({
    mutationFn: (payload: CreateTopicRequest) => createTopic(payload),
    onError: (error: Error) => {
      console.error('Failed to create topic:', error.message)
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.topics.all })
    },
  })
}
